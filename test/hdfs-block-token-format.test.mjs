import { createHmac } from 'node:crypto';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { HdfsBlockAccessMode as Mode, HdfsBlockTokenManager } from '../src/hdfs/protocol/block-token.js';

const { DISK, SSD, ARCHIVE } = HdfsStorageType;
const allModes = [Mode.READ, Mode.WRITE, Mode.COPY, Mode.REPLACE];
// Written by BlockTokenIdentifier in Java Hadoop 3.5.0 for expiry date 1790000000000 and key 77.
const legacy = [
  [['alice', 0x40000001n, [Mode.READ], [], []],
    '8a01a0c4506c004d00000005616c6963650000001042502d312d3132372e302e302e312d358c400000010104524541440000'],
  [[undefined, 0x40000001n, allModes, [DISK], ['DS-1']],
    '8a01a0c4506c004dffffffff0000001042502d312d3132372e302e302e312d358c4000000104045245414405575249544504434f5059075245504c41434501044449534b010000000444532d31'],
  [['\u00fcser', -9223372036854775792n, allModes, [SSD, ARCHIVE], ['DS-1', 'DS-2']],
    '8a01a0c4506c004d00000005c3bc7365720000001042502d312d3132372e302e302e312d35807fffffffffffffef04045245414405575249544504434f5059075245504c41434502035353440741524348495645020000000444532d310000000444532d32'],
];
const protobuf = [
  [['alice', 0x40000001n, allModes, [DISK], ['DS-1']],
    '0880d8c1a28c34104d1a05616c696365221042502d312d3132372e302e302e312d3528818080800430013002300330043801420444532d31'],
];

it.each([['legacy', 'false', legacy], ['protobuf', 'true', protobuf]])('writes and reads %s block tokens as Java does', (_name, setting, cases) => {
  const lifetime = 600_000n, now = 1_790_000_000_000n - lifetime;
  const clock = vi.spyOn(Date, 'now').mockReturnValue(Number(now));
  try {
    const configuration = new HdfsConfiguration();
    configuration.set('dfs.block.access.token.enable', 'true');
    configuration.set('dfs.block.access.token.protobuf.enable', setting);
    const manager = new HdfsBlockTokenManager(configuration, 'BP-1-127.0.0.1-5', false);
    const key = { id: 77, expiryDate: now * 2n, key: Buffer.from('block key') };
    manager.importKeys({ enabled: true, updateInterval: lifetime, tokenLifetime: lifetime, currentKey: key, allKeys: [key] });
    for (const [[user, blockId, modes, storageTypes, storageIds], bytes] of cases) {
      expect(manager.issueToken(blockId, modes, user, storageTypes, storageIds).identifier.toString('hex')).toBe(bytes);
      const identifier = Buffer.from(bytes, 'hex');
      const password = createHmac('sha1', key.key).update(identifier).digest();
      const token = { identifier, password, kind: 'HDFS_BLOCK_TOKEN', service: '' };
      expect(manager.verifyToken(token, modes[0], { blockPoolId: 'BP-1-127.0.0.1-5', blockId }, storageTypes, storageIds)).toBe(true);
      expect(manager.resolvePassword(identifier).effectiveUser).toBe(user);
      expect(manager.verifyToken(token, modes[0], { blockPoolId: 'BP-1-127.0.0.1-5', blockId }, storageTypes, ['DS-9'])).toBe(storageIds.length === 0);
    }
  } finally {
    clock.mockRestore();
  }
});
