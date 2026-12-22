import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsDataNodeServer, HdfsNameNodeServer, HdfsStorageType } from '../src/hdfs/index.js';

it('validates persisted DataNode and block-pool identities on restart', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-datanode-identity-'));
  const disk = join(root, 'disk'), ssd = join(root, 'ssd'), blockPoolId = 'BP-identity';
  const configuration = new HdfsConfiguration();
  const namenode = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId,
    host: '127.0.0.1', port: 0, configuration });
  let node;
  try {
    await namenode.listen();
    const options = { dataDirectory: disk, blockPoolId, configuration,
      additionalStorageVolumes: [{ directory: ssd, storageType: HdfsStorageType.SSD }],
      nameNode: { host: '127.0.0.1', port: namenode.getAddress().port, heartbeatIntervalMs: 60_000 } };
    const restart = async () => { node = new HdfsDataNodeServer(options); await node.listen(); };
    const stop = async () => { await node.close(); node = undefined; };
    await restart();
    await stop();
    for (const [path, name] of [[join(disk, 'DN_IDENTITY'), 'DataNode'], [join(ssd, 'STORAGE_IDENTITY'), 'storage']]) {
      const original = await readFile(path);
      for (const [contents, message] of [['{', /not valid JSON/], ['null', /must contain an object/],
        ['{}', /unsupported or incomplete format/]]) {
        await writeFile(path, contents);
        node = new HdfsDataNodeServer(options);
        await expect(node.listen(), name).rejects.toThrow(message);
        await stop();
      }
      await writeFile(path, original);
    }
    const path = join(disk, 'BP_IDENTITY');
    const original = await readFile(path), identity = JSON.parse(original);
    for (const [contents, message] of [
      ['{', /not valid JSON/], ['null', /must contain an object/], ['{}', /unsupported or incomplete format/],
      [JSON.stringify({ ...identity, cTime: '01' }), /invalid creation time/],
      [JSON.stringify({ ...identity, namespaceId: identity.namespaceId === 1 ? 2 : 1 }), /namespace ID.*does not match/],
      [JSON.stringify({ ...identity, clusterId: 'other' }), /cluster ID.*does not match/],
      [JSON.stringify({ ...identity, blockPoolId: 'BP-other' }), /block pool.*does not match/],
      [JSON.stringify({ ...identity, cTime: String(BigInt(identity.cTime) + 1n) }), /creation time.*does not match/],
    ]) {
      await writeFile(path, contents);
      await restart();
      await expect(node.sendHeartbeat()).rejects.toThrow(message);
      await stop();
    }
    await writeFile(path, original);
    await restart();
    await expect(node.sendHeartbeat()).resolves.toBeUndefined();
  } finally { await node?.close(); await namenode.close(); await rm(root, { recursive: true, force: true }); }
}, 30_000);
