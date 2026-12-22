import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { test } from 'vitest';
import { setTimeout as sleep } from 'node:timers/promises';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission } from '../src/common/fs/index.js';
import {
  HdfsDataNodeServer,
  HdfsNameNodeClient,
  HdfsNameNodeServer,
  HdfsStoragePolicySatisfier,
  HdfsStorageType,
} from '../src/hdfs/index.js';

test('External storage policy moves a token-protected replica', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-distributed-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({
    'dfs.replication': '1',
    'dfs.block.access.token.enable': 'true',
    'dfs.namenode.safemode.threshold-pct': '0',
    'dfs.namenode.safemode.extension': '0',
    'dfs.namenode.redundancy.interval.seconds': '1',
    'dfs.storage.policy.satisfier.mode': 'external',
    'dfs.storage.policy.satisfier.recheck.timeout.millis': '50',
    'dfs.storage.policy.satisfier.self.retry.timeout.millis': '50',
  })) configuration.set(key, value);

  const blockPoolId = 'BP-distributed';
  const nameNode = new HdfsNameNodeServer({
    namespaceDirectory: join(root, 'nn'),
    blockPoolId,
    configuration,
    port: 0,
  });
  const nodes = [];
  let client, satisfier;
  try {
    await nameNode.listen();
    const { port } = nameNode.getAddress();
    const options = { host: '127.0.0.1', port, configuration, userInfo: { effectiveUser: userInfo().username } };
    for (const [directory, storageType] of [['disk', HdfsStorageType.DISK], ['ssd', HdfsStorageType.SSD]]) {
      const node = new HdfsDataNodeServer({
        dataDirectory: join(root, directory),
        blockPoolId,
        configuration,
        storageType,
        nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 },
      });
      nodes.push(node);
      await node.listen();
    }
    client = await HdfsNameNodeClient.connect(options);
    let registered = 0;
    for (let n = 0; n < 100 && registered < 2; n++) {
      registered = (await client.getDatanodeStorageReport()).length;
      if (registered < 2) await sleep(50);
    }
    assert.equal(registered, 2);

    const data = Buffer.alloc(200_123);
    for (let i = 0; i < data.length; i++) data[i] = i % 251;
    const output = await client.createOutputStream('/file', { replication: 1, blockSize: 1024 * 1024 });
    await output.write(data);
    await output.close();
    await client.setStoragePolicy('/file', 'ALL_SSD');
    await client.satisfyStoragePolicy('/file');
    satisfier = await HdfsStoragePolicySatisfier.connect(options);
    assert.equal(await satisfier.runOnce(), true);

    let converged = false;
    for (let n = 0; n < 200; n++) {
      const info = await client.getLocatedFileInfo('/file');
      const types = info.locations.blocks[0].storageTypes;
      if (types.length === 1 && types[0] === HdfsStorageType.SSD) {
        converged = true;
        break;
      }
      await sleep(100);
      await satisfier.runOnce();
    }
    assert.ok(converged, 'Replica placement should converge');
    assert.deepEqual(await client.readRange('/file'), data);

    await client.mkdirs('/directory/nested', FsPermission.getDirDefault());
    for (const path of ['/directory/first', '/directory/nested/second', '/directory/empty']) {
      const output = await client.createOutputStream(path, { replication: 1, blockSize: 1024 * 1024 });
      try { if (!path.endsWith('empty')) await output.write(data.subarray(0, 1024)); }
      finally { await output.close(); }
    }
    await client.setStoragePolicy('/directory', 'ALL_SSD');
    await client.satisfyStoragePolicy('/directory');
    satisfier.start();
    let directoryConverged = false;
    for (let n = 0; n < 200; n++) {
      const files = await Promise.all(['/directory/first', '/directory/nested/second']
        .map(path => client.getLocatedFileInfo(path)));
      if (files.every(file => file.locations.blocks[0].storageTypes[0] === HdfsStorageType.SSD)) {
        directoryConverged = true;
        break;
      }
      await satisfier.runOnce();
      await sleep(100);
    }
    assert.ok(directoryConverged, 'Directory policy should apply to nested files');
    assert.deepEqual(await client.readRange('/directory/nested/second'), data.subarray(0, 1024));
  } finally {
    await satisfier?.close();
    client?.close();
    await Promise.allSettled(nodes.map((node) => node.close()));
    await nameNode.close();
    await rm(root, { recursive: true, force: true });
  }
});
