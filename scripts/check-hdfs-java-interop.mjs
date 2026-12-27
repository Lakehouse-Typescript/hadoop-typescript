import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { delimiter, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { HdfsConfiguration } from '../dist/common/config/index.js';
import { HadoopUri, Path } from '../dist/common/fs/index.js';
import { IntWritable, MapFileReader, Text } from '../dist/common/io/index.js';
import { HdfsDataNodeServer, HdfsFileSystem, HdfsNameNodeClient, HdfsNameNodeServer } from '../dist/hdfs/index.js';

const classpath = process.env.HADOOP_JAVA_CLASSPATH;
if (!classpath) {
  throw new Error('Set HADOOP_JAVA_CLASSPATH to the Hadoop 3.5 client API, runtime, and logging jars.');
}

function run(command, args) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { stdio: 'inherit' });
    const timer = setTimeout(() => child.kill('SIGKILL'), 60_000);
    child.once('error', (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.once('exit', (code, signal) => {
      clearTimeout(timer);
      if (code === 0) resolve();
      else reject(new Error(command + ' failed with ' + (signal ?? code)));
    });
  });
}

const root = await mkdtemp(join(tmpdir(), 'hdfs-java-interop-'));
const configuration = new HdfsConfiguration();
for (const [key, value] of Object.entries({
  'dfs.replication': '2',
  'dfs.block.access.token.enable': 'true',
  'dfs.namenode.safemode.threshold-pct': '0',
  'dfs.namenode.safemode.extension': '0',
})) configuration.set(key, value);

const blockPoolId = 'BP-java-interop';
const nameNode = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId, configuration, port: 0 });
const nodes = [];
let client, fs, table;
try {
  const source = fileURLToPath(new URL('../test/interop/HdfsClientInterop.java', import.meta.url));
  await run('javac', ['-cp', classpath, '-d', root, source]);
  await nameNode.listen();
  const { port } = nameNode.getAddress();
  for (let i = 0; i < 2; i++) {
    const node = new HdfsDataNodeServer({
      dataDirectory: join(root, 'dn' + i),
      blockPoolId,
      configuration,
      nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 },
    });
    nodes.push(node);
    await node.listen();
  }
  client = await HdfsNameNodeClient.connect({
    host: '127.0.0.1',
    port,
    configuration,
    userInfo: { effectiveUser: userInfo().username },
  });
  let registered = 0;
  for (let i = 0; i < 100 && registered < 2; i++) {
    registered = (await client.getDatanodeStorageReport()).length;
    if (registered < 2) await delay(50);
  }
  assert.equal(registered, 2);
  await run('java', ['-cp', [root, classpath].join(delimiter), 'HdfsClientInterop', 'hdfs://127.0.0.1:' + port]);
  const expected = Buffer.alloc(65536);
  for (let i = 0; i < expected.length; i++) expected[i] = i % 251;
  assert.deepEqual(await client.readRange('/java/renamed'), expected);
  console.log('Hadoop Java and TypeScript HDFS round trip passed.');

  fs = new HdfsFileSystem(configuration, new HadoopUri('hdfs', '127.0.0.1:' + port, '/'));
  const locations = await client.getBlockLocations('/java/table/data', 0, 1);
  const replicas = locations.blocks[0].locations;
  assert.equal(replicas.length, 2);
  table = await MapFileReader.open(fs, new Path('/java/table'), { keyClass: IntWritable, valueClass: Text });
  const row = id => 'row-' + (id / 2) + ':' + 'x'.repeat(2048);
  assert.equal((await table.get(new IntWritable(42))).toString(), row(42));
  const first = nodes.find(node => node.getInfo().datanodeUuid === replicas[0].datanodeUuid);
  assert.ok(first);
  await first.close();
  const keys = [252, 4, 8, 150, 5, 4];
  const values = await table.getMany(keys.map(id => new IntWritable(id)));
  assert.deepEqual(values.map(value => value?.toString() ?? null), keys.map(id => id % 2 ? null : row(id)));
  const { bytesRead } = fs.getStatistics().snapshot();
  assert.ok(bytesRead < locations.fileLength / 4n);
  console.log(`MapFile recovery passed with one DataNode offline. Read ${bytesRead} bytes including the index for a ${locations.fileLength}-byte data file.`);
  for (const type of ['RECORD', 'BLOCK']) {
    const compressed = await MapFileReader.open(fs, new Path('/java/table-' + type), {
      keyClass: IntWritable, valueClass: Text,
    });
    try {
      assert.equal((await compressed.get(new IntWritable(6))).toString(), row(6));
      const ids = [254, 8, 6, 21, 14, 22, 6, 0, 256];
      const rows = await compressed.getMany(ids.map(id => new IntWritable(id)));
      assert.deepEqual(rows.map(value => value?.toString() ?? null), ids.map(id => id % 2 || id >= 256 ? null : row(id)));
      console.log(`${type} MapFile lookups passed.`);
    } finally { await compressed.close(); }
  }
} finally {
  await table?.close();
  await fs?.close();
  client?.close();
  await Promise.allSettled(nodes.map((node) => node.close()));
  await nameNode.close();
  await rm(root, { recursive: true, force: true });
}
