import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { delimiter, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { HdfsConfiguration } from '../dist/common/config/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../dist/hdfs/index.js';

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
let client;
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
} finally {
  client?.close();
  await Promise.allSettled(nodes.map((node) => node.close()));
  await nameNode.close();
  await rm(root, { recursive: true, force: true });
}
