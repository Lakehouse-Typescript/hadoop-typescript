import { expect, it } from 'vitest';
import { Configuration, HdfsConfiguration } from '../src/common/config/index.js';
import { HadoopUri } from '../src/common/fs/index.js';
import { HdfsFileSystem, resolveHdfsNameNodeConnection } from '../src/hdfs/client/hdfs-file-system.js';
import { WebHdfsFileSystem } from '../src/hdfs/client/webhdfs-file-system.js';

function configuration(values) {
  const config = new HdfsConfiguration();
  for (const [key, value] of Object.entries(values)) config.set(key, value);
  return config;
}

it('resolves direct and high-availability NameNode addresses', async () => {
  const config = configuration({ 'dfs.nameservices': 'cluster', 'dfs.ha.namenodes.cluster': 'first, second',
    'dfs.namenode.rpc-address.cluster.first': '[::1]:8021', 'dfs.namenode.rpc-address.cluster.second': 'localhost:8022' });
  expect(resolveHdfsNameNodeConnection(new HadoopUri('hdfs', 'cluster', '/'), config)).toEqual({
    nameserviceId: 'cluster', endpoints: [{ host: '::1', port: 8021 }, { host: 'localhost', port: 8022 }],
  });
  config.set('dfs.namenode.rpc-port', '9000');
  expect(resolveHdfsNameNodeConnection(new HadoopUri('hdfs', 'localhost', '/'), config)).toEqual({
    nameserviceId: undefined, endpoints: [{ host: 'localhost', port: 9000 }],
  });
  const generic = new Configuration();
  generic.set('user.name', 'user03');
  const fs = new HdfsFileSystem(generic, new HadoopUri('hdfs', 'localhost:8020', '/'));
  try { expect(fs.getWorkingDirectory().toUri().path).toBe('/user/user03'); } finally { await fs.close(); }
});

it.each([
  [{ 'dfs.ha.namenodes.cluster': 'one,,two' }, /empty NameNode ID/],
  [{ 'dfs.ha.namenodes.cluster': 'one,one' }, /duplicate NameNode IDs/],
  [{ 'dfs.ha.namenodes.cluster': 'one,two', 'dfs.namenode.rpc-address.cluster.one': 'localhost:8020' }, /two has no RPC address/],
  [{ 'dfs.nameservices': 'cluster' }, /no configured NameNode RPC address/],
  [{ 'dfs.namenode.rpc-address.cluster': 'user@localhost:8020' }, /Invalid HDFS NameNode RPC address/],
  [{ 'dfs.namenode.rpc-address.cluster': 'localhost:0' }, /Invalid HDFS NameNode RPC endpoint/],
])('validates HDFS endpoint configuration %j', (values, message) => {
  expect(() => resolveHdfsNameNodeConnection(new HadoopUri('hdfs', 'cluster', '/'), configuration(values))).toThrow(message);
});

it('validates WebHDFS endpoint configuration before connecting', async () => {
  const uri = new HadoopUri('webhdfs', 'cluster', '/');
  const config = configuration({ 'dfs.nameservices': 'cluster', 'dfs.ha.namenodes.cluster': 'one,two',
    'dfs.namenode.http-address.cluster.one': 'localhost:9870', 'dfs.namenode.http-address.cluster.two': '[::1]:9871' });
  const fs = new WebHdfsFileSystem(config, uri);
  await fs.close();
  for (const [values, message] of [
    [{ 'dfs.ha.namenodes.cluster': 'one,one' }, /invalid NameNode IDs/],
    [{ 'dfs.ha.namenodes.cluster': 'one' }, /no HTTP address/],
    [{ 'dfs.nameservices': 'cluster' }, /no configured HTTP address/],
    [{ 'dfs.namenode.http-address.cluster': 'user@localhost:9870' }, /Invalid WebHDFS NameNode address/],
    [{ 'dfs.namenode.http-address.cluster': 'localhost:0' }, /Invalid WebHDFS NameNode endpoint/],
  ]) expect(() => new WebHdfsFileSystem(configuration(values), uri)).toThrow(message);
  expect(() => new WebHdfsFileSystem(config, new HadoopUri('other', 'cluster', '/'))).toThrow(/Unsupported WebHDFS/);
});
