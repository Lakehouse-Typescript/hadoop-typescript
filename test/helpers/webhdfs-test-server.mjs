import { HadoopUri } from '../../src/common/fs/index.js';
import { HdfsFileSystem, WebHdfsFileSystem } from '../../src/hdfs/index.js';
import { HdfsWebHdfsServer } from '../../src/hdfs/server/webhdfs-server.js';
import { withHdfsCluster } from './hdfs-test-cluster.mjs';

/** Runs an HDFS cluster with a WebHDFS server in front of its NameNode. */
export function withWebHdfs(run, settings = {}) {
  return withHdfsCluster(async (cluster, client) => {
    const uri = new HadoopUri('hdfs', `127.0.0.1:${cluster.nameNode.getAddress().port}`, '/');
    const server = new HdfsWebHdfsServer(cluster.configuration, { mapUserName: name => name, authorizeProxyUser: () => false },
      () => undefined, (_identity, _address, readEncryptedDataAsIs) => (
        new HdfsFileSystem(cluster.configuration, uri, { readEncryptedDataAsIs })
      ), { httpAddress: { host: '127.0.0.1', port: 0 } });
    await server.listen();
    const { port } = server.getAddresses().http;
    const fs = new HdfsFileSystem(cluster.configuration, uri);
    const web = new WebHdfsFileSystem(cluster.configuration, new HadoopUri('webhdfs', `127.0.0.1:${port}`, '/'));
    try { await run({ client, port, fs, web }); } finally { await web.close(); await fs.close(); await server.close(); }
  }, { settings });
}
