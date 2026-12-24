import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FsPermission, XAttrNamespace } from '../src/common/fs/index.js';
import { HadoopRpcClient } from '../src/common/ipc/index.js';
import { ProtobufWriter } from '../src/common/io/index.js';
import { HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';
import { CLIENT_NAMENODE_PROTOCOL_NAME, CLIENT_NAMENODE_PROTOCOL_VERSION } from '../src/hdfs/client/name-node-client.js';
import { encodeXAttrProto } from '../src/hdfs/protocol/xattr.js';

it('reports missing client request fields and preserves valid operations after rejection', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-request-contract-'));
  const configuration = new HdfsConfiguration();
  configuration.set('user.name', userInfo().username).set('dfs.namenode.safemode.threshold-pct', '0')
    .set('dfs.namenode.safemode.extension', '0');
  const nn = new HdfsNameNodeServer({ namespaceDirectory: root, blockPoolId: 'BP-requests',
    host: '127.0.0.1', port: 0, configuration });
  let rpc, client;
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    rpc = await HadoopRpcClient.connect({ host: '127.0.0.1', port, protocolName: CLIENT_NAMENODE_PROTOCOL_NAME });
    client = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
    const call = (methodName, request) => rpc.callProtobuf({ methodName,
      declaringClassProtocolName: CLIENT_NAMENODE_PROTOCOL_NAME, clientProtocolVersion: CLIENT_NAMENODE_PROTOCOL_VERSION }, request);
    const future = new ProtobufWriter().writeUInt32(99, 1).toBuffer();
    for (const [method, message] of [
      ['append', /AppendRequestProto/], ['checkAccess', /CheckAccessRequestProto/],
      ['concat', /ConcatRequestProto/], ['create', /CreateRequestProto/],
      ['createEncryptionZone', /CreateEncryptionZoneRequestProto/], ['createSnapshot', /CreateSnapshotRequestProto/],
      ['createSymlink', /CreateSymlinkRequestProto/], ['delete', /DeleteRequestProto/],
      ['deleteSnapshot', /DeleteSnapshotRequestProto/], ['fsync', /FsyncRequestProto/],
      ['getBatchedListing', /GetBatchedListingRequestProto/], ['getSnapshotDiffReport', /Snapshot diff request/],
      ['getSnapshotDiffReportListing', /Snapshot diff request/], ['getXAttrs', /GetXAttrsRequestProto/],
      ['mkdirs', /MkdirsRequestProto/], ['recoverLease', /RecoverLeaseRequestProto/],
      ['reencryptEncryptionZone', /ReencryptEncryptionZoneRequestProto/], ['removeXAttr', /RemoveXAttrRequestProto/],
      ['rename', /RenameRequestProto/], ['rename2', /Rename2RequestProto/], ['renameSnapshot', /RenameSnapshotRequestProto/],
      ['setPermission', /SetPermissionRequestProto/], ['setQuota', /SetQuotaRequestProto/],
      ['setReplication', /SetReplicationRequestProto/], ['setSafeMode', /SetSafeModeRequestProto/],
      ['setStoragePolicy', /SetStoragePolicyRequestProto/], ['setTimes', /SetTimesRequestProto/],
      ['setXAttr', /SetXAttrRequestProto/], ['truncate', /TruncateRequestProto/],
      ['updateBlockForPipeline', /UpdateBlockForPipelineRequestProto/], ['updatePipeline', /UpdatePipelineRequestProto/],
    ]) await expect(call(method, future), method).rejects.toThrow(message);
    const xattr = encodeXAttrProto({ namespace: XAttrNamespace.USER, name: 'label' });
    await expect(call('setXAttr', new ProtobufWriter().writeString(1, '/').writeMessage(2, xattr)
      .writeUInt32(3, 4).toBuffer())).rejects.toThrow(/invalid flag mask/);
    await expect(call('truncate', new ProtobufWriter().writeString(1, '/').writeUInt64(2, 1n << 63n)
      .writeString(3, 'client').toBuffer())).rejects.toThrow(/signed file length range/);
    await expect(call('concat', new ProtobufWriter().writeString(1, '/.reserved/raw/a')
      .writeString(2, '/b').toBuffer())).rejects.toThrow(/\.reserved relative path/);
    await client.mkdirs('/data', new FsPermission(0o755));
    await client.createSymlink('/data', '/link', new FsPermission(0o755));
    expect((await client.getLinkTarget('/link')).toString()).toBe('/data');
    await expect(client.getPreferredBlockSize('/data')).rejects.toThrow(/not a file/);
  } finally {
    rpc?.close(); client?.close(); await nn.close(); await rm(root, { recursive: true, force: true });
  }
}, 60_000);
