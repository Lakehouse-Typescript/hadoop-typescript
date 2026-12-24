import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { ProtobufWriter, encodeDelimitedMessage } from '../src/common/io/index.js';
import { createHadoopUserNameMapper } from '../src/common/security/kerberos-name.js';
import { decodeHadoopCredentials, encodeHadoopCredentials, getHadoopCredentials, withHadoopCredentials,
  HADOOP_TOKEN_FILE_LOCATION_ENV } from '../src/common/security/credentials.js';
import { parseHadoopRpcQop, resolveHadoopKerberosPrincipal, splitHadoopKerberosPrincipal } from '../src/common/ipc/kerberos-sasl.js';
import { encodeHdfsDelegationTokenIdentifier } from '../src/hdfs/protocol/delegation-token.js';
import { getHdfsDelegationToken, getHdfsTokenService, getWebHdfsDelegationToken,
  getWebHdfsTokenService } from '../src/hdfs/client/delegation-token.js';

it('maps principals using configured Hadoop rules and parses RPC protection settings', () => {
  const conf = new HdfsConfiguration();
  const simple = createHadoopUserNameMapper(conf, false);
  expect(simple('User03/host@REALM')).toBe('User03');
  const secure = createHadoopUserNameMapper(conf, true, 'REALM');
  expect(secure('user03@REALM')).toBe('user03');
  expect(() => secure('user03@OTHER')).toThrow();
  conf.set('hadoop.security.auth_to_local', 'RULE:[2:$1-$2](service-.*)s/service/worker/L DEFAULT');
  const custom = createHadoopUserNameMapper(conf, true, 'REALM');
  expect(custom('service/HOST@REALM')).toBe('worker-host');
  expect(custom('user06@REALM')).toBe('user06');
  conf.set('hadoop.security.auth_to_local.mechanism', 'mit');
  expect(createHadoopUserNameMapper(conf, true, 'REALM')('user06@OTHER')).toBe('user06@OTHER');
  expect(resolveHadoopKerberosPrincipal('nn/_HOST@REALM', 'EXAMPLE.COM')).toBe('nn/example.com@REALM');
  expect(splitHadoopKerberosPrincipal('nn/example@REALM')).toMatchObject({ service: 'nn', host: 'example' });
  expect(parseHadoopRpcQop('authentication,integrity,privacy')).toEqual(['authentication', 'integrity', 'privacy']);
  expect(() => parseHadoopRpcQop('unknown')).toThrow();
});

it('loads writable and protobuf credentials and selects tokens for logical and RPC services', async () => {
  const root = await mkdtemp(join(tmpdir(), 'hadoop-credentials-'));
  const identifier = encodeHdfsDelegationTokenIdentifier({ owner: 'user03', renewer: 'user03', realUser: '',
    issueDate: 1n, maxDate: 10000n, sequenceNumber: 1, masterKeyId: 1 });
  const token = (alias, kind, service) => ({ alias, kind, service, identifier, password: Buffer.from('secret') });
  const tokens = new Map([
    ['logical', token('logical', 'HDFS_DELEGATION_TOKEN', 'ha-hdfs:cluster')],
    ['rpc', token('rpc', 'HDFS_DELEGATION_TOKEN', '127.0.0.1:8020')],
    ['web', token('web', 'WEBHDFS delegation', '127.0.0.1:9870')],
    ['sweb', token('sweb', 'SWEBHDFS delegation', 'ha-swebhdfs:cluster')],
  ]);
  const storage = { tokens, secretKeys: new Map([['key', Buffer.alloc(300, 7)]]) };
  const bytes = encodeHadoopCredentials(storage);
  expect(decodeHadoopCredentials(bytes)).toEqual(storage);
  const protoToken = new ProtobufWriter().writeBytes(1, identifier).writeBytes(2, Buffer.from('secret'))
    .writeString(3, 'HDFS_DELEGATION_TOKEN').writeString(4, 'ha-hdfs:cluster').toBuffer();
  const entry = new ProtobufWriter().writeMessage(2, protoToken).writeString(1, 'logical').toBuffer();
  const secret = new ProtobufWriter().writeString(1, 'key').writeBytes(3, Buffer.from('value')).toBuffer();
  const message = new ProtobufWriter().writeMessage(1, entry).writeMessage(2, secret).writeUInt32(99, 1).toBuffer();
  const proto = Buffer.concat([Buffer.from('HDTS\x01', 'binary'), encodeDelimitedMessage(message)]);
  expect(decodeHadoopCredentials(proto).tokens.get('logical')).toEqual(tokens.get('logical'));
  expect(decodeHadoopCredentials(proto).secretKeys.get('key').toString()).toBe('value');
  for (const invalid of [Buffer.alloc(0), Buffer.from('HDTS\x02', 'binary'), bytes.subarray(0, 6),
    Buffer.concat([bytes, Buffer.from([1])]), Buffer.from('HDTS\x00\xff', 'binary')]) {
    expect(() => decodeHadoopCredentials(invalid)).toThrow();
  }
  const conf = new HdfsConfiguration(); conf.set('hadoop.security.token.service.use_ip', 'false');
  const endpoint = { host: '127.0.0.1', port: 8020 };
  const web = [{ baseUrl: 'http://127.0.0.1:9870' }];
  try {
    await withHadoopCredentials(bytes, async () => {
      expect((await getHadoopCredentials()).tokens.size).toBe(4);
      expect((await getHdfsDelegationToken([endpoint], 'cluster', conf)).effectiveUser).toBe('user03');
      expect((await getHdfsDelegationToken([endpoint], undefined, conf)).identifier).toEqual(identifier);
      expect(await getHdfsDelegationToken([endpoint], 'missing', conf)).toBeUndefined();
      expect(await getHdfsTokenService(endpoint, 'cluster', conf)).toBe('ha-hdfs:cluster');
      expect(await getHdfsTokenService(endpoint, undefined, conf)).toBe('127.0.0.1:8020');
      expect((await getWebHdfsDelegationToken(web, 'webhdfs', undefined, conf)).owner).toBe('user03');
      expect((await getWebHdfsDelegationToken([], 'swebhdfs', 'cluster', conf)).owner).toBe('user03');
      expect(await getWebHdfsTokenService(web[0], 'webhdfs', undefined, conf)).toBe('127.0.0.1:9870');
      expect(await getWebHdfsTokenService(web[0], 'swebhdfs', 'cluster', conf)).toBe('ha-swebhdfs:cluster');
      await withHadoopCredentials(undefined, async () => expect((await getHadoopCredentials()).tokens.size).toBe(4));
    });
    const path = join(root, 'credentials'); await writeFile(path, proto);
    vi.stubEnv(HADOOP_TOKEN_FILE_LOCATION_ENV, path);
    expect((await withHadoopCredentials(undefined, getHadoopCredentials)).tokens.size).toBe(1);
    vi.stubEnv(HADOOP_TOKEN_FILE_LOCATION_ENV, '');
    await expect(withHadoopCredentials(undefined, getHadoopCredentials)).rejects.toThrow();
  } finally { vi.unstubAllEnvs(); await rm(root, { recursive: true, force: true }); }
});
