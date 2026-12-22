import { Readable } from 'node:stream';
import { expect, it } from 'vitest';
import { decodeHadoopCredentials } from '../src/common/security/credentials.js';
import { encodeHdfsDelegationTokenUrl } from '../src/hdfs/protocol/delegation-token.js';
import { decodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';
import { parseYarnWebAppPriority, parseYarnWebAppQueue, parseYarnWebAppState, parseYarnWebAppTimeout,
  parseYarnWebNodeId, parseYarnWebNodeLabels, parseYarnWebNodeMappings, parseYarnWebSubmission,
  readYarnWebBody, YarnWebRequestError } from '../src/yarn/server/resource-manager-web-request.js';

function request(content, type) {
  const stream = Readable.from([Buffer.from(content)]);
  stream.headers = { 'content-type': type };
  return stream;
}

it('reads JSON and XML request bodies with Hadoop field names', async () => {
  const json = await readYarnWebBody(request('{"app":{"count":9007199254740993}}', 'application/json'), 'app');
  expect(json.count).toBe(9007199254740993n);
  const xml = '<app><queue>default</queue><tags><tag>one</tag><tag>two</tag></tags></app>';
  expect(await readYarnWebBody(request(xml, 'application/xml; charset=utf-8'), 'app'))
    .toEqual({ queue: 'default', tags: { tag: ['one', 'two'] } });
  await expect(readYarnWebBody(request('{', 'application/json'), 'app')).rejects.toMatchObject({ status: 400 });
  await expect(readYarnWebBody(request('text', 'text/plain'), 'app')).rejects.toMatchObject({ status: 415 });
});

it('parses application submissions and launch resources', () => {
  const body = {
    'application-id': 'application_123_0001', 'application-name': 'batch', queue: 'default',
    'application-type': 'MAPREDUCE', priority: '2', 'max-app-attempts': 3,
    'attempt-failures-validity-interval': '10000', 'unmanaged-AM': 'true',
    'keep-containers-across-application-attempts': 'false', 'application-tags': { tag: ['batch', 'daily'] },
    'app-node-label-expression': 'gpu', 'am-container-node-label-expression': 'cpu',
    resource: { memorySize: '2048', virtualCores: '2' },
    'am-container-spec': {
      'local-resources': { entry: [{ key: 'local', value: {
        resource: '/tmp/input', size: 10, timestamp: 20, type: 'FILE', visibility: 'PRIVATE',
      } }, { key: 'archive', value: {
        resource: 'hdfs://namenode:8020/data/archive', size: 30, timestamp: 40,
        type: 'PATTERN', visibility: 'APPLICATION', pattern: 'lib/.*',
      } }] },
      environment: { entry: [{ key: 'MODE', value: 'batch' }] },
      commands: { command: ['run', 'finish'] }, 'application-acls': { VIEW_APP: '*' },
      'service-data': { service: 'aGVsbG8=' },
    },
  };
  const result = parseYarnWebSubmission(body);
  expect(result).toMatchObject({ applicationId: { id: 1, clusterTimestamp: 123n }, applicationName: 'batch',
    resource: { memory: 2048n, virtualCores: 2 }, priority: 2, maxAppAttempts: 3,
    attemptFailuresValidityInterval: 10000n, unmanagedApplication: true,
    applicationTags: ['batch', 'daily'], nodeLabelExpression: 'gpu',
    amContainerResourceRequest: { nodeLabelExpression: 'cpu' } });
  const launch = decodeYarnContainerLaunchContext(result.applicationMasterContainerSpec);
  expect(launch.commands).toEqual(['run', 'finish']);
  expect(launch.environment).toEqual({ MODE: 'batch' });
  expect(launch.localResources.get('local').resource.file).toBe('/tmp/input');
  expect(launch.localResources.get('archive').resource).toMatchObject({ scheme: 'hdfs', host: 'namenode', port: 8020, file: '/data/archive' });
  expect(() => parseYarnWebSubmission({ ...body, 'application-id': 'invalid' })).toThrow(YarnWebRequestError);
  expect(() => parseYarnWebSubmission({ ...body, 'reservation-id': 'invalid' })).toThrow(YarnWebRequestError);
});

it('reads serialized launch credentials and reports incomplete tokens', () => {
  const token = { identifier: Buffer.from('example identifier'), password: Buffer.from('placeholder'),
    kind: 'TEST', service: 'example' };
  const encoded = encodeHdfsDelegationTokenUrl(token);
  const submission = value => parseYarnWebSubmission({
    'application-id': 'application_123_0001', resource: { memory: 1024, vCores: 1 },
    'am-container-spec': { credentials: { tokens: { example: value }, secrets: { setting: 'aGVsbG8=' } } },
  });
  const launch = decodeYarnContainerLaunchContext(submission(encoded).applicationMasterContainerSpec);
  const credentials = decodeHadoopCredentials(launch.tokens);
  expect(credentials.tokens.get('example')).toEqual({ ...token, alias: 'example' });
  expect(credentials.secretKeys.get('setting')).toEqual(Buffer.from('hello'));
  for (const value of [Buffer.from([0]).toString('base64url'), Buffer.concat([
    Buffer.from(encoded, 'base64url'), Buffer.from([0]),
  ]).toString('base64url')]) {
    expect(() => submission(value)).toThrow(/Invalid Hadoop credential token/);
  }
});

it('parses application updates and node label mappings', () => {
  expect(parseYarnWebAppState({ state: 'KILLED', diagnostics: 'requested' })).toEqual({ state: 'KILLED', diagnostics: 'requested' });
  expect(parseYarnWebAppQueue({ queue: 'default' })).toBe('default');
  expect(parseYarnWebAppPriority({ priority: '3' })).toBe(3);
  expect(parseYarnWebAppTimeout({ type: 'lifetime', expiryTime: '2030-01-01T00:00:00.000Z' }))
    .toBe('2030-01-01T00:00:00.000Z');
  expect(parseYarnWebNodeId('[::1]:1234')).toEqual({ host: '::1', port: 1234 });
  expect(parseYarnWebNodeId('host')).toEqual({ host: 'host', port: 0 });
  expect(parseYarnWebNodeLabels({ nodeLabelInfo: [{ name: 'gpu' }, { name: 'shared', exclusivity: 'false' }] }))
    .toEqual([{ name: 'gpu', exclusive: true }, { name: 'shared', exclusive: false }]);
  expect(parseYarnWebNodeMappings({ nodeToLabels: [{ nodeId: 'host:1234', labels: { labels: ['gpu'] } }] }))
    .toEqual([{ nodeId: { host: 'host', port: 1234 }, labels: ['gpu'] }]);
  expect(() => parseYarnWebNodeId('host:65536')).toThrow(YarnWebRequestError);
  expect(() => parseYarnWebAppTimeout({ type: 'invalid', expiryTime: 'x' })).toThrow(YarnWebRequestError);
});
