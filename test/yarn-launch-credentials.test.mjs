import { expect, it } from 'vitest';
import { ProtobufWriter } from '../src/common/io/index.js';
import { encodeHadoopCredentials } from '../src/common/security/credentials.js';
import {
  addYarnCredentialToken, createYarnAMRMToken, decodeYarnAMRMTokenIdentifier, decodeYarnCredentials,
  getYarnAMRMTokenFromCredentials, injectYarnAMRMToken, selectYarnCredentialTokens,
} from '../src/yarn/protocol/amrm-token.js';
import { decodeYarnContainerLaunchContext, encodeYarnContainerLaunchContext } from '../src/yarn/protocol/container-management-protocol.js';

const attempt = { applicationId: { clusterTimestamp: 12n, id: 3 }, attemptId: 1 };
const token = { ...createYarnAMRMToken(attempt, 4, Buffer.from('fixture key')), alias: 'amrm' };
const delegation = { alias: 'filesystem', identifier: Buffer.from('id'), password: Buffer.from('fixture'),
  kind: 'HDFS_DELEGATION_TOKEN', service: 'test' };

it('adds application credentials while preserving launch settings', () => {
  const original = encodeHadoopCredentials({ tokens: new Map([[delegation.alias, delegation]]), secretKeys: new Map() });
  const context = encodeYarnContainerLaunchContext({ tokens: original, commands: ['run'],
    environment: { PATH: '/bin', MODE: 'old' }, serviceData: [{ key: 'service', value: Buffer.from('data') }] });
  const updated = decodeYarnContainerLaunchContext(injectYarnAMRMToken(context, token, { MODE: 'new', EXTRA: 'yes' }));
  expect(updated.environment).toEqual({ PATH: '/bin', MODE: 'new', EXTRA: 'yes' });
  expect(updated.commands).toEqual(['run']);
  expect(updated.serviceData).toEqual([{ key: 'service', value: Buffer.from('data') }]);
  expect(decodeYarnAMRMTokenIdentifier(token.identifier)).toEqual({ applicationAttemptId: attempt, keyId: 4 });
  expect(getYarnAMRMTokenFromCredentials(updated.tokens, attempt)).toMatchObject({ identifier: token.identifier });
  expect(getYarnAMRMTokenFromCredentials(updated.tokens, { ...attempt, attemptId: 2 })).toBeUndefined();
  const selected = selectYarnCredentialTokens(updated.tokens, [delegation.kind, token.kind]);
  expect([...decodeYarnCredentials(selected).tokens.keys()]).toEqual(['filesystem']);
  expect(selectYarnCredentialTokens(updated.tokens, ['unused'])).toBeUndefined();
  expect(decodeYarnCredentials(addYarnCredentialToken(undefined, token)).tokens.get('amrm')).toEqual(token);
  const empty = decodeYarnContainerLaunchContext(injectYarnAMRMToken(encodeYarnContainerLaunchContext({ commands: ['run'] }), token));
  expect(empty.commands).toEqual(['run']);
  expect(getYarnAMRMTokenFromCredentials(empty.tokens)).toBeDefined();
});

it('reports incomplete or ambiguous application credential metadata', () => {
  expect(() => decodeYarnAMRMTokenIdentifier(Buffer.alloc(0))).toThrow(/missing/);
  const two = addYarnCredentialToken(addYarnCredentialToken(undefined, token), { ...token, alias: 'second' });
  expect(() => getYarnAMRMTokenFromCredentials(two, attempt)).toThrow(/multiple/);
  const extra = new ProtobufWriter().writeString(5, 'command').toBuffer();
  expect(decodeYarnContainerLaunchContext(injectYarnAMRMToken(extra, token)).commands).toEqual(['command']);
});
