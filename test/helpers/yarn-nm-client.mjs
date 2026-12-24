import { formatApplicationAttemptId } from '../../src/yarn/index.js';
import { YarnContainerManagementClient } from '../../src/yarn/client/container-management-client.js';
import {
  createYarnNMToken, decodeYarnNMToken, decodeYarnNMTokenIdentifier, encodeYarnNMToken,
} from '../../src/yarn/protocol/nm-token.js';

/** Connects to the token's NodeManager, as an application master does with an NMToken from the ResourceManager. */
export async function connectWithNMToken(encodedToken, configuration) {
  const { nodeId, token } = decodeYarnNMToken(encodedToken);
  const { applicationAttemptId } = decodeYarnNMTokenIdentifier(token.identifier);
  return YarnContainerManagementClient.connect({ host: nodeId.host, port: nodeId.port, configuration,
    token: { identifier: token.identifier, password: token.password,
      effectiveUser: formatApplicationAttemptId(applicationAttemptId) } });
}

/** Signs an NMToken with the key passed to the ResourceManager as nmTokenMasterKey, for tests without a master. */
export function signNMToken(masterKey, nodeId, applicationAttemptId, appSubmitter) {
  return encodeYarnNMToken(createYarnNMToken({ applicationAttemptId, nodeId, appSubmitter, keyId: 1 }, masterKey));
}
