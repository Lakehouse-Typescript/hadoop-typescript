import type { YarnConfiguration } from '../../common/config/index.js';
import { createYarnResource, getYarnResourceTypes } from '../resource-calculator.js';
import type { YarnResource } from '../protocol/application-client-protocol.js';
import type { YarnNodeResourceUpdate } from '../protocol/node-resource-protocol.js';
import type { YarnNodeId } from '../protocol/resource-tracker-protocol.js';

/** Reads Hadoop's dynamic-resources.xml node overrides. */
export function loadDynamicNodeResources(
  configuration: YarnConfiguration, resourceTypes: YarnResource,
): ReadonlyMap<string, YarnNodeResourceUpdate> {
  const source = configuration.clone().addOptionalResource('dynamic-resources.xml');
  const updates = new Map<string, YarnNodeResourceUpdate>();
  for (const key of source.getTrimmedStrings('yarn.resource.dynamic.nodes')) {
    const nodeId = parseNodeId(key);
    const prefix = 'yarn.resource.dynamic.' + key + '.';
    const memory = source.getInt(prefix + 'memory', 8192);
    const virtualCores = source.getInt(prefix + 'vcores', 8);
    const overCommitTimeoutMs = source.getInt(prefix + 'overcommittimeout', -1);
    if (memory < 0 || virtualCores < 0) throw new RangeError('Invalid dynamic YARN resource for node ' + key);
    const values = new Map(getYarnResourceTypes(resourceTypes).map((name) => [
      name, name === 'memory-mb' ? BigInt(memory) : name === 'vcores' ? BigInt(virtualCores) : 0n,
    ]));
    updates.set(key, { nodeId, resource: createYarnResource(values, resourceTypes), overCommitTimeoutMs });
  }
  return updates;
}

function parseNodeId(key: string): YarnNodeId {
  const separator = key.lastIndexOf(':');
  const host = key.slice(0, separator);
  const portText = key.slice(separator + 1);
  const port = Number(portText);
  if (separator <= 0 || !/^\d+$/u.test(portText) || !Number.isSafeInteger(port) || port < 0 || port > 65535) {
    throw new RangeError('Invalid dynamic YARN node ID: ' + key);
  }
  return { host, port };
}
