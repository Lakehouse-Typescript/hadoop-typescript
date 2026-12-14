import type { YarnConfiguration } from '../../common/config/index.js';
import type { YarnNodeId } from '../protocol/resource-tracker-protocol.js';
import type { YarnNodeIdToLabels } from '../protocol/node-label-protocol.js';

/** Supplies ResourceManager node partitions for the requested NodeManagers. */
export interface YarnNodeLabelsMappingProvider {
  start?(configuration: YarnConfiguration): void | Promise<void>;
  getNodeLabels(
    nodes: readonly YarnNodeId[],
  ): readonly YarnNodeIdToLabels[] | null | undefined
    | Promise<readonly YarnNodeIdToLabels[] | null | undefined>;
  close?(): void | Promise<void>;
}
