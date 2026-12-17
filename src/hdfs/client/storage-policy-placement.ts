import {
  HdfsStorageType, type HdfsDataNodeInfo, type HdfsLocatedBlock,
} from '../protocol/block-locations.js';
import { HdfsDataNodeStorageState } from '../protocol/data-node-protocol.js';
import {
  HdfsDataNodeAdminState, type HdfsDataNodeStorageReportInfo,
} from '../protocol/data-node-report.js';
import {
  getHdfsStripedInternalBlockId, getHdfsStripedInternalBlockLength,
} from '../protocol/erasure-coding-codec.js';
import type { HdfsErasureCodingPolicy } from '../protocol/erasure-coding-policy.js';
import { chooseHdfsStorageTypes, type HdfsBlockStoragePolicy } from '../protocol/storage-policy.js';

export interface HdfsStoragePolicyMove {
  readonly block: HdfsLocatedBlock;
  readonly source: HdfsDataNodeInfo;
  readonly target: HdfsDataNodeInfo;
  readonly storageType: HdfsStorageType;
  readonly storageId: string;
}

export interface HdfsStoragePolicyPlacement {
  readonly satisfied: boolean;
  readonly moves: readonly HdfsStoragePolicyMove[];
}

/** Plans storage moves while preserving the DataNodes that already hold the block. */
export function planHdfsStoragePolicyPlacement(
  block: HdfsLocatedBlock, policy: HdfsBlockStoragePolicy, replication: number,
  reports: readonly HdfsDataNodeStorageReportInfo[], reserved: Map<string, bigint>,
  erasureCodingPolicy?: HdfsErasureCodingPolicy,
): HdfsStoragePolicyPlacement {
  const striped = block.blockIndices !== undefined;
  if (striped && ![2, 7, 12].includes(policy.id)) return { satisfied: true, moves: [] };
  if (block.corrupt || block.locations.length !== block.storageTypes.length
    || (striped && (erasureCodingPolicy === undefined || block.blockIndices!.length !== block.locations.length))) {
    return { satisfied: false, moves: [] };
  }
  if (striped && block.blockIndices!.some((index) => !Number.isInteger(index) || index < 0
    || index >= erasureCodingPolicy!.schema.dataUnits + erasureCodingPolicy!.schema.parityUnits)) {
    return { satisfied: false, moves: [] };
  }

  const required = striped ? block.locations.length : replication;
  const missing = chooseHdfsStorageTypes(policy, required, [], new Set(), false);
  const excess: number[] = [];
  for (let index = 0; index < block.locations.length; index += 1) {
    const match = missing.indexOf(block.storageTypes[index]!);
    if (match < 0) excess.push(index);
    else missing.splice(match, 1);
  }
  let sufficientLocations = block.locations.length >= replication;
  if (striped) {
    const policy = erasureCodingPolicy!;
    const totalUnits = policy.schema.dataUnits + policy.schema.parityUnits;
    let requiredUnits = 0;
    for (let index = 0; index < totalUnits; index += 1) {
      if (getHdfsStripedInternalBlockLength(block.numBytes, policy, index) > 0n) requiredUnits += 1;
    }
    const present = new Set(block.blockIndices!.filter((index) => (
      getHdfsStripedInternalBlockLength(block.numBytes, policy, index) > 0n
    )));
    sufficientLocations = present.size >= requiredUnits;
  }
  if (missing.length === 0) return { satisfied: sufficientLocations, moves: [] };

  const live = reports.filter((report) => report.dataNode.adminState === HdfsDataNodeAdminState.NORMAL);
  const occupied = new Set(block.locations.map((node) => node.datanodeUuid));
  const usedSources = new Set<number>();
  const moves: HdfsStoragePolicyMove[] = [];

  const internalBlock = (index: number): HdfsLocatedBlock => {
    if (!striped) return block;
    const shard = block.blockIndices![index]!;
    const ec = erasureCodingPolicy!;
    return {
      ...block, blockId: getHdfsStripedInternalBlockId(block.blockId, shard, ec),
      numBytes: getHdfsStripedInternalBlockLength(block.numBytes, ec, shard),
      blockToken: block.blockTokens?.[index] ?? block.blockToken,
    };
  };
  const choose = (local: boolean): void => {
    for (let position = 0; position < missing.length;) {
      const storageType = missing[position]!;
      let selected: {
        index: number; target: HdfsDataNodeInfo; storageId: string; key: string; rank: number; block: HdfsLocatedBlock;
      } | undefined;
      for (const index of excess) {
        if (usedSources.has(index)) continue;
        const source = block.locations[index]!;
        const replica = internalBlock(index);
        if (replica.numBytes === 0n) continue;
        for (const report of live) {
          const sameNode = report.dataNode.datanodeUuid === source.datanodeUuid;
          if (sameNode !== local || (!sameNode && occupied.has(report.dataNode.datanodeUuid))) continue;
          for (const storage of report.storageReports) {
            if (storage.storageType !== storageType || storage.failed
              || (storage.storageState !== undefined && storage.storageState !== HdfsDataNodeStorageState.NORMAL)
              || (sameNode && storage.storageUuid === block.storageIds[index])) continue;
            const key = report.dataNode.datanodeUuid + '\0' + storage.storageUuid;
            if (storage.remaining - (reserved.get(key) ?? 0n) < replica.numBytes) continue;
            const rank = sameNode ? 0 : source.networkLocation !== undefined
              && source.networkLocation === report.dataNode.networkLocation ? 1 : 2;
            if (selected === undefined || rank < selected.rank) {
              selected = { index, target: report.dataNode, storageId: storage.storageUuid, key, rank, block: replica };
            }
          }
        }
      }
      if (selected === undefined) {
        position += 1;
        continue;
      }
      const source = block.locations[selected.index]!;
      moves.push({ block: selected.block, source, target: selected.target, storageType, storageId: selected.storageId });
      usedSources.add(selected.index);
      occupied.add(selected.target.datanodeUuid);
      reserved.set(selected.key, (reserved.get(selected.key) ?? 0n) + selected.block.numBytes);
      missing.splice(position, 1);
    }
  };
  choose(true);
  choose(false);
  return { satisfied: false, moves };
}
