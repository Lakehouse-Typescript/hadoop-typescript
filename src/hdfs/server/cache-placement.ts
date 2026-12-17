import { HdfsDataNodeReplicaState, type HdfsDataNodeBlockReport, type HdfsDataNodeCacheCommand } from '../protocol/data-node-protocol.js';
import type { HdfsCacheBlockRequirement } from './cache-manager.js';

export interface HdfsCachePlacementNode {
  readonly uuid: string;
  readonly capacity: bigint;
  readonly used: bigint;
  readonly blocks: readonly HdfsDataNodeBlockReport[];
}

export interface HdfsPendingCacheCommand {
  readonly action: 'CACHE' | 'UNCACHE';
  readonly sentAt: number;
}

export function planHdfsCachePlacement(
  requirements: ReadonlyMap<bigint, HdfsCacheBlockRequirement>,
  nodes: readonly HdfsCachePlacementNode[],
  reports: ReadonlyMap<string, ReadonlySet<bigint>>,
  pending: ReadonlyMap<string, ReadonlyMap<bigint, HdfsPendingCacheCommand>>,
): ReadonlyMap<string, ReadonlySet<bigint>> {
  const holders = new Map<bigint, string[]>();
  const available = new Map<string, bigint>();
  const result = new Map<string, Set<bigint>>();
  for (const node of nodes) {
    available.set(node.uuid, node.capacity > node.used ? node.capacity - node.used : 0n);
    result.set(node.uuid, new Set());
    if (node.capacity <= 0n) continue;
    for (const block of node.blocks) {
      const wanted = requirements.get(block.blockId);
      if (wanted === undefined || block.generationStamp !== wanted.generationStamp || block.numBytes !== wanted.numBytes
        || block.state !== undefined && block.state !== HdfsDataNodeReplicaState.FINALIZED) continue;
      const replicas = holders.get(block.blockId) ?? [];
      if (!replicas.includes(node.uuid)) replicas.push(node.uuid);
      holders.set(block.blockId, replicas);
    }
  }
  for (const [id, requirement] of requirements) {
    const replicas = holders.get(id);
    if (replicas === undefined) continue;
    const priority = (uuid: string): number => reports.get(uuid)?.has(id) ? 0
      : pending.get(uuid)?.get(id)?.action === 'CACHE' ? 1 : 2;
    replicas.sort((a, b) => priority(a) - priority(b) || (a < b ? -1 : a > b ? 1 : 0));
    let count = 0;
    for (const uuid of replicas) {
      if (count >= requirement.replication) break;
      const cached = reports.get(uuid)?.has(id) === true;
      const inProgress = pending.get(uuid)?.get(id)?.action === 'CACHE';
      const free = available.get(uuid) ?? 0n;
      if (!cached && !inProgress && free < requirement.numBytes) continue;
      result.get(uuid)!.add(id);
      if (!cached) available.set(uuid, free > requirement.numBytes ? free - requirement.numBytes : 0n);
      count++;
    }
  }
  return result;
}

export function getHdfsCacheCommands(
  blockPoolId: string,
  desired: ReadonlySet<bigint>,
  reported: ReadonlySet<bigint>,
  pending: ReadonlyMap<bigint, HdfsPendingCacheCommand>,
  now: number,
  retryIntervalMs: number,
  maximum: number,
): readonly HdfsDataNodeCacheCommand[] {
  const cache: bigint[] = [], uncache: bigint[] = [];
  const shouldSend = (id: bigint, action: 'CACHE' | 'UNCACHE'): boolean => {
    const previous = pending.get(id);
    return previous === undefined || previous.action !== action || now - previous.sentAt >= retryIntervalMs;
  };
  for (const id of desired) {
    if (!reported.has(id) && shouldSend(id, 'CACHE') && cache.length < maximum) cache.push(id);
  }
  const removals = new Set(reported);
  for (const [id, command] of pending) if (command.action === 'CACHE') removals.add(id);
  for (const id of removals) {
    if (!desired.has(id) && shouldSend(id, 'UNCACHE') && uncache.length < maximum) uncache.push(id);
  }
  return [
    ...(cache.length === 0 ? [] : [{ action: 'CACHE' as const, blockPoolId, blockIds: cache }]),
    ...(uncache.length === 0 ? [] : [{ action: 'UNCACHE' as const, blockPoolId, blockIds: uncache }]),
  ];
}
