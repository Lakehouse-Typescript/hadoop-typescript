import type { HdfsDataNodeBlockReport } from '../protocol/data-node-protocol.js';

/** The replicas that each storage of the DataNodes holds, as last reported. */
export class ReportedBlocks {
  readonly #byDataNode = new Map<string, Map<string, Map<bigint, HdfsDataNodeBlockReport>>>();

  /** Replaces all replicas of a storage. */
  setStorage(dataNodeUuid: string, storageUuid: string, blocks: readonly HdfsDataNodeBlockReport[]): void {
    const replicas = this.getStorage(dataNodeUuid, storageUuid);
    replicas.clear();
    for (const block of blocks) replicas.set(block.blockId, block);
  }

  /** Returns the replicas of a storage, for reading and changing. */
  getStorage(dataNodeUuid: string, storageUuid: string): Map<bigint, HdfsDataNodeBlockReport> {
    let storages = this.#byDataNode.get(dataNodeUuid);
    if (storages === undefined) {
      storages = new Map();
      this.#byDataNode.set(dataNodeUuid, storages);
    }
    let replicas = storages.get(storageUuid);
    if (replicas === undefined) {
      replicas = new Map();
      storages.set(storageUuid, replicas);
    }
    return replicas;
  }

  removeDataNode(dataNodeUuid: string): void {
    this.#byDataNode.delete(dataNodeUuid);
  }

  storages(dataNodeUuid: string): Iterable<readonly [string, ReadonlyMap<bigint, HdfsDataNodeBlockReport>]> {
    return this.#byDataNode.get(dataNodeUuid) ?? [];
  }

  /** Returns the replicas of a block on a DataNode, or on one of its storages. */
  find(dataNodeUuid: string, blockId: bigint, storageUuid?: string): readonly HdfsDataNodeBlockReport[] {
    const found: HdfsDataNodeBlockReport[] = [];
    for (const [uuid, replicas] of this.storages(dataNodeUuid)) {
      const replica = storageUuid === undefined || uuid === storageUuid ? replicas.get(blockId) : undefined;
      if (replica !== undefined) found.push(replica);
    }
    return found;
  }

  count(dataNodeUuid: string): number {
    let count = 0;
    for (const [, replicas] of this.storages(dataNodeUuid)) count += replicas.size;
    return count;
  }

  /** Returns all replicas on a DataNode, and one that two storages report alike only once. */
  list(dataNodeUuid: string): readonly HdfsDataNodeBlockReport[] {
    const storages = [...this.storages(dataNodeUuid)];
    if (storages.length === 1) return [...storages[0]![1].values()];
    const blocks = new Map<string, HdfsDataNodeBlockReport>();
    for (const [, replicas] of storages) {
      for (const block of replicas.values()) blocks.set(`${block.blockId}:${block.generationStamp}:${block.numBytes}`, block);
    }
    return [...blocks.values()];
  }
}
