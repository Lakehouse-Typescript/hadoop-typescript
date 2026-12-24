import { createHash, randomUUID } from 'node:crypto';
import { copyFile, mkdir, open, readFile, readdir, rename, rm, stat, statfs, type FileHandle } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { ChecksumType, DataChecksum, IOException } from '../../common/io/index.js';
import { HdfsDataNodeReplicaState } from '../protocol/data-node-protocol.js';
import {
  appendBlockChecksums, createBlockMetadata, getBlockMetadataPath, getVisibleBlockChecksum, readBlockChecksums, readBlockMetadataHeader,
  restoreBlockMetadata, trimBlockMetadata, validateBlockMetadata, verifyBlockRange, verifyBlockTailChecksum, verifyInterruptedAppend,
} from './block-metadata.js';

export interface HdfsDataNodeBlockId {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
}

export interface HdfsStoredBlock extends HdfsDataNodeBlockId {
  readonly numBytes: bigint;
  readonly checksum: DataChecksum;
  readonly state: HdfsDataNodeReplicaState;
  readonly recoveryId?: bigint;
  readonly originalState?: HdfsDataNodeReplicaState;
}

export interface HdfsOpenBlock extends HdfsStoredBlock {
  readonly file: FileHandle;
  readonly metadata: FileHandle;
  readonly visibleLastChecksum?: Buffer;
}

interface BlockRecord {
  key: string;
  dataPath: string;
  blockPoolId: string;
  blockId: bigint;
  generationStamp: bigint;
  numBytes: bigint;
  checksum: DataChecksum;
  state: HdfsDataNodeReplicaState;
  recoveryId?: bigint;
  originalState?: HdfsDataNodeReplicaState;
  pendingRecoveryLength?: bigint;
  pendingRecoveryChecksum?: number;
  /** Bytes of an open replica that readers may see. Unknown after a restart, when the replica awaits recovery. */
  acknowledgedLength?: bigint;
}

interface BlockManifest {
  readonly formatVersion: 1;
  readonly blockPoolId: string;
  readonly blockId: string;
  readonly generationStamp: string;
  readonly numBytes: string;
  readonly checksumType: number;
  readonly bytesPerChecksum: number;
  readonly checksumMetadataVersion?: 1;
  readonly state?: number;
  readonly recoveryId?: string;
  readonly originalState?: number;
  readonly pendingRecoveryLength?: string;
  readonly pendingRecoveryChecksum?: number;
}

/** Persistent local storage for DataNode replicas and their recovery state. */
export class HdfsDataNodeBlockStore {
  readonly #directory: string;
  readonly #maximumBlockLength: bigint;
  readonly #blocks = new Map<string, BlockRecord>();
  readonly #activeWrites = new Map<string, HdfsDataNodeBlockWriteSession>();
  readonly #openingWrites = new Set<string>();
  readonly #replicaRecoveryOperations = new Map<string, Promise<void>>();
  #initialized = false;
  #initializing: Promise<void> | undefined;

  constructor(directory: string, maximumBlockLength: number | bigint) {
    if (directory.length === 0) throw new RangeError('HDFS DataNode storage directory must not be empty');
    this.#directory = resolve(directory);
    this.#maximumBlockLength = toNonNegativeBigInt(maximumBlockLength, 'maximum block length');
    if (this.#maximumBlockLength < 1n) throw new RangeError('Maximum HDFS block length must be positive');
    if (this.#maximumBlockLength > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError('Maximum HDFS block length exceeds the safe local file offset range');
    }
  }

  async initialize(): Promise<void> {
    if (this.#initialized) return;
    this.#initializing ??= this.initializeStore();
    const initializing = this.#initializing;
    try {
      await initializing;
    } finally {
      if (this.#initializing === initializing) this.#initializing = undefined;
    }
  }

  private async initializeStore(): Promise<void> {
    this.#blocks.clear();
    await mkdir(this.#directory, { recursive: true });
    const entries = await readdir(this.#directory, { withFileTypes: true });
    const manifestNames = new Set(entries.filter((entry) => entry.isFile() && entry.name.endsWith('.json'))
      .map((entry) => entry.name.slice(0, -'.json'.length)));
    for (const entry of entries) {
      if (!entry.isFile()) continue;
      if (entry.name.startsWith('.incoming-')
        || entry.name.startsWith('.manifest-')
        || entry.name.startsWith('.metadata-')
        || entry.name.startsWith('.recovery-')) {
        await rm(join(this.#directory, entry.name), { force: true });
        continue;
      }
      if (entry.name.endsWith('.data') && !manifestNames.has(entry.name.slice(0, -'.data'.length))) {
        await rm(join(this.#directory, entry.name), { force: true });
        continue;
      }
      if (entry.name.endsWith('.meta') && !manifestNames.has(entry.name.slice(0, -'.meta'.length))) {
        await rm(join(this.#directory, entry.name), { force: true });
        continue;
      }
      if (!entry.name.endsWith('.json')) continue;
      const manifestPath = join(this.#directory, entry.name);
      const manifest = parseManifest(await readBlockManifest(manifestPath));
      const key = createBlockKey(manifest.blockPoolId, manifest.blockId);
      const dataPath = `${manifestPath.slice(0, -'.json'.length)}.data`;
      const dataStats = await stat(dataPath, { bigint: true }).catch((error: unknown) => {
        throw new IOException(`Stored HDFS block ${manifest.blockId} is missing its data file`, { cause: error });
      });
      const state = manifest.state ?? HdfsDataNodeReplicaState.FINALIZED;
      if (manifest.numBytes > this.#maximumBlockLength) {
        throw new IOException(`Stored HDFS block ${manifest.blockId} exceeds the configured maximum block length`);
      }
      if (this.#blocks.has(key)) throw new IOException(`Duplicate stored HDFS block ${manifest.blockId}`);
      const record: BlockRecord = {
        key,
        dataPath,
        blockPoolId: manifest.blockPoolId,
        blockId: manifest.blockId,
        generationStamp: manifest.generationStamp,
        numBytes: manifest.numBytes,
        checksum: new DataChecksum(manifest.checksumType, manifest.bytesPerChecksum),
        state,
        ...(manifest.recoveryId === undefined
          ? {}
          : { recoveryId: parseUnsignedInteger(manifest.recoveryId, 'recovery ID') }),
        ...(manifest.originalState === undefined
          ? {}
          : { originalState: manifest.originalState as HdfsDataNodeReplicaState }),
        ...(manifest.pendingRecoveryLength === undefined
          ? {}
          : { pendingRecoveryLength: parseUnsignedInteger(manifest.pendingRecoveryLength, 'pending recovery length') }),
        ...(manifest.pendingRecoveryChecksum === undefined ? {} : { pendingRecoveryChecksum: manifest.pendingRecoveryChecksum }),
      };
      if (dataStats.size > this.#maximumBlockLength) {
        throw new IOException(`Stored HDFS block ${manifest.blockId} exceeds the configured maximum block length`);
      }
      const metadataPath = getBlockMetadataPath(dataPath);
      const hasMetadata = await stat(metadataPath).then(() => true, (error: unknown) => {
        if (isFileNotFound(error)) return false;
        throw error;
      });
      if (!hasMetadata) {
        if (manifest.hasChecksumMetadata) throw new IOException(`Stored HDFS block ${manifest.blockId} is missing checksum metadata`);
        const dataFile = await open(dataPath, 'r');
        try {
          await createBlockMetadata(metadataPath, dataFile, record.checksum, dataStats.size);
        } finally {
          await dataFile.close();
        }
      }
      await validateBlockMetadata(metadataPath, record.checksum,
        dataStats.size < manifest.numBytes ? dataStats.size : manifest.numBytes);
      if (record.pendingRecoveryLength !== undefined) {
        if (dataStats.size < record.pendingRecoveryLength) {
          throw new IOException(
            `Stored HDFS block ${manifest.blockId} has ${dataStats.size} bytes; pending recovery needs ${record.pendingRecoveryLength}`,
          );
        }
        await this.finishPendingReplicaRecovery(record);
        if (!manifest.hasChecksumMetadata) await this.persistManifest(record);
        this.#blocks.set(key, record);
        continue;
      }
      if (dataStats.size < manifest.numBytes
        || (dataStats.size > manifest.numBytes && state !== HdfsDataNodeReplicaState.RBW)) {
        throw new IOException(
          `Stored HDFS block ${manifest.blockId} has ${dataStats.size} bytes; metadata records ${manifest.numBytes}`,
        );
      }
      if (dataStats.size > manifest.numBytes) {
        const dataFile = await open(dataPath, 'r+');
        const metadata = await open(metadataPath, 'r');
        try {
          await verifyInterruptedAppend(dataFile, metadata, record.checksum, manifest.numBytes, dataStats.size);
          await trimBlockMetadata(dataFile, metadataPath, record.checksum, manifest.numBytes);
          await dataFile.truncate(Number(manifest.numBytes));
          await dataFile.sync();
        } finally {
          await metadata.close();
          await dataFile.close();
        }
      }
      if (!manifest.hasChecksumMetadata) await this.persistManifest(record);
      this.#blocks.set(key, record);
    }
    this.#initialized = true;
  }

  async beginWrite(
    block: HdfsDataNodeBlockId,
    checksum: DataChecksum,
  ): Promise<HdfsDataNodeBlockWriteSession> {
    await this.initialize();
    validateBlockId(block);
    const key = createBlockKey(block.blockPoolId, block.blockId);
    if (this.#blocks.has(key)) throw new IOException(`HDFS block ${block.blockId} already exists on this DataNode`);
    if (this.#activeWrites.has(key) || this.#openingWrites.has(key) || this.#replicaRecoveryOperations.has(key)) {
      throw new IOException(`HDFS block ${block.blockId} is already being modified`);
    }
    this.#openingWrites.add(key);
    try {
      return await this.beginWriteInternal(block, checksum, key);
    } finally {
      this.#openingWrites.delete(key);
    }
  }

  private async beginWriteInternal(
    block: HdfsDataNodeBlockId, checksum: DataChecksum, key: string,
  ): Promise<HdfsDataNodeBlockWriteSession> {
    const name = createBlockFileName(block.blockPoolId, block.blockId);
    const dataPath = join(this.#directory, `${name}.data`);
    const record: BlockRecord = {
      key,
      dataPath,
      ...block,
      numBytes: 0n,
      acknowledgedLength: 0n,
      checksum,
      state: HdfsDataNodeReplicaState.RBW,
    };
    let handle: FileHandle;
    try {
      handle = await open(dataPath, 'wx+');
    } catch (error) {
      throw new IOException(`Could not open storage for HDFS block ${block.blockId}`, { cause: error });
    }
    let metadata: FileHandle | undefined;
    try {
      const metadataPath = getBlockMetadataPath(dataPath);
      await createBlockMetadata(metadataPath, handle, checksum, 0n);
      metadata = await open(metadataPath, 'r+');
      const session = new HdfsDataNodeBlockWriteSession(this, block, checksum, key, handle, metadata, this.#maximumBlockLength);
      this.#blocks.set(key, record);
      this.#activeWrites.set(key, session);
      await this.persistManifest(record);
      return session;
    } catch (error) {
      this.#activeWrites.delete(key);
      this.#blocks.delete(key);
      await metadata?.close().catch(() => undefined);
      await handle.close().catch(() => undefined);
      await rm(dataPath, { force: true });
      await rm(getBlockMetadataPath(dataPath), { force: true });
      throw error;
    }
  }

  async beginAppend(
    block: HdfsDataNodeBlockId,
    generationStamp: bigint,
    expectedLength: bigint,
    checksum: DataChecksum,
  ): Promise<HdfsDataNodeBlockWriteSession> {
    await this.initialize();
    validateBlockId(block);
    const key = createBlockKey(block.blockPoolId, block.blockId);
    const record = this.#blocks.get(key);
    if (record === undefined || record.state !== HdfsDataNodeReplicaState.FINALIZED
      || record.generationStamp !== block.generationStamp || record.numBytes !== expectedLength
      || record.checksum.getChecksumType() !== checksum.getChecksumType()
      || record.checksum.getBytesPerChecksum() !== checksum.getBytesPerChecksum()
      || generationStamp <= block.generationStamp || this.#activeWrites.has(key) || this.#openingWrites.has(key)
      || this.#replicaRecoveryOperations.has(key)) {
      throw new IOException(`HDFS block ${block.blockId} is not available for append`);
    }
    return this.reopenReplica(record, generationStamp, expectedLength, checksum, block.generationStamp);
  }

  /** Retries an append on a replica that an earlier attempt may already have opened. */
  async recoverAppend(
    block: HdfsDataNodeBlockId,
    generationStamp: bigint,
    expectedLength: bigint,
    checksum: DataChecksum,
  ): Promise<HdfsDataNodeBlockWriteSession> {
    const record = await this.getReplicaForPipelineRecovery(block, generationStamp, checksum);
    this.requirePipelineLength(record, expectedLength);
    return this.reopenReplica(record, generationStamp, expectedLength, checksum,
      record.state === HdfsDataNodeReplicaState.FINALIZED ? record.generationStamp : undefined);
  }

  /** Reopens a partly written replica for a rebuilt pipeline, without the bytes the old pipeline did not acknowledge. */
  async recoverWrite(
    block: HdfsDataNodeBlockId,
    generationStamp: bigint,
    minimumLength: bigint,
    maximumLength: bigint,
    checksum: DataChecksum,
  ): Promise<HdfsDataNodeBlockWriteSession> {
    const record = await this.getReplicaForPipelineRecovery(block, generationStamp, checksum);
    const length = record.acknowledgedLength;
    if (record.state !== HdfsDataNodeReplicaState.RBW || length === undefined) {
      throw new IOException(`HDFS block ${block.blockId} is not being written on this DataNode`);
    }
    if (length < minimumLength || record.numBytes > maximumLength) {
      throw new IOException(`HDFS block ${block.blockId} has ${length} acknowledged of ${record.numBytes} bytes; `
        + `pipeline recovery needs ${minimumLength} to ${maximumLength}`);
    }
    return this.reopenReplica(record, generationStamp, length, checksum);
  }

  /** Finalizes a completely written replica whose pipeline failed while it was being closed. */
  async recoverClose(block: HdfsDataNodeBlockId, generationStamp: bigint, expectedLength: bigint): Promise<HdfsStoredBlock> {
    const record = await this.getReplicaForPipelineRecovery(block, generationStamp);
    this.requirePipelineLength(record, expectedLength);
    this.#openingWrites.add(record.key);
    try {
      const recovered: BlockRecord = { ...record, generationStamp, state: HdfsDataNodeReplicaState.FINALIZED };
      await this.persistManifest(recovered);
      await syncDirectory(this.#directory);
      replaceReplicaRecord(record, recovered);
      return this.toStoredBlock(record);
    } finally {
      this.#openingWrites.delete(record.key);
    }
  }

  private async getReplicaForPipelineRecovery(
    block: HdfsDataNodeBlockId, generationStamp: bigint, checksum?: DataChecksum,
  ): Promise<BlockRecord> {
    await this.initialize();
    validateBlockId(block);
    const key = createBlockKey(block.blockPoolId, block.blockId);
    const record = this.#blocks.get(key);
    if (record === undefined || (record.state !== HdfsDataNodeReplicaState.FINALIZED
      && (record.state !== HdfsDataNodeReplicaState.RBW || record.acknowledgedLength === undefined))
      || record.generationStamp < block.generationStamp || record.generationStamp > generationStamp
      || (checksum !== undefined && (record.checksum.getChecksumType() !== checksum.getChecksumType()
        || record.checksum.getBytesPerChecksum() !== checksum.getBytesPerChecksum()))
      || this.#activeWrites.has(key) || this.#openingWrites.has(key) || this.#replicaRecoveryOperations.has(key)) {
      throw new IOException(`HDFS block ${block.blockId} is not available for pipeline recovery`);
    }
    return record;
  }

  private requirePipelineLength(record: BlockRecord, expectedLength: bigint): void {
    if (record.numBytes !== expectedLength || (record.state === HdfsDataNodeReplicaState.RBW
      && record.acknowledgedLength !== expectedLength)) {
      throw new IOException(`HDFS block ${record.blockId} has ${record.numBytes} bytes; pipeline recovery needs ${expectedLength}`);
    }
  }

  private async reopenReplica(
    record: BlockRecord, generationStamp: bigint, length: bigint, checksum: DataChecksum, finalizedGenerationStamp?: bigint,
  ): Promise<HdfsDataNodeBlockWriteSession> {
    this.#openingWrites.add(record.key);
    const previous = { ...record };
    const metadataPath = getBlockMetadataPath(record.dataPath);
    let file: FileHandle | undefined;
    let metadata: FileHandle | undefined;
    let truncating = false;
    try {
      file = await open(record.dataPath, 'r+');
      metadata = await open(metadataPath, 'r+');
      await readBlockMetadataHeader(metadata, checksum);
      if (length < previous.numBytes) {
        // Rejects a corrupt last chunk before its checksum is computed again for the shorter length.
        await getVisibleBlockChecksum(file, metadata, checksum, length, previous.numBytes);
      }
      record.generationStamp = generationStamp;
      record.checksum = checksum;
      record.state = HdfsDataNodeReplicaState.RBW;
      record.numBytes = length;
      record.acknowledgedLength = length;
      await this.persistManifest(record);
      if (length < previous.numBytes) {
        truncating = true;
        await trimBlockMetadata(file, metadataPath, checksum, length);
        await file.truncate(Number(length));
        await file.sync();
      }
      const session = new HdfsDataNodeBlockWriteSession(
        this, { blockPoolId: record.blockPoolId, blockId: record.blockId, generationStamp }, checksum, record.key,
        file, metadata, this.#maximumBlockLength, length, true, finalizedGenerationStamp,
      );
      this.#activeWrites.set(record.key, session);
      return session;
    } catch (error) {
      if (truncating) delete record.acknowledgedLength;
      else replaceReplicaRecord(record, previous);
      await metadata?.close().catch(() => undefined);
      await file?.close().catch(() => undefined);
      throw error;
    } finally {
      this.#openingWrites.delete(record.key);
    }
  }

  async openBlock(
    blockPoolId: string,
    blockId: bigint,
    generationStamp: bigint,
    visibleLength?: bigint,
  ): Promise<HdfsOpenBlock> {
    await this.initialize();
    const key = createBlockKey(blockPoolId, blockId);
    const record = this.#blocks.get(key);
    if (record === undefined) throw new IOException(`HDFS block ${blockId} is not stored on this DataNode`);
    // An append or a pipeline recovery raises the stamp while readers still hold the older one.
    if (record.generationStamp < generationStamp
      || (visibleLength === undefined && record.generationStamp !== generationStamp)) {
      throw new IOException(`HDFS block ${blockId} has generation stamp ${record.generationStamp}, requested ${generationStamp}`);
    }
    if (record.state !== HdfsDataNodeReplicaState.FINALIZED && !(visibleLength !== undefined
      && record.state === HdfsDataNodeReplicaState.RBW && record.acknowledgedLength !== undefined)) {
      throw new IOException(`HDFS block ${blockId} is not finalized on this DataNode`);
    }
    if (visibleLength !== undefined && (visibleLength < 0n || visibleLength > record.numBytes)) {
      throw new IOException(`HDFS block ${blockId} has ${record.numBytes} bytes, requested ${visibleLength}`);
    }
    const opened = { ...record };
    const file = await open(record.dataPath, 'r');
    try {
      const metadata = await open(getBlockMetadataPath(record.dataPath), 'r');
      try {
        await readBlockMetadataHeader(metadata, record.checksum);
        const numBytes = visibleLength ?? opened.numBytes;
        const session = this.#activeWrites.get(key);
        let visibleLastChecksum = session !== undefined ? await session.getVisibleChecksum(numBytes, file, metadata)
          : numBytes < opened.numBytes
            ? await getVisibleBlockChecksum(file, metadata, opened.checksum, numBytes, opened.numBytes)
            : await readLastChecksum(metadata, opened.checksum, numBytes);
        const newSession = this.#activeWrites.get(key);
        if (newSession !== undefined && newSession !== session) {
          visibleLastChecksum = await newSession.getVisibleChecksum(numBytes, file, metadata);
        }
        return {
          ...this.toStoredBlock(opened), numBytes, file, metadata,
          ...(visibleLastChecksum === undefined ? {} : { visibleLastChecksum }),
        };
      } catch (error) {
        await metadata.close();
        throw error;
      }
    } catch (error) {
      await file.close();
      throw error;
    }
  }

  async getReplicaVisibleLength(blockPoolId: string, blockId: bigint, generationStamp: bigint): Promise<bigint | undefined> {
    await this.initialize();
    const key = createBlockKey(blockPoolId, blockId);
    const record = this.#blocks.get(key);
    if (record === undefined) return undefined;
    if (record.generationStamp < generationStamp) {
      throw new IOException(`HDFS block ${blockId} has an older generation stamp than requested`);
    }
    const state = record.state === HdfsDataNodeReplicaState.RUR ? record.originalState : record.state;
    if (state === HdfsDataNodeReplicaState.FINALIZED) return record.numBytes;
    return state === HdfsDataNodeReplicaState.RBW ? record.acknowledgedLength ?? -1n : -1n;
  }

  async getBlock(blockPoolId: string, blockId: bigint): Promise<HdfsStoredBlock | undefined> {
    await this.initialize();
    const record = this.#blocks.get(createBlockKey(blockPoolId, blockId));
    if (record === undefined) return undefined;
    return this.toStoredBlock(record);
  }

  async listBlocks(blockPoolId: string): Promise<readonly HdfsStoredBlock[]> {
    await this.initialize();
    return [...this.#blocks.values()]
      .filter((record) => record.blockPoolId === blockPoolId)
      .map((record) => this.toStoredBlock(record));
  }

  async getStorageUsage(blockPoolId: string): Promise<{
    readonly capacity: bigint;
    readonly dfsUsed: bigint;
    readonly remaining: bigint;
  }> {
    await this.initialize();
    const filesystem = await statfs(this.#directory, { bigint: true });
    let dfsUsed = 0n;
    for (const record of this.#blocks.values()) if (record.blockPoolId === blockPoolId) dfsUsed += record.numBytes;
    return {
      capacity: filesystem.blocks * filesystem.bsize,
      dfsUsed,
      remaining: filesystem.bavail * filesystem.bsize,
    };
  }

  async deleteBlock(
    blockPoolId: string, blockId: bigint, generationStamp?: bigint, expectedState?: HdfsDataNodeReplicaState,
  ): Promise<boolean> {
    await this.initialize();
    const key = createBlockKey(blockPoolId, blockId);
    const record = this.#blocks.get(key);
    if (record === undefined || (generationStamp !== undefined && record.generationStamp !== generationStamp)
      || (expectedState !== undefined && record.state !== expectedState)) return false;
    if (this.#activeWrites.has(key) || this.#openingWrites.has(key) || this.#replicaRecoveryOperations.has(key)) {
      throw new IOException(`Cannot delete HDFS block ${blockId} while it is being modified`);
    }
    this.#openingWrites.add(key);
    try {
      const manifestPath = record.dataPath.slice(0, -'.data'.length) + '.json';
      await rm(manifestPath, { force: true });
      await rm(record.dataPath, { force: true });
      await rm(getBlockMetadataPath(record.dataPath), { force: true });
      await syncDirectory(this.#directory);
      this.#blocks.delete(key);
      return true;
    } finally {
      this.#openingWrites.delete(key);
    }
  }

  async finalizeWrite(
    block: HdfsDataNodeBlockId,
    checksum: DataChecksum,
    key: string,
    file: FileHandle,
    numBytes: bigint,
  ): Promise<HdfsStoredBlock> {
    const record = this.#blocks.get(key);
    if (record === undefined) throw new IOException(`HDFS block ${block.blockId} is not stored on this DataNode`);
    const previousLength = record.numBytes;
    const previousState = record.state;
    try {
      await file.sync();
      await file.close();
      record.numBytes = numBytes;
      record.state = HdfsDataNodeReplicaState.FINALIZED;
      delete record.recoveryId;
      delete record.originalState;
      await this.persistManifest(record);
      await syncDirectory(this.#directory);
      delete record.acknowledgedLength;
      this.#activeWrites.delete(key);
      return this.toStoredBlock(record);
    } catch (error) {
      await file.close().catch(() => undefined);
      record.numBytes = previousLength;
      record.state = previousState;
      this.#activeWrites.delete(key);
      throw new IOException(`Could not finalize HDFS block ${block.blockId}`, { cause: error });
    }
  }

  async updateReplicaProgress(key: string, numBytes: bigint): Promise<void> {
    const record = this.#blocks.get(key);
    if (record === undefined || record.state !== HdfsDataNodeReplicaState.RBW) {
      throw new IOException('HDFS replica is unavailable for write progress');
    }
    const previousLength = record.numBytes;
    record.numBytes = numBytes;
    try {
      await this.persistManifest(record);
    } catch (error) {
      record.numBytes = previousLength;
      throw error;
    }
  }

  acknowledgeWrite(key: string, length: bigint): void {
    const record = this.#blocks.get(key);
    if (record?.acknowledgedLength === undefined) return;
    if (length > record.acknowledgedLength) record.acknowledgedLength = length;
  }

  /** Puts back the finalized replica of an append that ended before any data arrived. */
  async cancelAppend(key: string, handle: FileHandle, generationStamp: bigint): Promise<void> {
    await handle.close().catch(() => undefined);
    const record = this.#blocks.get(key);
    try {
      if (record === undefined || record.state !== HdfsDataNodeReplicaState.RBW) return;
      const restored: BlockRecord = { ...record, generationStamp, state: HdfsDataNodeReplicaState.FINALIZED };
      await this.persistManifest(restored);
      replaceReplicaRecord(record, restored);
    } finally {
      this.#activeWrites.delete(key);
    }
  }

  async suspendWrite(key: string, handle: FileHandle): Promise<void> {
    const session = this.#activeWrites.get(key);
    if (session !== undefined) this.#activeWrites.delete(key);
    const record = this.#blocks.get(key);
    try {
      await handle.sync();
    } finally {
      await handle.close().catch(() => undefined);
    }
    if (record !== undefined) await this.persistManifest(record);
  }

  async abortWrite(key: string, handle: FileHandle): Promise<void> {
    await handle.close().catch(() => undefined);
    this.#activeWrites.delete(key);
    const record = this.#blocks.get(key);
    if (record !== undefined) {
      await rm(record.dataPath.slice(0, -'.data'.length) + '.json', { force: true });
      await rm(record.dataPath, { force: true });
      await rm(getBlockMetadataPath(record.dataPath), { force: true });
      await syncDirectory(this.#directory);
      this.#blocks.delete(key);
    }
  }

  async initReplicaRecovery(
    blockPoolId: string,
    blockId: bigint,
    generationStamp: bigint,
    recoveryId: bigint,
  ): Promise<HdfsStoredBlock | undefined> {
    await this.initialize();
    return this.runReplicaRecovery(createBlockKey(blockPoolId, blockId), () => (
      this.initReplicaRecoveryInternal(blockPoolId, blockId, generationStamp, recoveryId)
    ));
  }

  private async initReplicaRecoveryInternal(
    blockPoolId: string, blockId: bigint, generationStamp: bigint, recoveryId: bigint,
  ): Promise<HdfsStoredBlock | undefined> {
    const record = this.#blocks.get(createBlockKey(blockPoolId, blockId));
    if (record === undefined) return undefined;
    if (this.#openingWrites.has(record.key)) throw new IOException(`HDFS block ${blockId} is being modified`);
    if (record.pendingRecoveryLength !== undefined) await this.finishPendingReplicaRecovery(record);
    if (record.generationStamp < generationStamp) {
      throw new IOException(`HDFS block ${blockId} has a replica from an older generation`);
    }
    if (record.generationStamp === recoveryId && record.state === HdfsDataNodeReplicaState.FINALIZED) {
      return this.toStoredBlock(record);
    }
    if (record.state === HdfsDataNodeReplicaState.RUR && record.recoveryId === recoveryId) {
      return this.toStoredBlock(record);
    }
    if (record.generationStamp >= recoveryId
      || (record.state === HdfsDataNodeReplicaState.RUR && (record.recoveryId ?? 0n) > recoveryId)) {
      throw new IOException(`HDFS block ${blockId} already has recovery generation ${record.generationStamp}`);
    }
    const session = this.#activeWrites.get(record.key);
    if (session !== undefined) await session.suspend();
    const previousState = record.state;
    const previousRecoveryId = record.recoveryId;
    const previousOriginalState = record.originalState;
    record.originalState = record.state === HdfsDataNodeReplicaState.RUR
      ? record.originalState ?? HdfsDataNodeReplicaState.RBW
      : record.state;
    record.state = HdfsDataNodeReplicaState.RUR;
    record.recoveryId = recoveryId;
    try {
      await this.persistManifest(record);
    } catch (error) {
      record.state = previousState;
      if (previousRecoveryId === undefined) delete record.recoveryId;
      else record.recoveryId = previousRecoveryId;
      if (previousOriginalState === undefined) delete record.originalState;
      else record.originalState = previousOriginalState;
      throw error;
    }
    return this.toStoredBlock(record);
  }

  async updateReplicaUnderRecovery(
    blockPoolId: string,
    blockId: bigint,
    generationStamp: bigint,
    recoveryId: bigint,
    oldLength: bigint,
    newLength: bigint,
    newBlockId = blockId,
  ): Promise<HdfsStoredBlock> {
    await this.initialize();
    return this.runReplicaRecovery(createBlockKey(blockPoolId, blockId), () => (
      this.updateReplicaUnderRecoveryInternal(blockPoolId, blockId, generationStamp, recoveryId, oldLength, newLength, newBlockId)
    ));
  }

  private async updateReplicaUnderRecoveryInternal(
    blockPoolId: string, blockId: bigint, generationStamp: bigint, recoveryId: bigint,
    oldLength: bigint, newLength: bigint, newBlockId: bigint,
  ): Promise<HdfsStoredBlock> {
    const record = this.#blocks.get(createBlockKey(blockPoolId, blockId));
    if (record === undefined) throw new IOException(`HDFS block ${blockId} is not stored on this DataNode`);
    if (this.#openingWrites.has(record.key)) throw new IOException(`HDFS block ${blockId} is being modified`);
    if (newBlockId !== blockId) {
      return this.copyReplicaUnderRecovery(record, generationStamp, recoveryId, oldLength, newLength, newBlockId);
    }
    if (record.generationStamp === recoveryId && record.state === HdfsDataNodeReplicaState.FINALIZED) {
      if (generationStamp !== recoveryId || record.numBytes !== oldLength || record.numBytes !== newLength) {
        throw new IOException(`HDFS block ${blockId} was already recovered with a different length`);
      }
      return this.toStoredBlock(record);
    }
    if (record.generationStamp !== generationStamp
      || record.state !== HdfsDataNodeReplicaState.RUR
      || record.recoveryId !== recoveryId) {
      throw new IOException(`HDFS block ${blockId} is not under recovery with generation ${recoveryId}`);
    }
    if (record.numBytes !== oldLength) {
      throw new IOException(`HDFS block ${blockId} has ${record.numBytes} bytes; recovery request has ${oldLength}`);
    }
    if (newLength < 0n || newLength > record.numBytes || newLength > this.#maximumBlockLength) {
      throw new IOException(`Invalid recovered length for HDFS block ${blockId}: ${newLength}`);
    }
    if (record.pendingRecoveryLength !== undefined && record.pendingRecoveryLength !== newLength) {
      throw new IOException(`HDFS block ${blockId} already has a different pending recovery length`);
    }
    if (record.pendingRecoveryLength !== undefined) {
      await this.finishPendingReplicaRecovery(record);
      return this.toStoredBlock(record);
    }
    await this.verifyRecord(record, record.numBytes);
    const tailChecksum = await this.getRecoveryTailChecksum(record, newLength);
    record.pendingRecoveryLength = newLength;
    if (tailChecksum !== undefined) record.pendingRecoveryChecksum = tailChecksum;
    try {
      await this.persistManifest(record);
    } catch (error) {
      delete record.pendingRecoveryLength;
      delete record.pendingRecoveryChecksum;
      throw error;
    }
    const temporaryDataPath = join(this.#directory, `.recovery-${randomUUID()}`);
    try {
      await copyFile(record.dataPath, temporaryDataPath);
      const temporaryData = await open(temporaryDataPath, 'r+');
      try {
        await temporaryData.truncate(Number(newLength));
        await this.verifyRecoveredPrefix(record, temporaryData, newLength, record.pendingRecoveryChecksum);
        await temporaryData.sync();
      } finally {
        await temporaryData.close();
      }
      await rename(temporaryDataPath, record.dataPath);
      const recoveredData = await open(record.dataPath, 'r');
      try {
        await trimBlockMetadata(recoveredData, getBlockMetadataPath(record.dataPath), record.checksum, newLength);
      } finally {
        await recoveredData.close();
      }
    } catch (error) {
      await rm(temporaryDataPath, { force: true });
      throw new IOException(`Could not stage recovered HDFS block ${blockId}`, { cause: error });
    }
    const recoveredRecord: BlockRecord = {
      ...record,
      generationStamp: recoveryId,
      numBytes: newLength,
      state: HdfsDataNodeReplicaState.FINALIZED,
    };
    delete recoveredRecord.recoveryId;
    delete recoveredRecord.originalState;
    delete recoveredRecord.pendingRecoveryLength;
    delete recoveredRecord.pendingRecoveryChecksum;
    await this.persistManifest(recoveredRecord);
    replaceReplicaRecord(record, recoveredRecord);
    return this.toStoredBlock(record);
  }

  private async copyReplicaUnderRecovery(
    source: BlockRecord,
    generationStamp: bigint,
    recoveryId: bigint,
    oldLength: bigint,
    newLength: bigint,
    newBlockId: bigint,
  ): Promise<HdfsStoredBlock> {
    if (newBlockId < 0n || newBlockId > 0xffff_ffff_ffff_ffffn
      || newLength < 0n || newLength > oldLength || newLength > this.#maximumBlockLength) {
      throw new IOException(`Invalid copy-on-truncate recovery request for block ${source.blockId}`);
    }
    const targetKey = createBlockKey(source.blockPoolId, newBlockId);
    if (this.#openingWrites.has(targetKey) || this.#activeWrites.has(targetKey)
      || this.#replicaRecoveryOperations.has(targetKey)) {
      throw new IOException(`HDFS truncate target block ${newBlockId} is being modified`);
    }
    this.#openingWrites.add(targetKey);
    try {
      return await this.copyReplicaUnderRecoveryInternal(source, generationStamp, recoveryId, oldLength, newLength, newBlockId);
    } finally {
      this.#openingWrites.delete(targetKey);
    }
  }

  private async copyReplicaUnderRecoveryInternal(
    source: BlockRecord, generationStamp: bigint, recoveryId: bigint, oldLength: bigint, newLength: bigint, newBlockId: bigint,
  ): Promise<HdfsStoredBlock> {
    const targetKey = createBlockKey(source.blockPoolId, newBlockId);
    const existingTarget = this.#blocks.get(targetKey);
    if (existingTarget !== undefined) {
      if (existingTarget.generationStamp !== recoveryId
        || existingTarget.numBytes !== newLength
        || existingTarget.state !== HdfsDataNodeReplicaState.FINALIZED) {
        throw new IOException(`HDFS truncate target block ${newBlockId} already exists with different metadata`);
      }
      if (source.generationStamp === generationStamp
        && source.state === HdfsDataNodeReplicaState.RUR
        && source.recoveryId === recoveryId) {
        const restoredSource: BlockRecord = {
          ...source,
          state: source.originalState ?? HdfsDataNodeReplicaState.FINALIZED,
        };
        delete restoredSource.recoveryId;
        delete restoredSource.originalState;
        delete restoredSource.pendingRecoveryLength;
        delete restoredSource.pendingRecoveryChecksum;
        await this.persistManifest(restoredSource);
        replaceReplicaRecord(source, restoredSource);
      }
      return this.toStoredBlock(existingTarget);
    }
    if (source.generationStamp !== generationStamp
      || source.state !== HdfsDataNodeReplicaState.RUR
      || source.recoveryId !== recoveryId
      || source.numBytes !== oldLength) {
      throw new IOException(`HDFS source block ${source.blockId} is not under recovery with generation ${recoveryId}`);
    }
    await this.verifyRecord(source, source.numBytes);
    const tailChecksum = await this.getRecoveryTailChecksum(source, newLength);
    const targetDataPath = join(this.#directory, `${createBlockFileName(source.blockPoolId, newBlockId)}.data`);
    const temporaryDataPath = join(this.#directory, `.recovery-${randomUUID()}`);
    try {
      await rm(targetDataPath, { force: true });
      await rm(targetDataPath.slice(0, -'.data'.length) + '.json', { force: true });
      await rm(getBlockMetadataPath(targetDataPath), { force: true });
      await copyFile(source.dataPath, temporaryDataPath);
      const temporaryData = await open(temporaryDataPath, 'r+');
      try {
        await temporaryData.truncate(Number(newLength));
        await this.verifyRecoveredPrefix(source, temporaryData, newLength, tailChecksum);
        await temporaryData.sync();
      } finally {
        await temporaryData.close();
      }
      await rename(temporaryDataPath, targetDataPath);
      const targetData = await open(targetDataPath, 'r');
      try {
        await createBlockMetadata(getBlockMetadataPath(targetDataPath), targetData, source.checksum, newLength);
      } finally {
        await targetData.close();
      }
    } catch (error) {
      await rm(temporaryDataPath, { force: true });
      await rm(targetDataPath, { force: true });
      await rm(getBlockMetadataPath(targetDataPath), { force: true });
      throw new IOException(`Could not stage copy-on-truncate block ${newBlockId}`, { cause: error });
    }
    const target: BlockRecord = {
      ...source,
      key: targetKey,
      dataPath: targetDataPath,
      blockId: newBlockId,
      generationStamp: recoveryId,
      numBytes: newLength,
      state: HdfsDataNodeReplicaState.FINALIZED,
    };
    delete target.recoveryId;
    delete target.originalState;
    delete target.pendingRecoveryLength;
    delete target.pendingRecoveryChecksum;
    try {
      await this.persistManifest(target);
      this.#blocks.set(targetKey, target);
    } catch (error) {
      await rm(targetDataPath, { force: true });
      await rm(getBlockMetadataPath(targetDataPath), { force: true });
      await rm(targetDataPath.slice(0, -'.data'.length) + '.json', { force: true });
      throw error;
    }
    const restoredSource: BlockRecord = {
      ...source,
      state: source.originalState ?? HdfsDataNodeReplicaState.FINALIZED,
    };
    delete restoredSource.recoveryId;
    delete restoredSource.originalState;
    delete restoredSource.pendingRecoveryLength;
    delete restoredSource.pendingRecoveryChecksum;
    await this.persistManifest(restoredSource);
    replaceReplicaRecord(source, restoredSource);
    return this.toStoredBlock(target);
  }

  private async finishPendingReplicaRecovery(record: BlockRecord): Promise<void> {
    const newLength = record.pendingRecoveryLength;
    const recoveryId = record.recoveryId;
    if (newLength === undefined || recoveryId === undefined || record.state !== HdfsDataNodeReplicaState.RUR) {
      throw new IOException(`Stored HDFS block ${record.blockId} has inconsistent pending recovery metadata`);
    }
    if (newLength > this.#maximumBlockLength) {
      throw new IOException(`Stored HDFS block ${record.blockId} exceeds the configured maximum block length`);
    }
    const dataStats = await stat(record.dataPath, { bigint: true });
    if (dataStats.size < newLength) {
      throw new IOException(
        `Stored HDFS block ${record.blockId} has ${dataStats.size} bytes; pending recovery needs ${newLength}`,
      );
    }
    if (record.pendingRecoveryChecksum === undefined && dataStats.size >= record.numBytes) {
      const checksum = await this.getRecoveryTailChecksum(record, newLength);
      if (checksum !== undefined) {
        record.pendingRecoveryChecksum = checksum;
        try {
          await this.persistManifest(record);
        } catch (error) {
          delete record.pendingRecoveryChecksum;
          throw error;
        }
      }
    }
    const verificationData = await open(record.dataPath, 'r');
    try {
      await this.verifyRecoveredPrefix(record, verificationData, newLength, record.pendingRecoveryChecksum);
    } finally {
      await verificationData.close();
    }
    if (dataStats.size > newLength) {
      const dataFile = await open(record.dataPath, 'r+');
      try {
        await dataFile.truncate(Number(newLength));
        await dataFile.sync();
      } finally {
        await dataFile.close();
      }
    }
    const recoveredData = await open(record.dataPath, 'r');
    try {
      await trimBlockMetadata(recoveredData, getBlockMetadataPath(record.dataPath), record.checksum, newLength);
    } finally {
      await recoveredData.close();
    }
    const recoveredRecord: BlockRecord = {
      ...record,
      generationStamp: recoveryId,
      numBytes: newLength,
      state: HdfsDataNodeReplicaState.FINALIZED,
    };
    delete recoveredRecord.recoveryId;
    delete recoveredRecord.originalState;
    delete recoveredRecord.pendingRecoveryLength;
    delete recoveredRecord.pendingRecoveryChecksum;
    await this.persistManifest(recoveredRecord);
    replaceReplicaRecord(record, recoveredRecord);
  }

  private async getRecoveryTailChecksum(record: BlockRecord, length: bigint): Promise<number | undefined> {
    const data = await open(record.dataPath, 'r');
    try {
      const metadata = await open(getBlockMetadataPath(record.dataPath), 'r');
      try {
        const checksum = await getVisibleBlockChecksum(data, metadata, record.checksum, length, record.numBytes);
        return checksum?.readUInt32BE(0);
      } finally {
        await metadata.close();
      }
    } finally {
      await data.close();
    }
  }

  private async verifyRecoveredPrefix(
    record: BlockRecord, data: FileHandle, length: bigint, tailChecksum: number | undefined,
  ): Promise<void> {
    const metadata = await open(getBlockMetadataPath(record.dataPath), 'r');
    try {
      await readBlockMetadataHeader(metadata, record.checksum);
      const chunkSize = BigInt(record.checksum.getBytesPerChecksum());
      const alignedLength = length - length % chunkSize;
      await verifyBlockRange(data, metadata, record.checksum, 0n, alignedLength, alignedLength);
      if (alignedLength !== length && record.checksum.getChecksumType() !== ChecksumType.NULL) {
        if (tailChecksum === undefined) {
          await verifyBlockRange(data, metadata, record.checksum, alignedLength, length - alignedLength, length);
        } else {
          await verifyBlockTailChecksum(data, record.checksum, length, tailChecksum);
        }
      }
    } finally {
      await metadata.close();
    }
  }

  private toStoredBlock(record: BlockRecord): HdfsStoredBlock {
    return {
      blockPoolId: record.blockPoolId,
      blockId: record.blockId,
      generationStamp: record.generationStamp,
      numBytes: record.numBytes,
      checksum: record.checksum,
      state: record.state,
      ...(record.recoveryId === undefined ? {} : { recoveryId: record.recoveryId }),
      ...(record.originalState === undefined ? {} : { originalState: record.originalState }),
    };
  }

  private async verifyRecord(record: BlockRecord, length: bigint): Promise<void> {
    const data = await open(record.dataPath, 'r');
    try {
      const metadata = await open(getBlockMetadataPath(record.dataPath), 'r');
      try {
        await readBlockMetadataHeader(metadata, record.checksum);
        await verifyBlockRange(data, metadata, record.checksum, 0n, length, length);
      } finally {
        await metadata.close();
      }
    } finally {
      await data.close();
    }
  }

  private runReplicaRecovery<T>(key: string, operation: () => Promise<T>): Promise<T> {
    const previous = this.#replicaRecoveryOperations.get(key) ?? Promise.resolve();
    const result = previous.then(operation);
    const settled = result.then(() => undefined, () => undefined);
    this.#replicaRecoveryOperations.set(key, settled);
    void settled.then(() => {
      if (this.#replicaRecoveryOperations.get(key) === settled) this.#replicaRecoveryOperations.delete(key);
    });
    return result;
  }

  private async persistManifest(record: BlockRecord): Promise<void> {
    const manifestPath = record.dataPath.slice(0, -'.data'.length) + '.json';
    const temporaryManifestPath = join(this.#directory, `.manifest-${randomUUID()}`);
    const manifest: BlockManifest = {
      formatVersion: 1,
      blockPoolId: record.blockPoolId,
      blockId: record.blockId.toString(),
      generationStamp: record.generationStamp.toString(),
      numBytes: record.numBytes.toString(),
      checksumType: record.checksum.getChecksumType(),
      bytesPerChecksum: record.checksum.getBytesPerChecksum(),
      checksumMetadataVersion: 1,
      state: record.state,
      ...(record.recoveryId === undefined ? {} : { recoveryId: record.recoveryId.toString() }),
      ...(record.originalState === undefined ? {} : { originalState: record.originalState }),
      ...(record.pendingRecoveryLength === undefined
        ? {}
        : { pendingRecoveryLength: record.pendingRecoveryLength.toString() }),
      ...(record.pendingRecoveryChecksum === undefined ? {} : { pendingRecoveryChecksum: record.pendingRecoveryChecksum }),
    };
    const file = await open(temporaryManifestPath, 'wx');
    try {
      await file.writeFile(JSON.stringify(manifest));
      await file.sync();
    } finally {
      await file.close();
    }
    try {
      await rename(temporaryManifestPath, manifestPath);
    } catch (error) {
      await rm(temporaryManifestPath, { force: true });
      throw error;
    }
  }
}

/** Sequential writer for one replica. */
export class HdfsDataNodeBlockWriteSession {
  readonly #store: HdfsDataNodeBlockStore;
  readonly #block: HdfsDataNodeBlockId;
  readonly #checksum: DataChecksum;
  readonly #key: string;
  readonly #file: FileHandle;
  readonly #metadata: FileHandle;
  readonly #maximumBlockLength: bigint;
  #numBytes: bigint;
  readonly #initialLength: bigint;
  readonly #preserveExisting: boolean;
  readonly #finalizedGenerationStamp: bigint | undefined;
  #closed = false;
  #finalized = false;
  #operations: Promise<void> = Promise.resolve();

  constructor(
    store: HdfsDataNodeBlockStore,
    block: HdfsDataNodeBlockId,
    checksum: DataChecksum,
    key: string,
    file: FileHandle,
    metadata: FileHandle,
    maximumBlockLength: bigint,
    initialLength = 0n,
    preserveExisting = false,
    finalizedGenerationStamp?: bigint,
  ) {
    this.#store = store;
    this.#block = block;
    this.#checksum = checksum;
    this.#key = key;
    this.#file = file;
    this.#metadata = metadata;
    this.#maximumBlockLength = maximumBlockLength;
    this.#numBytes = initialLength;
    this.#initialLength = initialLength;
    this.#preserveExisting = preserveExisting;
    this.#finalizedGenerationStamp = finalizedGenerationStamp;
  }

  get numBytes(): bigint {
    return this.#numBytes;
  }

  /** Stores a packet. Pass acknowledged as false while DataNodes further down the pipeline still have to confirm it. */
  write(data: Uint8Array, offset: bigint, sync: boolean, acknowledged = true): Promise<void> {
    return this.runSerially(async () => {
      await this.writeInternal(data, offset, sync);
      if (acknowledged) this.acknowledge(offset + BigInt(data.byteLength));
    });
  }

  acknowledge(length: bigint): void {
    this.#store.acknowledgeWrite(this.#key, length);
  }

  getVisibleChecksum(length: bigint, data: FileHandle, metadata: FileHandle): Promise<Buffer | undefined> {
    return this.runSerially(() => getVisibleBlockChecksum(data, metadata, this.#checksum, length, this.#numBytes));
  }

  private async writeInternal(data: Uint8Array, offset: bigint, sync: boolean): Promise<void> {
    if (this.#closed) throw new IOException(`HDFS block writer for ${this.#block.blockId} is closed`);
    if (offset < 0n || offset > this.#numBytes) {
      throw new IOException(`HDFS block ${this.#block.blockId} packet starts at ${offset}; received length is ${this.#numBytes}`);
    }
    const packetEnd = offset + BigInt(data.byteLength);
    const nextLength = packetEnd > this.#numBytes ? packetEnd : this.#numBytes;
    if (nextLength > this.#maximumBlockLength) {
      throw new IOException(`HDFS block ${this.#block.blockId} exceeds the configured maximum block length`);
    }
    const bytes = Buffer.from(data);
    const overlap = Number(this.#numBytes - offset < BigInt(bytes.byteLength)
      ? this.#numBytes - offset : BigInt(bytes.byteLength));
    if (overlap > 0) {
      const existing = Buffer.allocUnsafe(overlap);
      let read = 0;
      while (read < overlap) {
        const result = await this.#file.read(existing, read, overlap - read, Number(offset) + read);
        if (result.bytesRead === 0) throw new IOException(`Could not read HDFS block ${this.#block.blockId}`);
        read += result.bytesRead;
      }
      if (!existing.equals(bytes.subarray(0, overlap))) {
        throw new IOException(`HDFS block ${this.#block.blockId} contains different data at offset ${offset}`);
      }
    }
    const previousLength = this.#numBytes;
    const chunkSize = BigInt(this.#checksum.getBytesPerChecksum());
    const remainder = previousLength % chunkSize;
    const previousLastChecksum = nextLength > previousLength && remainder > 0n && this.#checksum.getChecksumSize() > 0
      ? await readBlockChecksums(this.#metadata, this.#checksum, previousLength - remainder, Number(remainder))
      : undefined;
    try {
      let written = overlap;
      while (written < bytes.byteLength) {
        const result = await this.#file.write(bytes, written, bytes.byteLength - written, Number(offset) + written);
        if (result.bytesWritten === 0) throw new IOException(`Could not write HDFS block ${this.#block.blockId}`);
        written += result.bytesWritten;
      }
      await this.#file.sync();
      if (nextLength > previousLength) {
        await appendBlockChecksums(this.#file, this.#metadata, this.#checksum, previousLength, bytes.subarray(overlap));
        await this.#metadata.sync();
      }
      await this.#store.updateReplicaProgress(this.#key, nextLength);
      this.#numBytes = nextLength;
    } catch (error) {
      try {
        await this.#file.truncate(Number(previousLength));
        await this.#file.sync();
        await restoreBlockMetadata(this.#metadata, this.#checksum, previousLength, previousLastChecksum);
      } catch (rollbackError) {
        throw new IOException(`Could not roll back HDFS block ${this.#block.blockId}`, {
          cause: new AggregateError([error, rollbackError]),
        });
      }
      throw error;
    }
  }

  finish(): Promise<HdfsStoredBlock> {
    return this.runSerially(() => this.finishInternal());
  }

  private async finishInternal(): Promise<HdfsStoredBlock> {
    if (this.#closed) throw new IOException(`HDFS block writer for ${this.#block.blockId} is closed`);
    try {
      await this.#metadata.sync();
      await this.#metadata.close();
      const result = await this.#store.finalizeWrite(
        this.#block,
        this.#checksum,
        this.#key,
        this.#file,
        this.#numBytes,
      );
      this.#finalized = true;
      return result;
    } catch (error) {
      await this.#metadata.close().catch(() => undefined);
      await this.#store.suspendWrite(this.#key, this.#file).catch(() => undefined);
      throw error;
    } finally {
      this.#closed = true;
    }
  }

  abort(): Promise<void> {
    return this.runSerially(() => this.abortInternal());
  }

  private async abortInternal(): Promise<void> {
    if (this.#closed) return;
    if (this.#finalizedGenerationStamp !== undefined && this.#numBytes === this.#initialLength) {
      this.#closed = true;
      await this.#metadata.close().catch(() => undefined);
      await this.#store.cancelAppend(this.#key, this.#file, this.#finalizedGenerationStamp);
      return;
    }
    if (this.#preserveExisting) {
      await this.suspendInternal();
      return;
    }
    this.#closed = true;
    await this.#metadata.close().catch(() => undefined);
    await this.#store.abortWrite(this.#key, this.#file);
  }

  suspend(): Promise<void> {
    return this.runSerially(() => this.suspendInternal());
  }

  private async suspendInternal(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    try {
      await this.#metadata.sync();
    } finally {
      await this.#metadata.close().catch(() => undefined);
      await this.#store.suspendWrite(this.#key, this.#file);
    }
  }

  isFinalized(): boolean {
    return this.#finalized;
  }

  private runSerially<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.#operations.then(operation);
    this.#operations = result.then(() => undefined, () => undefined);
    return result;
  }
}

function parseManifest(value: unknown): {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly checksumType: ChecksumType;
  readonly bytesPerChecksum: number;
  readonly hasChecksumMetadata: boolean;
  readonly state?: number;
  readonly recoveryId?: string;
  readonly originalState?: number;
  readonly pendingRecoveryLength?: string;
  readonly pendingRecoveryChecksum?: number;
} {
  if (typeof value !== 'object' || value === null) throw new IOException('Invalid HDFS block manifest');
  const manifest = value as Partial<BlockManifest>;
  if (manifest.formatVersion !== 1
    || typeof manifest.blockPoolId !== 'string'
    || manifest.blockPoolId.length === 0
    || typeof manifest.blockId !== 'string'
    || typeof manifest.generationStamp !== 'string'
    || typeof manifest.numBytes !== 'string'
    || typeof manifest.checksumType !== 'number'
    || typeof manifest.bytesPerChecksum !== 'number'
    || (manifest.checksumMetadataVersion !== undefined && manifest.checksumMetadataVersion !== 1)
    || (manifest.state !== undefined && !isReplicaState(manifest.state))
    || (manifest.originalState !== undefined && !isReplicaState(manifest.originalState))
    || (manifest.recoveryId !== undefined && typeof manifest.recoveryId !== 'string')
    || (manifest.pendingRecoveryLength !== undefined && typeof manifest.pendingRecoveryLength !== 'string')
    || (manifest.pendingRecoveryChecksum !== undefined && (!Number.isInteger(manifest.pendingRecoveryChecksum)
      || manifest.pendingRecoveryChecksum < 0 || manifest.pendingRecoveryChecksum > 0xffff_ffff))) {
    throw new IOException('HDFS block manifest is missing required fields');
  }
  const blockId = parseUnsignedInteger(manifest.blockId, 'block ID');
  const generationStamp = parseUnsignedInteger(manifest.generationStamp, 'generation stamp');
  const numBytes = parseUnsignedInteger(manifest.numBytes, 'block length');
  const state = manifest.state ?? HdfsDataNodeReplicaState.FINALIZED;
  const recoveryId = manifest.recoveryId === undefined
    ? undefined
    : parseUnsignedInteger(manifest.recoveryId, 'recovery ID');
  const pendingRecoveryLength = manifest.pendingRecoveryLength === undefined
    ? undefined
    : parseUnsignedInteger(manifest.pendingRecoveryLength, 'pending recovery length');
  if ((state === HdfsDataNodeReplicaState.RUR)
    !== (manifest.recoveryId !== undefined && manifest.originalState !== undefined)) {
    throw new IOException(`Stored HDFS block ${blockId} has inconsistent recovery metadata`);
  }
  if ((pendingRecoveryLength !== undefined && state !== HdfsDataNodeReplicaState.RUR)
    || (pendingRecoveryLength !== undefined && pendingRecoveryLength > numBytes)
    || (recoveryId !== undefined && recoveryId <= generationStamp)) {
    throw new IOException(`Stored HDFS block ${blockId} has inconsistent recovery metadata`);
  }
  if (manifest.checksumType !== ChecksumType.NULL
    && manifest.checksumType !== ChecksumType.CRC32
    && manifest.checksumType !== ChecksumType.CRC32C) {
    throw new IOException(`Stored HDFS block ${blockId} uses unsupported checksum type ${manifest.checksumType}`);
  }
  try {
    new DataChecksum(manifest.checksumType, manifest.bytesPerChecksum);
  } catch (error) {
    throw new IOException(`Stored HDFS block ${blockId} has invalid checksum parameters`, { cause: error });
  }
  if (manifest.pendingRecoveryChecksum !== undefined
    && (pendingRecoveryLength === undefined || manifest.checksumType === ChecksumType.NULL
      || pendingRecoveryLength % BigInt(manifest.bytesPerChecksum) === 0n)) {
    throw new IOException(`Stored HDFS block ${blockId} has inconsistent recovery checksum metadata`);
  }
  return {
    blockPoolId: manifest.blockPoolId,
    blockId,
    generationStamp,
    numBytes,
    checksumType: manifest.checksumType,
    bytesPerChecksum: manifest.bytesPerChecksum,
    hasChecksumMetadata: manifest.checksumMetadataVersion === 1,
    ...(manifest.state === undefined ? {} : { state }),
    ...(manifest.recoveryId === undefined ? {} : { recoveryId: manifest.recoveryId }),
    ...(manifest.originalState === undefined ? {} : { originalState: manifest.originalState }),
    ...(manifest.pendingRecoveryLength === undefined
      ? {}
      : { pendingRecoveryLength: manifest.pendingRecoveryLength }),
    ...(manifest.pendingRecoveryChecksum === undefined ? {} : { pendingRecoveryChecksum: manifest.pendingRecoveryChecksum }),
  };
}

function replaceReplicaRecord(record: BlockRecord, updated: BlockRecord): void {
  Object.assign(record, updated);
  if (updated.recoveryId === undefined) delete record.recoveryId;
  if (updated.originalState === undefined) delete record.originalState;
  if (updated.pendingRecoveryLength === undefined) delete record.pendingRecoveryLength;
  if (updated.pendingRecoveryChecksum === undefined) delete record.pendingRecoveryChecksum;
  if (updated.acknowledgedLength === undefined || updated.state === HdfsDataNodeReplicaState.FINALIZED) {
    delete record.acknowledgedLength;
  }
}

/** Reads the stored checksum of a partial last chunk, which a later append would replace. */
async function readLastChecksum(metadata: FileHandle, checksum: DataChecksum, length: bigint): Promise<Buffer | undefined> {
  const remainder = length % BigInt(checksum.getBytesPerChecksum());
  if (remainder === 0n || checksum.getChecksumType() === ChecksumType.NULL) return undefined;
  return readBlockChecksums(metadata, checksum, length - remainder, Number(remainder));
}

function isFileNotFound(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT';
}

async function syncDirectory(path: string): Promise<void> {
  let directory: FileHandle | undefined;
  try {
    directory = await open(path, 'r');
    await directory.sync();
  } catch (error) {
    if (process.platform !== 'win32') throw error;
  } finally {
    await directory?.close().catch(() => undefined);
  }
}

async function readBlockManifest(path: string): Promise<unknown> {
  try {
    return JSON.parse(await readFile(path, 'utf8')) as unknown;
  } catch (error) {
    throw new IOException(`Could not read HDFS block manifest ${path}`, { cause: error });
  }
}

function validateBlockId(block: HdfsDataNodeBlockId): void {
  if (block.blockPoolId.length === 0) throw new RangeError('HDFS block pool ID must not be empty');
  if (block.blockId < 0n || block.blockId > 0xffffffffffffffffn) {
    throw new RangeError(`Invalid HDFS block ID: ${block.blockId}`);
  }
  if (block.generationStamp < 0n || block.generationStamp > 0xffffffffffffffffn) {
    throw new RangeError(`Invalid HDFS block generation stamp: ${block.generationStamp}`);
  }
}

function createBlockKey(blockPoolId: string, blockId: bigint): string {
  return `${blockPoolId}\0${blockId}`;
}

function createBlockFileName(blockPoolId: string, blockId: bigint): string {
  return createHash('sha256').update(blockPoolId).update('\0').update(blockId.toString()).digest('hex');
}

function parseUnsignedInteger(value: string, name: string): bigint {
  if (!/^(0|[1-9][0-9]*)$/.test(value)) throw new IOException(`Invalid stored HDFS ${name}: ${value}`);
  const result = BigInt(value);
  if (result > 0xffffffffffffffffn) throw new IOException(`Stored HDFS ${name} exceeds uint64`);
  return result;
}

function isReplicaState(value: number): value is HdfsDataNodeReplicaState {
  return Number.isInteger(value)
    && value >= HdfsDataNodeReplicaState.FINALIZED
    && value <= HdfsDataNodeReplicaState.TEMPORARY;
}

function toNonNegativeBigInt(value: number | bigint, name: string): bigint {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new RangeError(`Invalid ${name}: ${value}`);
  }
  const result = typeof value === 'bigint' ? value : BigInt(value);
  if (result < 0n) throw new RangeError(`Invalid ${name}: ${result}`);
  return result;
}
