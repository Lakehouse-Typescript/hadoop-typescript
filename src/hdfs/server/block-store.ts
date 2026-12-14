import { createHash, randomUUID } from 'node:crypto';
import { copyFile, mkdir, open, readFile, readdir, rename, rm, stat, statfs, type FileHandle } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { ChecksumType, DataChecksum, IOException } from '../../common/io/index.js';
import { HdfsDataNodeReplicaState } from '../protocol/data-node-protocol.js';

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
}

interface BlockManifest {
  readonly formatVersion: 1;
  readonly blockPoolId: string;
  readonly blockId: string;
  readonly generationStamp: string;
  readonly numBytes: string;
  readonly checksumType: number;
  readonly bytesPerChecksum: number;
  readonly state?: number;
  readonly recoveryId?: string;
  readonly originalState?: number;
  readonly pendingRecoveryLength?: string;
}

/** Persistent local storage for DataNode replicas and their recovery state. */
export class HdfsDataNodeBlockStore {
  readonly #directory: string;
  readonly #maximumBlockLength: bigint;
  readonly #blocks = new Map<string, BlockRecord>();
  readonly #activeWrites = new Map<string, HdfsDataNodeBlockWriteSession>();
  #initialized = false;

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
    await mkdir(this.#directory, { recursive: true });
    const entries = await readdir(this.#directory, { withFileTypes: true });
    const manifestNames = new Set(entries.filter((entry) => entry.isFile() && entry.name.endsWith('.json'))
      .map((entry) => entry.name.slice(0, -'.json'.length)));
    for (const entry of entries) {
      if (!entry.isFile()) continue;
      if (entry.name.startsWith('.incoming-')
        || entry.name.startsWith('.manifest-')
        || entry.name.startsWith('.recovery-')) {
        await rm(join(this.#directory, entry.name), { force: true });
        continue;
      }
      if (entry.name.endsWith('.data') && !manifestNames.has(entry.name.slice(0, -'.data'.length))) {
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
      };
      if (record.pendingRecoveryLength !== undefined) {
        if (dataStats.size < record.pendingRecoveryLength) {
          throw new IOException(
            `Stored HDFS block ${manifest.blockId} has ${dataStats.size} bytes; pending recovery needs ${record.pendingRecoveryLength}`,
          );
        }
        await this.finishPendingReplicaRecovery(record);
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
        try {
          await dataFile.truncate(Number(manifest.numBytes));
          await dataFile.sync();
        } finally {
          await dataFile.close();
        }
      }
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
    if (this.#activeWrites.has(key)) throw new IOException(`HDFS block ${block.blockId} is already being written`);

    const name = createBlockFileName(block.blockPoolId, block.blockId);
    const dataPath = join(this.#directory, `${name}.data`);
    const record: BlockRecord = {
      key,
      dataPath,
      ...block,
      numBytes: 0n,
      checksum,
      state: HdfsDataNodeReplicaState.RBW,
    };
    let handle: FileHandle;
    try {
      handle = await open(dataPath, 'wx');
    } catch (error) {
      throw new IOException(`Could not open storage for HDFS block ${block.blockId}`, { cause: error });
    }
    const session = new HdfsDataNodeBlockWriteSession(this, block, checksum, key, handle, this.#maximumBlockLength);
    this.#blocks.set(key, record);
    this.#activeWrites.set(key, session);
    try {
      await this.persistManifest(record);
      return session;
    } catch (error) {
      this.#activeWrites.delete(key);
      this.#blocks.delete(key);
      await handle.close().catch(() => undefined);
      await rm(dataPath, { force: true });
      throw error;
    }
  }

  async openBlock(blockPoolId: string, blockId: bigint, generationStamp: bigint): Promise<HdfsOpenBlock> {
    await this.initialize();
    const key = createBlockKey(blockPoolId, blockId);
    const record = this.#blocks.get(key);
    if (record === undefined) throw new IOException(`HDFS block ${blockId} is not stored on this DataNode`);
    if (record.generationStamp !== generationStamp) {
      throw new IOException(`HDFS block ${blockId} has generation stamp ${record.generationStamp}, requested ${generationStamp}`);
    }
    if (record.state !== HdfsDataNodeReplicaState.FINALIZED) {
      throw new IOException(`HDFS block ${blockId} is not finalized on this DataNode`);
    }
    return { ...record, file: await open(record.dataPath, 'r') };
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
    const [filesystem, blocks] = await Promise.all([
      statfs(this.#directory, { bigint: true }),
      this.listBlocks(blockPoolId),
    ]);
    return {
      capacity: filesystem.blocks * filesystem.bsize,
      dfsUsed: blocks.reduce((used, block) => used + block.numBytes, 0n),
      remaining: filesystem.bavail * filesystem.bsize,
    };
  }

  async deleteBlock(blockPoolId: string, blockId: bigint): Promise<boolean> {
    await this.initialize();
    const key = createBlockKey(blockPoolId, blockId);
    const record = this.#blocks.get(key);
    if (record === undefined) return false;
    if (this.#activeWrites.has(key)) throw new IOException(`Cannot delete HDFS block ${blockId} while it is being written`);
    const manifestPath = record.dataPath.slice(0, -'.data'.length) + '.json';
    await rm(record.dataPath);
    await rm(manifestPath);
    this.#blocks.delete(key);
    return true;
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
      await rm(record.dataPath, { force: true });
      await rm(record.dataPath.slice(0, -'.data'.length) + '.json', { force: true });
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
    const record = this.#blocks.get(createBlockKey(blockPoolId, blockId));
    if (record === undefined) return undefined;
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
    const record = this.#blocks.get(createBlockKey(blockPoolId, blockId));
    if (record === undefined) throw new IOException(`HDFS block ${blockId} is not stored on this DataNode`);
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
    if (record.pendingRecoveryLength === undefined) {
      record.pendingRecoveryLength = newLength;
      try {
        await this.persistManifest(record);
      } catch (error) {
        delete record.pendingRecoveryLength;
        throw error;
      }
    }
    const temporaryDataPath = join(this.#directory, `.recovery-${randomUUID()}`);
    try {
      await copyFile(record.dataPath, temporaryDataPath);
      const temporaryData = await open(temporaryDataPath, 'r+');
      try {
        await temporaryData.truncate(Number(newLength));
        await temporaryData.sync();
      } finally {
        await temporaryData.close();
      }
      await rename(temporaryDataPath, record.dataPath);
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
    await this.persistManifest(recoveredRecord);
    Object.assign(record, recoveredRecord);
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
        await this.persistManifest(restoredSource);
        Object.assign(source, restoredSource);
      }
      return this.toStoredBlock(existingTarget);
    }
    if (source.generationStamp !== generationStamp
      || source.state !== HdfsDataNodeReplicaState.RUR
      || source.recoveryId !== recoveryId
      || source.numBytes !== oldLength) {
      throw new IOException(`HDFS source block ${source.blockId} is not under recovery with generation ${recoveryId}`);
    }
    const targetDataPath = join(this.#directory, `${createBlockFileName(source.blockPoolId, newBlockId)}.data`);
    const temporaryDataPath = join(this.#directory, `.recovery-${randomUUID()}`);
    try {
      await rm(targetDataPath, { force: true });
      await rm(targetDataPath.slice(0, -'.data'.length) + '.json', { force: true });
      await copyFile(source.dataPath, temporaryDataPath);
      const temporaryData = await open(temporaryDataPath, 'r+');
      try {
        await temporaryData.truncate(Number(newLength));
        await temporaryData.sync();
      } finally {
        await temporaryData.close();
      }
      await rename(temporaryDataPath, targetDataPath);
    } catch (error) {
      await rm(temporaryDataPath, { force: true });
      await rm(targetDataPath, { force: true });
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
    try {
      await this.persistManifest(target);
      this.#blocks.set(targetKey, target);
    } catch (error) {
      await rm(targetDataPath, { force: true });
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
    await this.persistManifest(restoredSource);
    Object.assign(source, restoredSource);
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
    if (dataStats.size > newLength) {
      const dataFile = await open(record.dataPath, 'r+');
      try {
        await dataFile.truncate(Number(newLength));
        await dataFile.sync();
      } finally {
        await dataFile.close();
      }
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
    await this.persistManifest(recoveredRecord);
    Object.assign(record, recoveredRecord);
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
      state: record.state,
      ...(record.recoveryId === undefined ? {} : { recoveryId: record.recoveryId.toString() }),
      ...(record.originalState === undefined ? {} : { originalState: record.originalState }),
      ...(record.pendingRecoveryLength === undefined
        ? {}
        : { pendingRecoveryLength: record.pendingRecoveryLength.toString() }),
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
  readonly #maximumBlockLength: bigint;
  #numBytes = 0n;
  #closed = false;
  #finalized = false;

  constructor(
    store: HdfsDataNodeBlockStore,
    block: HdfsDataNodeBlockId,
    checksum: DataChecksum,
    key: string,
    file: FileHandle,
    maximumBlockLength: bigint,
  ) {
    this.#store = store;
    this.#block = block;
    this.#checksum = checksum;
    this.#key = key;
    this.#file = file;
    this.#maximumBlockLength = maximumBlockLength;
  }

  get numBytes(): bigint {
    return this.#numBytes;
  }

  async write(data: Uint8Array, offset: bigint, sync: boolean): Promise<void> {
    if (this.#closed) throw new IOException(`HDFS block writer for ${this.#block.blockId} is closed`);
    if (offset !== this.#numBytes) {
      throw new IOException(`HDFS block ${this.#block.blockId} packet starts at ${offset}; expected ${this.#numBytes}`);
    }
    const nextLength = this.#numBytes + BigInt(data.byteLength);
    if (nextLength > this.#maximumBlockLength) {
      throw new IOException(`HDFS block ${this.#block.blockId} exceeds the configured maximum block length`);
    }
    const bytes = Buffer.from(data);
    let written = 0;
    while (written < bytes.byteLength) {
      const result = await this.#file.write(bytes.subarray(written));
      if (result.bytesWritten === 0) throw new IOException(`Could not write HDFS block ${this.#block.blockId}`);
      written += result.bytesWritten;
    }
    await this.#file.sync();
    this.#numBytes = nextLength;
    await this.#store.updateReplicaProgress(this.#key, this.#numBytes);
  }

  async finish(): Promise<HdfsStoredBlock> {
    if (this.#closed) throw new IOException(`HDFS block writer for ${this.#block.blockId} is closed`);
    try {
      const result = await this.#store.finalizeWrite(
        this.#block,
        this.#checksum,
        this.#key,
        this.#file,
        this.#numBytes,
      );
      this.#finalized = true;
      return result;
    } finally {
      this.#closed = true;
    }
  }

  async abort(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await this.#store.abortWrite(this.#key, this.#file);
  }

  async suspend(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await this.#store.suspendWrite(this.#key, this.#file);
  }

  isFinalized(): boolean {
    return this.#finalized;
  }
}

function parseManifest(value: unknown): {
  readonly blockPoolId: string;
  readonly blockId: bigint;
  readonly generationStamp: bigint;
  readonly numBytes: bigint;
  readonly checksumType: ChecksumType;
  readonly bytesPerChecksum: number;
  readonly state?: number;
  readonly recoveryId?: string;
  readonly originalState?: number;
  readonly pendingRecoveryLength?: string;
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
    || (manifest.state !== undefined && !isReplicaState(manifest.state))
    || (manifest.originalState !== undefined && !isReplicaState(manifest.originalState))
    || (manifest.recoveryId !== undefined && typeof manifest.recoveryId !== 'string')
    || (manifest.pendingRecoveryLength !== undefined && typeof manifest.pendingRecoveryLength !== 'string')) {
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
  return {
    blockPoolId: manifest.blockPoolId,
    blockId,
    generationStamp,
    numBytes,
    checksumType: manifest.checksumType,
    bytesPerChecksum: manifest.bytesPerChecksum,
    ...(manifest.state === undefined ? {} : { state }),
    ...(manifest.recoveryId === undefined ? {} : { recoveryId: manifest.recoveryId }),
    ...(manifest.originalState === undefined ? {} : { originalState: manifest.originalState }),
    ...(manifest.pendingRecoveryLength === undefined
      ? {}
      : { pendingRecoveryLength: manifest.pendingRecoveryLength }),
  };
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
