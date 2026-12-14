import {
  decodeDelimitedMessage,
  encodeDelimitedMessage,
  EOFException,
  IOException,
} from '../../common/io/index.js';
import { FileSystem, HadoopIOException, Path } from '../../common/fs/index.js';
import type { YarnConfiguration } from '../../common/config/index.js';
import '../../hdfs/client/hdfs-file-system.js';
import {
  nodeIdKey,
  type YarnNodeId,
} from '../protocol/resource-tracker-protocol.js';
import type {
  YarnLabelsToNodeIds,
  YarnNodeIdToLabels,
  YarnNodeLabel,
} from '../protocol/node-label-protocol.js';
import {
  decodeAddToClusterNodeLabelsRequest,
  decodeRemoveFromClusterNodeLabelsRequest,
  decodeReplaceLabelsOnNodesRequest,
  encodeAddToClusterNodeLabelsRequest,
  encodeRemoveFromClusterNodeLabelsRequest,
  encodeReplaceLabelsOnNodesRequest,
} from '../protocol/node-label-protocol.js';

const labelsEnabledKey = 'yarn.node-labels.enabled';
const nodeLabelsConfigurationTypeKey = 'yarn.node-labels.configuration-type';
const nodeLabelsStoreRootKey = 'yarn.node-labels.fs-store.root-dir';
const labelsStoreFilename = 'nodelabel.mirror';
const labelsEditLogFilename = 'nodelabel.editlog';
const legacyLabelsStoreFilename = 'nodelabel.mirror.json';
const labelsStoreSchemaVersion = 1;
const addClusterLabelOpcode = 0;
const nodeToLabelOpcode = 1;
const removeClusterLabelOpcode = 2;

interface StoredNodeLabelState {
  readonly version: number;
  readonly labels: readonly YarnNodeLabel[];
  readonly mappings: readonly YarnNodeIdToLabels[];
}

export interface YarnNodeLabelManagerOptions {
  readonly queueUsesLabel: (label: string) => boolean;
}

/** Maintains YARN node partitions and their durable node mappings. */
export class YarnNodeLabelManager {
  readonly #configuration: YarnConfiguration;
  readonly #queueUsesLabel: (label: string) => boolean;
  readonly #enabled: boolean;
  readonly #configurationType: string;
  readonly #labels = new Map<string, YarnNodeLabel>();
  readonly #mappings = new Map<string, YarnNodeIdToLabels>();
  readonly #distributedMappings = new Map<string, YarnNodeIdToLabels>();
  #fileSystem: FileSystem | undefined;
  #storeRoot: Path | undefined;
  #storePath: Path | undefined;
  #editLogPath: Path | undefined;
  #legacyStorePath: Path | undefined;
  #initialized = false;
  #mutation = Promise.resolve();

  constructor(configuration: YarnConfiguration, options: YarnNodeLabelManagerOptions) {
    this.#configuration = configuration;
    this.#queueUsesLabel = options.queueUsesLabel;
    this.#enabled = configuration.getBoolean(labelsEnabledKey, false);
    this.#configurationType = configuration.getTrimmed(nodeLabelsConfigurationTypeKey, 'centralized');
    if (!['centralized', 'distributed', 'delegated-centralized'].includes(this.#configurationType)) {
      throw new IOException(
        `Invalid ${nodeLabelsConfigurationTypeKey}: ${this.#configurationType}`,
      );
    }
  }

  get enabled(): boolean {
    return this.#enabled;
  }

  get configurationType(): string {
    return this.#configurationType;
  }

  async initialize(): Promise<void> {
    if (this.#initialized) return;
    if (this.#enabled) {
      const configuredRoot = this.#configuration.getTrimmed(nodeLabelsStoreRootKey);
      const rootUri = configuredRoot === undefined || configuredRoot.length === 0
        ? `file:///tmp/hadoop-yarn-${this.#configuration.get('user.name', process.env.USER ?? 'unknown')}/node-labels`
        : configuredRoot;
      this.#storeRoot = new Path(rootUri);
      this.#storePath = new Path(this.#storeRoot, labelsStoreFilename);
      this.#editLogPath = new Path(this.#storeRoot, labelsEditLogFilename);
      this.#legacyStorePath = new Path(this.#storeRoot, legacyLabelsStoreFilename);
      this.#fileSystem = FileSystem.get(this.#storeRoot, this.#configuration);
      await this.#fileSystem.mkdirs(this.#storeRoot);

      const mirror = await this.readMirror();
      if (mirror !== undefined) this.restoreMirror(mirror);
      else this.restoreLegacyState(await this.readLegacyStoredState());
      await this.replayEditLog();
      await this.writeMirror(this.#labels, this.#mappings);
      await this.resetEditLog();
      await this.removeLegacyStoreFiles();
    }
    this.#initialized = true;
  }

  async close(): Promise<void> {
    await this.#mutation;
    await this.#fileSystem?.close();
    this.#fileSystem = undefined;
  }

  getClusterNodeLabels(): YarnNodeLabel[] {
    return [...this.#labels.values()]
      .map((label) => ({ ...label }))
      .sort((left, right) => left.name.localeCompare(right.name));
  }

  getNodeLabel(nodeId: YarnNodeId): string {
    const mappings = this.#configurationType === 'distributed'
      ? this.#distributedMappings
      : this.#mappings;
    const explicit = mappings.get(nodeIdKey(nodeId));
    const mapping = explicit ?? mappings.get(nodeIdKey({ host: nodeId.host, port: 0 }));
    return mapping?.labels[0] ?? '';
  }

  getNodeToLabels(registeredNodes: readonly YarnNodeId[]): YarnNodeIdToLabels[] {
    const result = new Map<string, YarnNodeIdToLabels>();
    const mappings = this.#configurationType === 'distributed' ? this.#distributedMappings : this.#mappings;
    for (const mapping of mappings.values()) {
      if (mapping.nodeId.port === 0) {
        if (mapping.labels.length > 0) result.set(nodeIdKey(mapping.nodeId), cloneMapping(mapping));
        continue;
      }
      if (mapping.labels.length > 0) result.set(nodeIdKey(mapping.nodeId), cloneMapping(mapping));
    }
    for (const nodeId of registeredNodes) {
      const label = this.getNodeLabel(nodeId);
      if (label.length > 0) result.set(nodeIdKey(nodeId), { nodeId, labels: [label] });
      else result.delete(nodeIdKey(nodeId));
    }
    return [...result.values()].sort((left, right) => nodeIdKey(left.nodeId).localeCompare(nodeIdKey(right.nodeId)));
  }

  getLabelsToNodes(
    requestedLabels: readonly string[],
    registeredNodes: readonly YarnNodeId[],
  ): YarnLabelsToNodeIds[] {
    const labels = requestedLabels.length === 0
      ? this.getClusterNodeLabels().map((label) => label.name)
      : [...new Set(requestedLabels)];
    const result: YarnLabelsToNodeIds[] = [];
    for (const label of labels) {
      if (!this.#labels.has(label)) continue;
      const nodeIds = registeredNodes
        .filter((nodeId) => this.getNodeLabel(nodeId) === label)
        .sort((left, right) => nodeIdKey(left).localeCompare(nodeIdKey(right)));
      if (nodeIds.length > 0) result.push({ label, nodeIds });
    }
    return result;
  }

  hasNodeLabel(label: string): boolean {
    return label.length === 0 || this.#labels.has(label);
  }

  isExclusiveNodeLabel(label: string): boolean {
    return label.length === 0 || this.#labels.get(label)?.exclusive !== false;
  }

  setNodeLabelsFromNodeManager(nodeId: YarnNodeId, labels: readonly YarnNodeLabel[]): void {
    if (this.#configurationType !== 'distributed') {
      throw new IOException(`NodeManager node labels require ${nodeLabelsConfigurationTypeKey}=distributed`);
    }
    validateNodeId(nodeId);
    for (const label of labels) validateNodeLabel(label);
    const labelNames = [...new Set(labels.map((label) => label.name))];
    validateNodeMapping(labelNames, this.#labels);
    const key = nodeIdKey(nodeId);
    if (labelNames.length === 0) this.#distributedMappings.delete(key);
    else this.#distributedMappings.set(key, { nodeId: { ...nodeId }, labels: labelNames });
  }

  async addToClusterNodeLabels(labels: readonly YarnNodeLabel[]): Promise<void> {
    return this.mutate(async () => {
      this.requireEnabled();
      const nextLabels = new Map(this.#labels);
      const seen = new Map<string, boolean>();
      const additions: YarnNodeLabel[] = [];
      for (const label of labels) {
        validateNodeLabel(label);
        const seenExclusive = seen.get(label.name);
        if (seenExclusive !== undefined && seenExclusive !== label.exclusive) {
          throw new IOException(`Node label ${label.name} has conflicting exclusive settings`);
        }
        seen.set(label.name, label.exclusive);
        const current = nextLabels.get(label.name);
        if (current !== undefined && current.exclusive !== label.exclusive) {
          throw new IOException(`Node label ${label.name} already exists with different exclusivity`);
        }
        if (current === undefined) additions.push({ ...label });
        nextLabels.set(label.name, { ...label });
      }
      if (additions.length > 0) {
        await this.appendEditLog(
          addClusterLabelOpcode,
          encodeAddToClusterNodeLabelsRequest(additions),
        );
      }
      this.replaceMap(this.#labels, nextLabels);
    });
  }

  async removeFromClusterNodeLabels(labels: readonly string[]): Promise<void> {
    return this.mutate(async () => {
      this.requireEnabled();
      const nextLabels = new Map(this.#labels);
      const nextMappings = new Map(this.#mappings);
      const nextDistributedMappings = new Map(this.#distributedMappings);
      const uniqueLabels = [...new Set(labels)];
      for (const label of uniqueLabels) {
        if (label.length === 0 || !nextLabels.has(label)) {
          throw new IOException(`Node label=${label} to be removed does not exist in cluster node labels`);
        }
        if (this.#queueUsesLabel(label)) {
          throw new IOException(`Cannot remove label=${label}, because a CapacityScheduler queue is using this label`);
        }
        nextLabels.delete(label);
      }
      for (const [key, mapping] of nextMappings) {
        const retainedLabels = mapping.labels.filter((label) => !uniqueLabels.includes(label));
        if (retainedLabels.length !== mapping.labels.length) {
          nextMappings.set(key, { ...mapping, labels: retainedLabels });
        }
      }
      for (const [key, mapping] of nextDistributedMappings) {
        const retainedLabels = mapping.labels.filter((label) => !uniqueLabels.includes(label));
        if (retainedLabels.length !== mapping.labels.length) {
          nextDistributedMappings.set(key, { ...mapping, labels: retainedLabels });
        }
      }
      await this.appendEditLog(
        removeClusterLabelOpcode,
        encodeRemoveFromClusterNodeLabelsRequest(uniqueLabels),
      );
      this.replaceMap(this.#labels, nextLabels);
      this.replaceMap(this.#mappings, nextMappings);
      this.replaceMap(this.#distributedMappings, nextDistributedMappings);
    });
  }

  async replaceLabelsOnNodes(
    mappings: readonly YarnNodeIdToLabels[],
    registeredNodes: ReadonlySet<string>,
    failOnUnknownNodes: boolean,
  ): Promise<void> {
    return this.mutate(async () => {
      this.requireEnabled();
      if (this.#configurationType !== 'centralized') {
        throw new IOException(
          `replaceLabelsOnNodes is unavailable when ${nodeLabelsConfigurationTypeKey} is ${this.#configurationType}`,
        );
      }
      const nextMappings = new Map(this.#mappings);
      const seenNodes = new Set<string>();
      const appliedMappings: YarnNodeIdToLabels[] = [];
      for (const mapping of mappings) {
        validateNodeId(mapping.nodeId);
        validateNodeMapping(mapping.labels, this.#labels);
        const key = nodeIdKey(mapping.nodeId);
        if (seenNodes.has(key)) throw new IOException(`Node labels were specified more than once for ${key}`);
        seenNodes.add(key);
        const knownNode = registeredNodes.has(key)
          || mapping.nodeId.port === 0 && [...registeredNodes].some((registeredKey) => (
            registeredKey.startsWith(`${mapping.nodeId.host}:`)
          ));
        if (failOnUnknownNodes && !knownNode) {
          throw new IOException(`Cannot replace labels on unknown node ${key}`);
        }
        if (mapping.nodeId.port === 0) {
          for (const [registeredKey, existing] of nextMappings) {
            if (existing.nodeId.host === mapping.nodeId.host && existing.nodeId.port !== 0) {
              nextMappings.delete(registeredKey);
            }
          }
        }
        const canonicalMapping = cloneMapping(mapping);
        nextMappings.set(key, canonicalMapping);
        appliedMappings.push(canonicalMapping);
      }
      if (appliedMappings.length > 0) {
        await this.appendEditLog(
          nodeToLabelOpcode,
          encodeReplaceLabelsOnNodesRequest(appliedMappings),
        );
      }
      this.replaceMap(this.#mappings, nextMappings);
    });
  }

  async updateNodeLabelsFromProvider(mappings: readonly YarnNodeIdToLabels[]): Promise<void> {
    return this.mutate(async () => {
      this.requireEnabled();
      if (this.#configurationType !== 'delegated-centralized') {
        throw new IOException(
          `Provider node-label updates require ${nodeLabelsConfigurationTypeKey}=delegated-centralized`,
        );
      }
      const nextMappings = new Map(this.#mappings);
      const seenNodes = new Set<string>();
      const appliedMappings: YarnNodeIdToLabels[] = [];
      for (const mapping of mappings) {
        validateNodeId(mapping.nodeId);
        validateNodeMapping(mapping.labels, this.#labels);
        const key = nodeIdKey(mapping.nodeId);
        if (seenNodes.has(key)) throw new IOException(`Node labels were returned more than once for ${key}`);
        seenNodes.add(key);
        if (mapping.nodeId.port === 0) {
          for (const [registeredKey, existing] of nextMappings) {
            if (existing.nodeId.host === mapping.nodeId.host && existing.nodeId.port !== 0) {
              nextMappings.delete(registeredKey);
            }
          }
        }
        const canonicalMapping = cloneMapping(mapping);
        nextMappings.set(key, canonicalMapping);
        appliedMappings.push(canonicalMapping);
      }
      if (appliedMappings.length === 0) return;
      await this.appendEditLog(
        nodeToLabelOpcode,
        encodeReplaceLabelsOnNodesRequest(appliedMappings),
      );
      this.replaceMap(this.#mappings, nextMappings);
    });
  }

  private requireEnabled(): void {
    if (!this.#enabled) {
      throw new IOException('Node-label-based scheduling is disabled. Please check yarn.node-labels.enabled');
    }
    if (!this.#initialized) throw new IOException('Node label manager has not been initialized');
  }

  private async mutate<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.#mutation.then(operation, operation);
    this.#mutation = result.then(() => undefined, () => undefined);
    return result;
  }

  private async readMirror(): Promise<Buffer | undefined> {
    const fileSystem = this.#fileSystem;
    const storePath = this.#storePath;
    if (fileSystem === undefined || storePath === undefined) return undefined;
    const oldPath = new Path(storePath.toString() + '.old');
    const path = await fileSystem.exists(storePath)
      ? storePath
      : await fileSystem.exists(oldPath)
        ? oldPath
        : undefined;
    return path === undefined ? undefined : this.readFile(path);
  }

  private restoreMirror(bytes: Buffer): void {
    const labelsMessage = decodeDelimitedMessage(bytes);
    if (labelsMessage === undefined) throw new IOException('YARN node label mirror is empty');
    this.restoreLabels(decodeAddToClusterNodeLabelsRequest(labelsMessage.message));
    if (this.#configurationType !== 'distributed' && labelsMessage.nextOffset < bytes.byteLength) {
      const mappingsMessage = decodeDelimitedMessage(bytes, labelsMessage.nextOffset);
      if (mappingsMessage !== undefined) {
        const request = decodeReplaceLabelsOnNodesRequest(mappingsMessage.message);
        this.restoreMappings(request.mappings);
      }
    }
  }

  private async readLegacyStoredState(): Promise<StoredNodeLabelState | undefined> {
    const legacyPath = this.#legacyStorePath;
    if (legacyPath === undefined || this.#fileSystem === undefined) return undefined;
    const candidates = [
      legacyPath,
      new Path(legacyPath.toString() + '.old'),
      new Path(legacyPath.toString() + '.writing'),
    ];
    let lastError: unknown;
    for (const path of candidates) {
      if (!(await this.#fileSystem.exists(path))) continue;
      try {
        const parsed = JSON.parse((await this.readFile(path)).toString('utf8')) as StoredNodeLabelState;
        if (parsed.version !== labelsStoreSchemaVersion
          || !Array.isArray(parsed.labels) || !Array.isArray(parsed.mappings)) {
          throw new IOException('Node label store has an unsupported or invalid schema');
        }
        return parsed;
      } catch (error) {
        lastError = error;
      }
    }
    if (lastError !== undefined) {
      throw new IOException('Could not recover the YARN node label store', { cause: lastError });
    }
    return undefined;
  }

  private restoreLegacyState(state: StoredNodeLabelState | undefined): void {
    if (state === undefined) return;
    this.restoreLabels(state.labels);
    if (this.#configurationType !== 'distributed') this.restoreMappings(state.mappings);
  }

  private restoreLabels(labels: readonly YarnNodeLabel[]): void {
    for (const label of labels) {
      validateNodeLabel(label);
      const current = this.#labels.get(label.name);
      if (current !== undefined && current.exclusive !== label.exclusive) {
        throw new IOException(`Conflicting node label exclusivity in store: ${label.name}`);
      }
      this.#labels.set(label.name, { ...label });
    }
  }

  private restoreMappings(mappings: readonly YarnNodeIdToLabels[]): void {
    if (this.#configurationType === 'distributed') return;
    for (const mapping of mappings) this.applyMapping(mapping);
  }

  private applyMapping(mapping: YarnNodeIdToLabels): void {
    validateNodeId(mapping.nodeId);
    validateNodeMapping(mapping.labels, this.#labels);
    const key = nodeIdKey(mapping.nodeId);
    if (mapping.nodeId.port === 0) {
      for (const [registeredKey, existing] of this.#mappings) {
        if (existing.nodeId.host === mapping.nodeId.host && existing.nodeId.port !== 0) {
          this.#mappings.delete(registeredKey);
        }
      }
    }
    this.#mappings.set(key, cloneMapping(mapping));
  }

  private async replayEditLog(): Promise<void> {
    const fileSystem = this.#fileSystem;
    const editLogPath = this.#editLogPath;
    if (fileSystem === undefined || editLogPath === undefined || !(await fileSystem.exists(editLogPath))) return;
    const bytes = await this.readFile(editLogPath);
    let offset = 0;
    while (bytes.byteLength - offset >= 4) {
      const opcode = bytes.readInt32BE(offset);
      offset += 4;
      let entry: ReturnType<typeof decodeDelimitedMessage>;
      try {
        entry = decodeDelimitedMessage(bytes, offset);
      } catch (error) {
        if (error instanceof EOFException) break;
        throw error;
      }
      if (entry === undefined) break;
      offset = entry.nextOffset;
      switch (opcode) {
        case addClusterLabelOpcode:
          this.restoreLabels(decodeAddToClusterNodeLabelsRequest(entry.message));
          break;
        case nodeToLabelOpcode:
          this.restoreMappings(decodeReplaceLabelsOnNodesRequest(entry.message).mappings);
          break;
        case removeClusterLabelOpcode:
          this.applyRemovedLabels(decodeRemoveFromClusterNodeLabelsRequest(entry.message));
          break;
        default:
          throw new IOException(`Unknown YARN node label edit log opcode: ${opcode}`);
      }
    }
  }

  private applyRemovedLabels(labels: readonly string[]): void {
    const removed = new Set(labels);
    for (const label of removed) this.#labels.delete(label);
    for (const [key, mapping] of this.#mappings) {
      const retainedLabels = mapping.labels.filter((label) => !removed.has(label));
      if (retainedLabels.length !== mapping.labels.length) {
        this.#mappings.set(key, { ...mapping, labels: retainedLabels });
      }
    }
    for (const [key, mapping] of this.#distributedMappings) {
      const retainedLabels = mapping.labels.filter((label) => !removed.has(label));
      if (retainedLabels.length !== mapping.labels.length) {
        this.#distributedMappings.set(key, { ...mapping, labels: retainedLabels });
      }
    }
  }

  private async appendEditLog(opcode: number, message: Uint8Array): Promise<void> {
    const fileSystem = this.#fileSystem;
    const editLogPath = this.#editLogPath;
    if (fileSystem === undefined || editLogPath === undefined) {
      if (this.#enabled) throw new IOException('Node label store is not initialized');
      return;
    }
    const output = await fileSystem.exists(editLogPath)
      ? await fileSystem.append(editLogPath)
      : await fileSystem.create(editLogPath, { overwrite: false });
    const opcodeBytes = Buffer.allocUnsafe(4);
    opcodeBytes.writeInt32BE(opcode);
    try {
      await output.write(Buffer.concat([opcodeBytes, encodeDelimitedMessage(message)]));
    } finally {
      await output.close();
    }
  }

  private async writeMirror(
    labels: ReadonlyMap<string, YarnNodeLabel>,
    mappings: ReadonlyMap<string, YarnNodeIdToLabels>,
  ): Promise<void> {
    const fileSystem = this.#fileSystem;
    const storePath = this.#storePath;
    if (fileSystem === undefined || storePath === undefined) {
      if (this.#enabled) throw new IOException('Node label store is not initialized');
      return;
    }
    const sortedLabels = [...labels.values()].sort((left, right) => left.name.localeCompare(right.name));
    const sortedMappings = [...mappings.values()]
      .map(cloneMapping)
      .sort((left, right) => nodeIdKey(left.nodeId).localeCompare(nodeIdKey(right.nodeId)));
    const records = [encodeDelimitedMessage(encodeAddToClusterNodeLabelsRequest(sortedLabels))];
    if (this.#configurationType !== 'distributed') {
      records.push(encodeDelimitedMessage(encodeReplaceLabelsOnNodesRequest(sortedMappings)));
    }
    const temporaryPath = new Path(storePath.toString() + '.writing');
    const backupPath = new Path(storePath.toString() + '.old');
    const output = await fileSystem.create(temporaryPath, { overwrite: true });
    try {
      await output.write(Buffer.concat(records));
    } finally {
      await output.close();
    }

    if (await fileSystem.exists(storePath)) {
      if (await fileSystem.exists(backupPath)) await fileSystem.delete(backupPath, false);
      if (!(await fileSystem.rename(storePath, backupPath))) {
        throw new HadoopIOException(`Could not preserve the previous YARN node label store at ${backupPath}`);
      }
    }
    try {
      if (!(await fileSystem.rename(temporaryPath, storePath))) {
        throw new HadoopIOException(`Could not commit the YARN node label store at ${storePath}`);
      }
    } catch (error) {
      if (!(await fileSystem.exists(storePath)) && await fileSystem.exists(backupPath)) {
        await fileSystem.rename(backupPath, storePath);
      }
      throw error;
    }
    if (await fileSystem.exists(backupPath)) await fileSystem.delete(backupPath, false);
  }

  private async resetEditLog(): Promise<void> {
    const fileSystem = this.#fileSystem;
    const editLogPath = this.#editLogPath;
    if (fileSystem === undefined || editLogPath === undefined) return;
    const output = await fileSystem.create(editLogPath, { overwrite: true });
    await output.close();
  }

  private async removeLegacyStoreFiles(): Promise<void> {
    const fileSystem = this.#fileSystem;
    const legacyPath = this.#legacyStorePath;
    if (fileSystem === undefined || legacyPath === undefined) return;
    for (const path of [
      legacyPath,
      new Path(legacyPath.toString() + '.old'),
      new Path(legacyPath.toString() + '.writing'),
    ]) {
      if (await fileSystem.exists(path)) await fileSystem.delete(path, false);
    }
  }

  private async readFile(path: Path): Promise<Buffer> {
    const fileSystem = this.#fileSystem;
    if (fileSystem === undefined) throw new IOException('Node label store is not initialized');
    const status = await fileSystem.getFileStatus(path);
    const length = status.getLen();
    if (length > BigInt(Number.MAX_SAFE_INTEGER)) throw new IOException('Node label store is too large to read');
    const input = await fileSystem.open(path);
    try {
      const bytes = Buffer.alloc(Number(length));
      await input.readFully(bytes);
      return bytes;
    } finally {
      await input.close();
    }
  }

  private replaceMap<K, V>(target: Map<K, V>, source: ReadonlyMap<K, V>): void {
    target.clear();
    for (const [key, value] of source) target.set(key, value);
  }
}

function cloneMapping(mapping: YarnNodeIdToLabels): YarnNodeIdToLabels {
  return {
    nodeId: { ...mapping.nodeId },
    labels: [...new Set(mapping.labels)].sort(),
  };
}

function validateNodeLabel(label: YarnNodeLabel): void {
  if (label.name.length === 0 || label.name.length > 255) {
    throw new IOException(`Node label is empty or longer than 255 characters: ${label.name}`);
  }
  if (!/^[0-9a-zA-Z][0-9a-zA-Z_-]*$/.test(label.name)) {
    throw new IOException(`Node label ${label.name} must start with a letter or digit and contain only letters, digits, hyphens, or underscores`);
  }
  if (typeof label.exclusive !== 'boolean') throw new IOException(`Invalid exclusivity setting for node label ${label.name}`);
}

function validateNodeId(nodeId: YarnNodeId): void {
  if (nodeId.host.length === 0 || !Number.isInteger(nodeId.port) || nodeId.port < 0 || nodeId.port > 0xffff) {
    throw new IOException(`Invalid node ID for node-label mapping: ${nodeId.host}:${nodeId.port}`);
  }
}

function validateNodeMapping(labels: readonly string[], knownLabels: ReadonlyMap<string, YarnNodeLabel>): void {
  const unique = new Set(labels);
  if (unique.size > 1) throw new IOException('YARN supports at most one node partition label per node');
  for (const label of unique) {
    if (!knownLabels.has(label)) throw new IOException(`Node label ${label} is not present in the cluster label registry`);
  }
}
