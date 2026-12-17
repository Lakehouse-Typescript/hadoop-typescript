import { decodeDelimitedMessage, encodeDelimitedMessage, EOFException, IOException } from '../../common/io/index.js';
import { FileSystem, HadoopIOException, Path } from '../../common/fs/index.js';
import type { YarnConfiguration } from '../../common/config/index.js';
import '../../hdfs/client/hdfs-file-system.js';
import {
  decodeYarnNodeAttributeMappingRequest, encodeYarnNodeAttributeMappingRequest, YarnNodeAttributeMappingOperation,
  type YarnNodeAttributeMappingRequest, type YarnNodeToAttributes,
} from '../protocol/node-attribute-protocol.js';
import type { YarnNodeAttribute } from '../protocol/cluster-listing-protocol.js';

const centralPrefix = 'rm.yarn.io';
type AttributeMappings = Map<string, Map<string, string>>;

/** Persists centralized node attributes and combines them with node-provided values. */
export class YarnNodeAttributesManager {
  readonly #configuration: YarnConfiguration;
  #mappings: AttributeMappings = new Map();
  #fileSystem: FileSystem | undefined;
  #mirror: Path | undefined;
  #editLog: Path | undefined;
  #mutation: Promise<void> = Promise.resolve();

  constructor(configuration: YarnConfiguration) {
    this.#configuration = configuration;
  }

  async initialize(): Promise<void> {
    if (this.#fileSystem !== undefined) return;
    const user = this.#configuration.get('user.name', process.env.USER ?? 'unknown');
    const configuredRoot = this.#configuration.getTrimmed('yarn.node-attribute.fs-store.root-dir', '');
    const root = new Path(configuredRoot.length === 0
      ? 'file:///tmp/hadoop-yarn-' + user + '/node-attribute' : configuredRoot);
    const fs = FileSystem.get(root, this.#configuration);
    this.#fileSystem = fs;
    this.#mirror = new Path(root, 'nodeattribute.mirror');
    this.#editLog = new Path(root, 'nodeattribute.editlog');
    try {
      await fs.mkdirs(root);
      const oldMirror = new Path(this.#mirror.toString() + '.old');
      const mirror = await fs.exists(this.#mirror) ? this.#mirror : await fs.exists(oldMirror) ? oldMirror : undefined;
      if (mirror !== undefined) {
        const bytes = await this.readFile(mirror);
        const entry = decodeDelimitedMessage(bytes);
        if (entry !== undefined) applyMappings(this.#mappings, decodeYarnNodeAttributeMappingRequest(entry.message), false);
      }
      if (await fs.exists(this.#editLog)) await this.replay(await this.readFile(this.#editLog));
      await this.writeMirror();
      const log = await fs.create(this.#editLog, { overwrite: true });
      await log.close();
    } catch (error) {
      await fs.close().catch(() => undefined);
      this.#fileSystem = undefined;
      throw error;
    }
  }

  async close(): Promise<void> {
    await this.#mutation;
    await this.#fileSystem?.close();
    this.#fileSystem = undefined;
  }

  getAttributes(host: string, provided: ReadonlyMap<string, string>): ReadonlyMap<string, string> {
    const result = new Map<string, string>();
    for (const [key, value] of provided) {
      result.set(key.startsWith(centralPrefix + '/') ? key.slice(centralPrefix.length + 1) : key, value);
    }
    for (const [name, value] of this.#mappings.get(host) ?? []) result.set(name, value);
    return result;
  }

  getHosts(): readonly string[] {
    return [...this.#mappings.keys()];
  }

  update(request: YarnNodeAttributeMappingRequest, knownHosts: ReadonlySet<string>): Promise<void> {
    const update = this.#mutation.then(async () => {
      if (this.#fileSystem === undefined || this.#editLog === undefined) {
        throw new IOException('YARN node attribute store is not initialized');
      }
      const normalized = normalizeRequest(request);
      if (normalized.failOnUnknownNodes === true) {
        const unknown = normalized.mappings.filter((mapping) => !knownHosts.has(mapping.node));
        if (unknown.length > 0) throw new IOException('Unknown YARN nodes: ' + unknown.map((entry) => entry.node).join(', '));
      }
      const next = new Map([...this.#mappings].map(([host, attrs]) => [host, new Map(attrs)]));
      applyMappings(next, normalized, true);
      const operation = normalized.operation ?? YarnNodeAttributeMappingOperation.REPLACE;
      const opcode = operation === YarnNodeAttributeMappingOperation.ADD ? 0
        : operation === YarnNodeAttributeMappingOperation.REMOVE ? 1 : 2;
      const bytes = Buffer.allocUnsafe(4);
      bytes.writeInt32BE(opcode);
      const fs = this.#fileSystem;
      const path = this.#editLog;
      const output = await fs.exists(path) ? await fs.append(path) : await fs.create(path, { overwrite: false });
      try {
        await output.write(Buffer.concat([bytes, encodeDelimitedMessage(encodeYarnNodeAttributeMappingRequest(normalized))]));
      } finally {
        await output.close();
      }
      this.#mappings = next;
    });
    this.#mutation = update.catch(() => undefined);
    return update;
  }

  private async replay(bytes: Buffer): Promise<void> {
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
      const request = decodeYarnNodeAttributeMappingRequest(entry.message);
      const operation = opcode === 0 ? YarnNodeAttributeMappingOperation.ADD
        : opcode === 1 ? YarnNodeAttributeMappingOperation.REMOVE
          : opcode === 2 ? YarnNodeAttributeMappingOperation.REPLACE : undefined;
      if (operation === undefined) throw new IOException('Unknown YARN node attribute edit opcode: ' + opcode);
      applyMappings(this.#mappings, { ...request, operation }, false);
      offset = entry.nextOffset;
    }
  }

  private async writeMirror(): Promise<void> {
    const fs = this.#fileSystem;
    const mirror = this.#mirror;
    if (fs === undefined || mirror === undefined) throw new IOException('YARN node attribute store is not initialized');
    const mappings: YarnNodeToAttributes[] = [...this.#mappings].map(([node, attributes]) => ({
      node,
      attributes: [...attributes].map(([name, value]) => ({ prefix: centralPrefix, name, value })),
    }));
    const request = encodeYarnNodeAttributeMappingRequest({ operation: YarnNodeAttributeMappingOperation.REPLACE, mappings });
    const writing = new Path(mirror.toString() + '.writing');
    const old = new Path(mirror.toString() + '.old');
    const output = await fs.create(writing, { overwrite: true });
    try {
      await output.write(encodeDelimitedMessage(request));
    } finally {
      await output.close();
    }
    if (await fs.exists(mirror)) {
      if (await fs.exists(old)) await fs.delete(old, false);
      if (!await fs.rename(mirror, old)) throw new HadoopIOException('Could not preserve the YARN node attribute mirror');
    }
    try {
      if (!await fs.rename(writing, mirror)) throw new HadoopIOException('Could not commit the YARN node attribute mirror');
    } catch (error) {
      if (!await fs.exists(mirror) && await fs.exists(old)) await fs.rename(old, mirror);
      throw error;
    }
    if (await fs.exists(old)) await fs.delete(old, false);
  }

  private async readFile(path: Path): Promise<Buffer> {
    const fs = this.#fileSystem;
    if (fs === undefined) throw new IOException('YARN node attribute store is not initialized');
    const length = (await fs.getFileStatus(path)).getLen();
    if (length > BigInt(Number.MAX_SAFE_INTEGER)) throw new IOException('YARN node attribute store is too large');
    const input = await fs.open(path);
    try {
      const bytes = Buffer.alloc(Number(length));
      await input.readFully(bytes);
      return bytes;
    } finally {
      await input.close();
    }
  }
}

function normalizeRequest(request: YarnNodeAttributeMappingRequest): YarnNodeAttributeMappingRequest {
  const mappings = new Map<string, YarnNodeToAttributes>();
  for (const mapping of request.mappings) {
    const node = mapping.node.trim();
    if (node.length === 0) throw new IOException('YARN node attribute mapping requires a host name');
    const attributes = new Map<string, YarnNodeAttribute>();
    for (const attribute of mapping.attributes) {
      const prefix = attribute.prefix.trim(), name = attribute.name.trim(), value = attribute.value.trim();
      if (prefix !== centralPrefix || name.length > 255 || !/^[A-Za-z0-9][A-Za-z0-9_-]*$/u.test(name)
        || value.length > 255 || (value.length > 0 && !/^[A-Za-z0-9][A-Za-z0-9_.-]*$/u.test(value))) {
        throw new IOException('Invalid centralized YARN node attribute for ' + node);
      }
      attributes.set(name, { prefix, name, value });
    }
    mappings.set(node, { node, attributes: [...attributes.values()] });
  }
  return { ...request, mappings: [...mappings.values()] };
}

function applyMappings(target: AttributeMappings, request: YarnNodeAttributeMappingRequest, checkRemove: boolean): void {
  const normalized = normalizeRequest(request);
  const operation = normalized.operation ?? YarnNodeAttributeMappingOperation.REPLACE;
  for (const mapping of normalized.mappings) {
    if (mapping.attributes.length === 0) continue;
    const current = target.get(mapping.node) ?? new Map<string, string>();
    if (operation === YarnNodeAttributeMappingOperation.REPLACE) current.clear();
    for (const attribute of mapping.attributes) {
      if (operation === YarnNodeAttributeMappingOperation.REMOVE) {
        if (checkRemove && !current.has(attribute.name)) {
          throw new IOException('YARN node attribute ' + attribute.name + ' does not exist on ' + mapping.node);
        }
        current.delete(attribute.name);
      } else {
        current.set(attribute.name, attribute.value);
      }
    }
    if (current.size === 0) target.delete(mapping.node);
    else target.set(mapping.node, current);
  }
}
