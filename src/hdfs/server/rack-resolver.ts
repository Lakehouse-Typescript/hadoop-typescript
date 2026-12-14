import { execFile } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { promisify } from 'node:util';
import { Configuration } from '../../common/config/configuration.js';
import { IOException } from '../../common/io/errors.js';
import type { HdfsDataNodeInfo } from '../protocol/block-locations.js';

const executeFile = promisify(execFile);
const defaultRack = '/default-rack';
const scriptMappingClass = 'org.apache.hadoop.net.ScriptBasedMapping';
const tableMappingClass = 'org.apache.hadoop.net.TableMapping';

/** Resolves DataNode addresses to Hadoop rack paths. */
export class HdfsRackResolver {
  readonly #mapping: 'script' | 'table';
  readonly #scriptPath: string;
  readonly #scriptArgumentCount: number;
  readonly #tablePath: string;
  readonly #configuredMappings: ReadonlyMap<string, string>;
  readonly #rackByAddress = new Map<string, string>();
  #tablePromise: Promise<ReadonlyMap<string, string>> | undefined;

  constructor(configuration: Configuration) {
    const mappingClass = configuration.getTrimmed('net.topology.node.switch.mapping.impl', scriptMappingClass);
    if (mappingClass === tableMappingClass || mappingClass.endsWith('.TableMapping')) this.#mapping = 'table';
    else if (mappingClass === scriptMappingClass || mappingClass.endsWith('.ScriptBasedMapping')) this.#mapping = 'script';
    else throw new IOException(`Unsupported Hadoop network topology mapping implementation: ${mappingClass}`);
    this.#scriptPath = configuration.getTrimmed('net.topology.script.file.name', '');
    this.#scriptArgumentCount = configuration.getInt('net.topology.script.number.args', 100);
    this.#tablePath = configuration.getTrimmed('net.topology.table.file.name', '');
    this.#configuredMappings = parseConfiguredMappings(
      configuration.get('net.topology.configured.node.mapping', ''),
    );
  }

  async resolve(dataNodes: readonly HdfsDataNodeInfo[]): Promise<ReadonlyMap<string, string>> {
    const addressToDataNode = new Map<string, HdfsDataNodeInfo>();
    for (const dataNode of dataNodes) {
      const address = dataNode.ipAddress || dataNode.hostName;
      if (address.length > 0 && !this.#rackByAddress.has(address)) addressToDataNode.set(address, dataNode);
    }
    if (addressToDataNode.size > 0) {
      const entries = [...addressToDataNode.entries()];
      const racks = this.#mapping === 'table'
        ? await this.resolveFromTable(entries.map(([, dataNode]) => dataNode))
        : await this.resolveFromScript(entries.map(([address]) => address));
      for (const [index, [address]] of entries.entries()) {
        this.#rackByAddress.set(address, racks[index] ?? defaultRack);
      }
    }

    const result = new Map<string, string>();
    for (const dataNode of dataNodes) {
      const configuredRack = this.#configuredMappings.get(dataNode.ipAddress)
        ?? this.#configuredMappings.get(dataNode.hostName);
      const address = dataNode.ipAddress || dataNode.hostName;
      result.set(dataNode.datanodeUuid, configuredRack ?? this.#rackByAddress.get(address) ?? defaultRack);
    }
    return result;
  }

  private async resolveFromTable(dataNodes: readonly HdfsDataNodeInfo[]): Promise<readonly string[]> {
    if (this.#tablePath.length === 0) return dataNodes.map(() => defaultRack);
    this.#tablePromise ??= readTopologyTable(this.#tablePath);
    const table = await this.#tablePromise;
    return dataNodes.map((dataNode) => (
      table.get(dataNode.ipAddress)
      ?? table.get(dataNode.hostName)
      ?? defaultRack
    ));
  }

  private async resolveFromScript(names: readonly string[]): Promise<readonly string[]> {
    if (this.#scriptPath.length === 0) return names.map(() => defaultRack);
    if (this.#scriptArgumentCount < 1) {
      console.warn('HDFS topology script argument limit must be positive; using /default-rack');
      return names.map(() => defaultRack);
    }
    const racks: string[] = [];
    for (let offset = 0; offset < names.length; offset += this.#scriptArgumentCount) {
      const batch = names.slice(offset, offset + this.#scriptArgumentCount);
      try {
        const { stdout } = await executeFile(this.#scriptPath, [...batch], {
          encoding: 'utf8',
          maxBuffer: 1024 * 1024,
        });
        const resolved = stdout.trim().split(/\s+/).filter((value) => value.length > 0);
        if (resolved.length !== batch.length) {
          console.warn(
            `HDFS topology script returned ${resolved.length} rack paths for ${batch.length} DataNodes; using /default-rack`,
          );
          racks.push(...batch.map(() => defaultRack));
        } else {
          racks.push(...resolved);
        }
      } catch (error) {
        console.warn('HDFS topology script failed; using /default-rack', error);
        racks.push(...batch.map(() => defaultRack));
      }
    }
    return racks;
  }
}

async function readTopologyTable(path: string): Promise<ReadonlyMap<string, string>> {
  try {
    const contents = await readFile(path, 'utf8');
    const mappings = new Map<string, string>();
    for (const line of contents.split(/\r?\n/)) {
      const trimmed = line.trim();
      if (trimmed.length === 0 || trimmed.startsWith('#')) continue;
      const columns = trimmed.split(/\s+/);
      if (columns.length === 2) mappings.set(columns[0]!, columns[1]!);
    }
    return mappings;
  } catch (error) {
    console.warn(`Could not read HDFS topology table ${path}; using /default-rack`, error);
    return new Map();
  }
}

function parseConfiguredMappings(value: string): ReadonlyMap<string, string> {
  const mappings = new Map<string, string>();
  if (value.length === 0) return mappings;
  for (const mapping of value.split(',')) {
    const separator = mapping.indexOf('=');
    if (separator <= 0 || separator === mapping.length - 1) {
      throw new IOException(`Invalid net.topology.configured.node.mapping entry: ${mapping}`);
    }
    mappings.set(mapping.slice(0, separator), mapping.slice(separator + 1));
  }
  return mappings;
}
