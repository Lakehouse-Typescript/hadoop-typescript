import type { YarnResource } from '../protocol/application-client-protocol.js';
import type { YarnNodeIdToLabels, YarnNodeLabel } from '../protocol/node-label-protocol.js';

export type YarnWebValue = string | number | bigint | boolean | null | YarnWebObject | readonly YarnWebValue[];

export interface YarnWebObject {
  readonly [key: string]: YarnWebValue | undefined;
}

export interface YarnWebApplication {
  readonly id: string;
  readonly state: string;
  readonly finalStatus: string;
  readonly user: string;
  readonly queue: string;
  readonly name: string;
  readonly applicationType: string;
  readonly tags: readonly string[];
  readonly startedTime: bigint;
  readonly finishedTime: bigint;
  readonly canView: boolean;
  readonly info: YarnWebObject;
}

export interface YarnWebNode {
  readonly id: string;
  readonly state: string;
  readonly info: YarnWebObject;
}

export interface YarnWebApplicationDiagnostics {
  readonly canView: boolean;
  readonly attempts: readonly {
    readonly id: string;
    readonly summary: YarnWebObject;
    readonly detail?: YarnWebObject;
    readonly containers: readonly { readonly id: string; readonly info: YarnWebObject; readonly listed: boolean }[];
  }[];
}

export type YarnWebNodeLabelMutation =
  | { readonly kind: 'add'; readonly labels: readonly YarnNodeLabel[] }
  | { readonly kind: 'remove'; readonly labels: readonly string[] }
  | { readonly kind: 'replace'; readonly mappings: readonly YarnNodeIdToLabels[] };

export function yarnWebResource(resource: YarnResource): YarnWebObject {
  const custom = (resource.resourceValueMap ?? [])
    .filter((entry) => entry.name !== 'memory-mb' && entry.name !== 'vcores');
  const information = (
    name: string, units: string, value: bigint, resourceType = 'COUNTABLE',
    tags: readonly string[] = [], attributes: Readonly<Record<string, string>> = {},
  ): YarnWebObject => ({
    name, units, value, resourceType, minimumAllocation: 0, maximumAllocation: 9223372036854775807n, tags, attributes,
  });
  const resourceInformation = [
    information('memory-mb', 'Mi', resource.memory),
    information('vcores', '', BigInt(resource.virtualCores)),
    ...custom.map((entry) => information(
      entry.name, entry.units ?? '', entry.value, 'COUNTABLE',
      entry.tags ?? [], Object.fromEntries((entry.attributes ?? []).map(({ key, value }) => [key, value])),
    )),
  ];
  return {
    memory: resource.memory,
    vCores: resource.virtualCores,
    resourceInformations: { resourceInformation },
  };
}

/** Writes Hadoop's rooted JSON and XML responses while preserving 64-bit integers. */
export function serializeYarnWebResponse(
  root: string, value: YarnWebObject, format: 'json' | 'xml', bareJson = false,
): string {
  if (format === 'json') return stringify(bareJson ? value : { [root]: value });
  return '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>' + element(root, value);
}

function stringify(value: YarnWebValue): string {
  if (typeof value === 'bigint') return value.toString();
  if (value === null || typeof value !== 'object') return JSON.stringify(value) ?? 'null';
  if (Array.isArray(value)) return '[' + value.map(stringify).join(',') + ']';
  const entries = Object.entries(value).filter((entry): entry is [string, YarnWebValue] => entry[1] !== undefined);
  return '{' + entries.map(([key, item]) => JSON.stringify(key) + ':' + stringify(item)).join(',') + '}';
}

function element(name: string, value: YarnWebValue): string {
  if (value === null) return '<' + name + '/>';
  if (name === 'allocatedResources' && Array.isArray(value)) {
    return '<' + name + '>' + value.map((entry) => element('entry', entry)).join('') + '</' + name + '>';
  }
  if (name === 'tags' && Array.isArray(value)) {
    return '<tags>' + value.map((tag) => '<tag>' + escapeXml(String(tag)) + '</tag>').join('') + '</tags>';
  }
  if (Array.isArray(value)) return value.map((item) => element(name, item)).join('');
  if (typeof value !== 'object') return '<' + name + '>' + escapeXml(String(value)) + '</' + name + '>';
  const entries = Object.entries(value).filter((entry): entry is [string, YarnWebValue] => entry[1] !== undefined && entry[1] !== null);
  if (name === 'attributes') {
    const attributes = entries.map(([key, item]) =>
      '<attribute><key>' + escapeXml(key) + '</key><value>' + escapeXml(String(item)) + '</value></attribute>').join('');
    return '<attributes>' + attributes + '</attributes>';
  }
  const type = 'type' in value ? value.type : undefined;
  if ((name === 'schedulerInfo' || name === 'queue') && (type === 'capacityScheduler'
    || type === 'capacitySchedulerQueueInfo' || type === 'capacitySchedulerLeafQueueInfo')) {
    const children = entries.filter(([key]) => key !== 'type');
    return '<' + name + ' xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="' + type + '">'
      + children.map(([key, item]) => element(key, item)).join('') + '</' + name + '>';
  }
  if (entries.length === 0) return '<' + name + '/>';
  return '<' + name + '>' + entries.map(([key, item]) => element(key, item)).join('') + '</' + name + '>';
}

function escapeXml(value: string): string {
  return value.replace(/[^\u0009\u000a\u000d\u0020-\ud7ff\ue000-\ufffd\u{10000}-\u{10ffff}]/gu, '\ufffd')
    .replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;').replaceAll("'", '&apos;');
}
