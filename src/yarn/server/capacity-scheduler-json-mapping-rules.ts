import { readFileSync } from 'node:fs';
import { ConfigurationError } from '../../common/config/index.js';
import type { CapacitySchedulerQueue } from './capacity-scheduler-queues.js';
import { CapacitySchedulerQueueError, CapacitySchedulerQueues } from './capacity-scheduler-queues.js';

const defaultQueuePath = 'root.default';
const variablePattern = /%(?:user|primary_group|secondary_group|application|specified|default)/g;

type MappingRuleType = 'user' | 'group' | 'application';
type MappingRulePolicy =
  | 'specified'
  | 'reject'
  | 'defaultQueue'
  | 'user'
  | 'primaryGroup'
  | 'secondaryGroup'
  | 'primaryGroupUser'
  | 'secondaryGroupUser'
  | 'applicationName'
  | 'setDefaultQueue'
  | 'custom';
type MappingFallback = 'skip' | 'reject' | 'placeDefault';

interface JsonMappingRule {
  readonly type: MappingRuleType;
  readonly matches: string;
  readonly policy: MappingRulePolicy;
  readonly parentQueue: string | undefined;
  readonly fallbackResult: MappingFallback;
  readonly create: boolean;
  readonly value: string | undefined;
  readonly customPlacement: string | undefined;
}

export interface CapacitySchedulerJsonMappingContext {
  readonly submittedQueue: string;
  readonly user: string;
  readonly applicationName: string;
  readonly groups: readonly string[];
  readonly rawGroups: readonly string[];
}

export class CapacitySchedulerJsonMappingRules {
  readonly #queues: CapacitySchedulerQueues;
  readonly #rules: readonly JsonMappingRule[];
  readonly needsGroups: boolean;

  constructor(inlineJson: string, jsonFile: string, queues: CapacitySchedulerQueues) {
    this.#queues = queues;
    this.#rules = parseRules(inlineJson, jsonFile);
    this.needsGroups = this.#rules.some((rule) => (
      rule.type === 'group'
      || rule.policy === 'primaryGroup'
      || rule.policy === 'secondaryGroup'
      || rule.policy === 'primaryGroupUser'
      || rule.policy === 'secondaryGroupUser'
      || containsGroupVariable(rule.matches)
      || containsGroupVariable(rule.parentQueue ?? '')
      || containsGroupVariable(rule.value ?? '')
      || containsGroupVariable(rule.customPlacement ?? '')
    ));
  }

  resolve(context: CapacitySchedulerJsonMappingContext, now = Date.now()): CapacitySchedulerQueue | undefined {
    let defaultQueue = defaultQueuePath;
    for (const rule of this.#rules) {
      if (!this.matches(rule, context, defaultQueue)) continue;
      if (rule.policy === 'setDefaultQueue') {
        defaultQueue = this.replaceVariables(rule.value!, context, defaultQueue);
        continue;
      }
      if (rule.policy === 'reject') {
        throw new CapacitySchedulerQueueError('Application submission was rejected by a CapacityScheduler mapping rule');
      }

      const targetPattern = this.getTargetPattern(rule);
      const target = this.resolveQueuePath(targetPattern, context, defaultQueue);
      const allowCreate = rule.policy !== 'defaultQueue' && rule.create;
      const queue = target === undefined
        ? undefined
        : this.#queues.getConfiguredQueue(target)
          ?? this.#queues.createAutoCreatedQueuePath(target, allowCreate, now);
      if (queue !== undefined && (!queue.isParent || queue.reservable)) {
        if (!queue.running) {
          throw new CapacitySchedulerQueueError(`Applications cannot be submitted to stopped queue: ${queue.path}`);
        }
        return queue;
      }

      if (rule.fallbackResult === 'reject') {
        throw new CapacitySchedulerQueueError('Application submission was rejected by a CapacityScheduler mapping rule');
      }
      if (rule.fallbackResult === 'placeDefault') return this.#queues.resolveForPlacement(defaultQueue);
    }
    return undefined;
  }

  private matches(
    rule: JsonMappingRule,
    context: CapacitySchedulerJsonMappingContext,
    defaultQueue: string,
  ): boolean {
    if (rule.type === 'user' && rule.matches === '*') return true;
    const expected = this.replaceVariables(rule.matches, context, defaultQueue);
    if (rule.type === 'user') return expected === context.user;
    if (rule.type === 'application') return expected === context.applicationName;
    return context.rawGroups.includes(expected)
      || context.groups.includes(expected)
      || context.rawGroups.includes(rule.matches);
  }

  private getTargetPattern(rule: JsonMappingRule): string {
    const parent = rule.parentQueue === undefined ? '' : `${rule.parentQueue}.`;
    switch (rule.policy) {
      case 'specified':
        return '%specified';
      case 'defaultQueue':
        return '%default';
      case 'user':
        return `${parent}%user`;
      case 'applicationName':
        return `${parent}%application`;
      case 'primaryGroup':
        return `${parent}%primary_group`;
      case 'secondaryGroup':
        return `${parent}%secondary_group`;
      case 'primaryGroupUser':
        return `${parent}%primary_group.%user`;
      case 'secondaryGroupUser':
        return `${parent}%secondary_group.%user`;
      case 'custom':
        return rule.customPlacement!;
      case 'setDefaultQueue':
      case 'reject':
        return '';
    }
  }

  private resolveQueuePath(
    pattern: string,
    context: CapacitySchedulerJsonMappingContext,
    defaultQueue: string,
  ): string | undefined {
    const parts: string[] = [];
    for (const part of pattern.split('.')) {
      let secondaryGroup: string | undefined;
      if (part.includes('%secondary_group')) {
        secondaryGroup = this.findSecondaryGroup(parts, context.groups);
      }
      const replacementContext = { ...context, secondaryGroup: secondaryGroup ?? '', defaultQueue };
      parts.push(part.replace(variablePattern, (variable) => {
        if (variable === '%secondary_group') return replacementContext.secondaryGroup;
        return this.getVariable(variable, replacementContext);
      }));
    }
    const path = this.normalizePathRoot(parts.join('.'));
    return path.split('.').some((part) => part.length === 0) ? undefined : path;
  }

  private findSecondaryGroup(
    parentParts: readonly string[],
    groups: readonly string[],
  ): string | undefined {
    const parentPath = parentParts.join('.');
    for (const group of groups.slice(1)) {
      const candidate = this.normalizePathRoot(parentPath.length === 0 ? group : `${parentPath}.${group}`);
      if (this.#queues.getConfiguredQueue(candidate) !== undefined) return group;
    }
    return undefined;
  }

  private replaceVariables(
    value: string,
    context: CapacitySchedulerJsonMappingContext,
    defaultQueue: string,
  ): string {
    const replacementContext = {
      ...context,
      secondaryGroup: this.findSecondaryGroup([], context.groups) ?? '',
      defaultQueue,
    };
    return value.replace(variablePattern, (variable) => this.getVariable(variable, replacementContext));
  }

  private getVariable(
    variable: string,
    context: CapacitySchedulerJsonMappingContext & { readonly secondaryGroup: string; readonly defaultQueue: string },
  ): string {
    switch (variable) {
      case '%user':
        return cleanQueueName(context.user);
      case '%primary_group':
        return cleanQueueName(context.groups[0] ?? '');
      case '%secondary_group':
        return cleanQueueName(context.secondaryGroup);
      case '%application':
        return context.applicationName;
      case '%specified':
        return context.submittedQueue === 'default' ? '' : context.submittedQueue;
      case '%default':
        return context.defaultQueue;
    }
    return variable;
  }

  private normalizePathRoot(queuePath: string): string {
    const separator = queuePath.indexOf('.');
    if (separator < 0) return queuePath;
    const firstQueue = this.#queues.getConfiguredQueue(queuePath.slice(0, separator));
    return firstQueue === undefined
      ? queuePath
      : `${firstQueue.path}${queuePath.slice(separator)}`;
  }
}

function parseRules(inlineJson: string, jsonFile: string): readonly JsonMappingRule[] {
  let source: string | undefined;
  if (inlineJson.length > 0) {
    source = inlineJson;
  } else if (jsonFile.length > 0) {
    try {
      source = readFileSync(jsonFile.trim(), 'utf8');
    } catch (error) {
      throw new ConfigurationError(`Unable to read CapacityScheduler mapping rules from '${jsonFile.trim()}'`, {
        cause: error,
      });
    }
  }
  if (source === undefined) return [];

  let parsed: unknown;
  try {
    parsed = JSON.parse(source) as unknown;
  } catch (error) {
    throw new ConfigurationError('Invalid JSON in CapacityScheduler mapping rules', { cause: error });
  }
  if (!isRecord(parsed) || !Array.isArray(parsed.rules)) {
    throw new ConfigurationError('CapacityScheduler mapping rules must be an object with a rules array');
  }
  return parsed.rules.map((value, index) => parseRule(value, index));
}

function parseRule(value: unknown, index: number): JsonMappingRule {
  if (!isRecord(value)) throw invalidRule(index, 'rule must be an object');
  const type = enumValue(value.type, ['user', 'group', 'application'] as const, index, 'type');
  const policy = enumValue(value.policy, [
    'specified',
    'reject',
    'defaultQueue',
    'user',
    'primaryGroup',
    'secondaryGroup',
    'primaryGroupUser',
    'secondaryGroupUser',
    'applicationName',
    'setDefaultQueue',
    'custom',
  ] as const, index, 'policy');
  if (typeof value.matches !== 'string' || value.matches.length === 0) {
    throw invalidRule(index, 'matches must be a non-empty string');
  }
  if (type === 'group' && value.matches === '*') {
    throw invalidRule(index, "matches cannot be '*' for group rules");
  }
  const parentQueue = optionalString(value.parentQueue, index, 'parentQueue');
  const valueField = optionalString(value.value, index, 'value');
  const customPlacement = optionalString(value.customPlacement, index, 'customPlacement');
  const fallbackResult = value.fallbackResult === undefined || value.fallbackResult === null
    ? 'skip'
    : enumValue(value.fallbackResult, ['skip', 'reject', 'placeDefault'] as const, index, 'fallbackResult');
  let create = true;
  if (value.create !== undefined && value.create !== null) {
    if (typeof value.create !== 'boolean') throw invalidRule(index, 'create must be a boolean');
    create = value.create;
  }

  if (policy === 'custom' && customPlacement === undefined) {
    throw invalidRule(index, 'customPlacement is required for custom policy');
  }
  if (policy === 'setDefaultQueue' && valueField === undefined) {
    throw invalidRule(index, 'value is required for setDefaultQueue policy');
  }

  return {
    type,
    matches: value.matches,
    policy,
    parentQueue,
    fallbackResult,
    create,
    value: valueField,
    customPlacement,
  };
}

function enumValue<const T extends readonly string[]>(
  value: unknown,
  values: T,
  index: number,
  field: string,
): T[number] {
  if (typeof value !== 'string' || !values.includes(value)) {
    throw invalidRule(index, `${field} must be one of ${values.map((item) => `'${item}'`).join(', ')}`);
  }
  return value as T[number];
}

function optionalString(value: unknown, index: number, field: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw invalidRule(index, `${field} must be a string`);
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function invalidRule(index: number, reason: string): ConfigurationError {
  return new ConfigurationError(`Invalid CapacityScheduler JSON mapping rule at index ${index}: ${reason}`);
}

function containsGroupVariable(value: string): boolean {
  return value.includes('%primary_group') || value.includes('%secondary_group');
}

function cleanQueueName(value: string): string {
  return value.replaceAll('.', '_dot_');
}
