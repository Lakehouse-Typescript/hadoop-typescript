import { ConfigurationError } from '../../common/config/index.js';
import type { YarnConfiguration } from '../../common/config/index.js';
import type { HadoopGroups } from '../../common/security/index.js';
import type { CapacitySchedulerQueue } from './capacity-scheduler-queues.js';
import { CapacitySchedulerQueueError, CapacitySchedulerQueues } from './capacity-scheduler-queues.js';
import { CapacitySchedulerJsonMappingRules } from './capacity-scheduler-json-mapping-rules.js';

export const CAPACITY_SCHEDULER_QUEUE_MAPPINGS = 'yarn.scheduler.capacity.queue-mappings';
export const CAPACITY_SCHEDULER_QUEUE_MAPPINGS_OVERRIDE_ENABLED =
  'yarn.scheduler.capacity.queue-mappings-override.enable';
export const CAPACITY_SCHEDULER_QUEUE_MAPPINGS_OVERRIDE_ENABLED_DEFAULT = false;
export const CAPACITY_SCHEDULER_APPLICATION_NAME_MAPPINGS = 'yarn.scheduler.queue-placement-rules.app-name';
export const CAPACITY_SCHEDULER_MAPPING_RULE_FORMAT = 'yarn.scheduler.capacity.mapping-rule-format';
export const CAPACITY_SCHEDULER_MAPPING_RULE_JSON = 'yarn.scheduler.capacity.mapping-rule-json';
export const CAPACITY_SCHEDULER_MAPPING_RULE_JSON_FILE = 'yarn.scheduler.capacity.mapping-rule-json-file';

const legacyMappingRuleFormat = 'legacy';
const jsonMappingRuleFormat = 'json';
const defaultQueueName = 'default';

type MappingRuleType = 'user' | 'group' | 'application';

interface QueueMappingRule {
  readonly type: MappingRuleType;
  readonly source: string;
  readonly target: string;
}

interface MappingContext {
  readonly user: string;
  readonly applicationName: string;
  readonly groups: readonly string[];
}

/** Resolves Hadoop's legacy CapacityScheduler queue mappings in declaration order. */
export class CapacitySchedulerQueueMappings {
  readonly #queues: CapacitySchedulerQueues;
  readonly #groups: HadoopGroups;
  readonly #jsonRules: CapacitySchedulerJsonMappingRules | undefined;
  readonly #userGroupRules: readonly QueueMappingRule[];
  readonly #applicationNameRules: readonly QueueMappingRule[];
  readonly #overrideSubmittedQueue: boolean;
  readonly #needsGroups: boolean;

  constructor(configuration: YarnConfiguration, queues: CapacitySchedulerQueues, groups: HadoopGroups) {
    this.#queues = queues;
    this.#groups = groups;

    const format = configuration.getTrimmed(CAPACITY_SCHEDULER_MAPPING_RULE_FORMAT, legacyMappingRuleFormat);
    if (format !== legacyMappingRuleFormat && format !== jsonMappingRuleFormat) {
      throw new ConfigurationError(
        `${CAPACITY_SCHEDULER_MAPPING_RULE_FORMAT} must be '${legacyMappingRuleFormat}' or '${jsonMappingRuleFormat}': ${format}`,
      );
    }
    if (format === jsonMappingRuleFormat) {
      this.#jsonRules = new CapacitySchedulerJsonMappingRules(
        configuration.get(CAPACITY_SCHEDULER_MAPPING_RULE_JSON, ''),
        configuration.get(CAPACITY_SCHEDULER_MAPPING_RULE_JSON_FILE, ''),
        queues,
      );
      this.#userGroupRules = [];
      this.#applicationNameRules = [];
      this.#needsGroups = this.#jsonRules.needsGroups;
    } else {
      this.#jsonRules = undefined;
      this.#userGroupRules = parseUserGroupRules(configuration.getTrimmedStrings(CAPACITY_SCHEDULER_QUEUE_MAPPINGS));
      this.#applicationNameRules = parseApplicationRules(
        configuration.getTrimmedStrings(CAPACITY_SCHEDULER_APPLICATION_NAME_MAPPINGS),
      );
      this.#needsGroups = [...this.#userGroupRules, ...this.#applicationNameRules]
        .some((rule) => rule.type === 'group' || /%primary_group|%secondary_group/.test(rule.target));
    }
    this.#overrideSubmittedQueue = configuration.getBoolean(
      CAPACITY_SCHEDULER_QUEUE_MAPPINGS_OVERRIDE_ENABLED,
      CAPACITY_SCHEDULER_QUEUE_MAPPINGS_OVERRIDE_ENABLED_DEFAULT,
    );
  }

  async resolve(
    submittedQueue: string | undefined,
    user: string,
    applicationName: string,
    now = Date.now(),
  ): Promise<CapacitySchedulerQueue> {
    const requestedQueue = submittedQueue?.trim() || defaultQueueName;
    if (requestedQueue !== defaultQueueName && !this.#overrideSubmittedQueue) {
      return this.#queues.resolveForPlacement(requestedQueue);
    }

    let groups: readonly string[] = [];
    if (this.#needsGroups) {
      try {
        groups = await this.#groups.getGroups(user);
      } catch {
        // Hadoop continues placement with unavailable group variables unset.
      }
    }
    const context: MappingContext = {
      user: cleanQueueName(user),
      applicationName,
      groups: groups.map(cleanQueueName),
    };

    if (this.#jsonRules !== undefined) {
      return this.#jsonRules.resolve({
        submittedQueue: requestedQueue,
        user: context.user,
        applicationName,
        groups: context.groups,
        rawGroups: groups,
      }, now) ?? this.#queues.resolveForPlacement(requestedQueue);
    }

    for (const rule of [...this.#userGroupRules, ...this.#applicationNameRules]) {
      if (!matches(rule, user, applicationName, groups)) continue;
      const targetPath = this.resolveTarget(rule.target, context);
      const target = this.#queues.getConfiguredQueue(targetPath)
        ?? this.#queues.createAutoCreatedLeafQueue(targetPath, true, now);
      if (target === undefined || target.isParent && !target.reservable) {
        return this.#queues.resolveForPlacement(defaultQueueName);
      }
      if (!target.running) {
        throw new CapacitySchedulerQueueError(`Applications cannot be submitted to stopped queue: ${target.path}`);
      }
      return target;
    }

    return this.#queues.resolveForPlacement(requestedQueue);
  }

  private resolveTarget(target: string, context: MappingContext): string {
    const parts: string[] = [];
    for (const part of target.split('.')) {
      let secondaryGroup = '';
      if (part.includes('%secondary_group')) {
        const parentPath = parts.join('.');
        secondaryGroup = context.groups.slice(1).find((group) => {
          const candidatePath = this.normalizePathRoot(
            parentPath.length === 0 ? group : `${parentPath}.${group}`,
          );
          return this.#queues.getConfiguredQueue(candidatePath) !== undefined;
        }) ?? '';
      }
      parts.push(part
        .replaceAll('%user', context.user)
        .replaceAll('%primary_group', context.groups[0] ?? '')
        .replaceAll('%secondary_group', secondaryGroup)
        .replaceAll('%application', context.applicationName));
    }
    return this.normalizePathRoot(parts.join('.'));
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

function parseUserGroupRules(values: readonly string[]): readonly QueueMappingRule[] {
  return values.filter((value) => value.length > 0).map((value) => {
    const parts = value.split(':').map((part) => part.trim());
    if (parts.length !== 3 || parts[1]!.length === 0 || parts[2]!.length === 0) {
      throw new ConfigurationError(`Invalid CapacityScheduler queue mapping: ${value}`);
    }
    const type = parts[0] === 'u' ? 'user' : parts[0] === 'g' ? 'group' : undefined;
    if (type === undefined) throw new ConfigurationError(`Unknown CapacityScheduler queue mapping type: ${parts[0]}`);
    return { type, source: parts[1]!, target: parts[2]! };
  });
}

function parseApplicationRules(values: readonly string[]): readonly QueueMappingRule[] {
  return values.filter((value) => value.length > 0).map((value) => {
    const parts = value.split(':').map((part) => part.trim());
    if (parts.length !== 2 || parts[0]!.length === 0 || parts[1]!.length === 0) {
      throw new ConfigurationError(`Invalid CapacityScheduler application-name mapping: ${value}`);
    }
    return { type: 'application', source: parts[0]!, target: parts[1]! };
  });
}

function matches(rule: QueueMappingRule, user: string, applicationName: string, groups: readonly string[]): boolean {
  if (rule.type === 'user') return rule.source === '%user' || rule.source === user;
  if (rule.type === 'group') return groups.includes(rule.source);
  return rule.source === '%application' || rule.source === applicationName;
}

function cleanQueueName(value: string): string {
  return value.replaceAll('.', '_dot_');
}
