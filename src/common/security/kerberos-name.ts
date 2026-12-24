import { IOException } from '../io/index.js';

export type HadoopUserNameMapper = (principal: string) => string;

export interface HadoopNameRuleConfiguration {
  getTrimmed(name: string, defaultValue: string): string;
}

interface NameRule {
  readonly components: number;
  readonly format: string;
  readonly match?: RegExp;
  readonly from?: RegExp;
  readonly replacement?: string;
  readonly lower: boolean;
}

/** Compiles Hadoop's auth_to_local rules for a known default Kerberos realm. */
export function createHadoopUserNameMapper(
  configuration: HadoopNameRuleConfiguration, secure: boolean, defaultRealm?: string,
): HadoopUserNameMapper {
  const configured = configuration.getTrimmed('hadoop.security.auth_to_local', '');
  const mechanism = configuration.getTrimmed('hadoop.security.auth_to_local.mechanism', 'hadoop').toLowerCase();
  if (mechanism !== 'hadoop' && mechanism !== 'mit') throw new RangeError(`Invalid Hadoop name rule mechanism: ${mechanism}`);
  const rules = parseRules(configured.length > 0 ? configured : secure ? 'DEFAULT' : 'RULE:[1:$1] RULE:[2:$1]');
  return (principal) => {
    if (principal.length === 0 || principal.includes('\0')) throw new IOException('Invalid Hadoop user name');
    const parsed = /^([^/@]+)(?:\/([^/@]+))?(?:@([^/@]+))?$/.exec(principal);
    if (parsed === null) throw new IOException('Invalid Kerberos user name');
    const [, name, instance, realm] = parsed;
    if (instance === undefined && realm === undefined) return name!;
    const parameters = [realm ?? '', name!, ...(instance === undefined ? [] : [instance])];
    for (const rule of rules) {
      let result: string | undefined;
      if (rule === 'DEFAULT') {
        if (realm !== undefined && realm === defaultRealm) result = name;
      } else if (rule.components === parameters.length - 1) {
        const base = rule.format.replace(/\$(\d+)/g, (_match, index: string) => {
          const value = parameters[Number(index)];
          if (value === undefined) throw new IOException('Invalid Hadoop name rule parameter');
          return value;
        });
        if (rule.match === undefined || rule.match.test(base)) {
          result = rule.from === undefined ? base : replaceRule(base, rule.from, rule.replacement ?? '');
        }
        if (result !== undefined && rule.lower) result = result.toLowerCase();
      }
      if (result !== undefined) {
        if (mechanism === 'hadoop' && (result.length === 0 || /[\/@]/.test(result))) {
          throw new IOException('Hadoop name rule produced a non-simple user name');
        }
        return result;
      }
    }
    if (mechanism === 'mit') return principal;
    throw new IOException(`No Hadoop name rule matched ${principal}`);
  };
}

function parseRules(input: string): readonly (NameRule | 'DEFAULT')[] {
  const rules: (NameRule | 'DEFAULT')[] = [];
  let remaining = input.trim();
  while (remaining.length > 0) {
    const rule = /^(DEFAULT|RULE:\[(\d+):([^\]]*)\](?:\(([^)]*)\))?(?:s\/([^/]*)\/([^/]*)\/(g)?)?)(?:\/?(L))?/.exec(remaining);
    if (rule === null) throw new RangeError(`Invalid Hadoop name rule: ${remaining}`);
    if (rule[1] === 'DEFAULT') {
      rules.push('DEFAULT');
    } else {
      const components = Number(rule[2]);
      if (components !== 1 && components !== 2) throw new RangeError('Hadoop name rules require one or two components');
      rules.push({
        components, format: rule[3]!, lower: rule[8] === 'L',
        ...(rule[4] === undefined ? {} : { match: compilePattern(rule[4], false, true) }),
        ...(rule[5] === undefined ? {} : { from: compilePattern(rule[5], rule[7] === 'g'), replacement: rule[6]! }),
      });
    }
    remaining = remaining.slice(rule[0].length).trimStart();
  }
  return rules;
}

function compilePattern(pattern: string, global = false, whole = false): RegExp {
  const insensitive = pattern.startsWith('(?i)');
  // Java allows a backslash before any punctuation; a Unicode-mode expression allows it before only some.
  const source = (insensitive ? pattern.slice(4) : pattern).replace(/\\([\s\S])/g, (escape, char: string) => (
    /[ -/:-@[-`{-~]/.test(char) ? `\\x${char.charCodeAt(0).toString(16)}` : escape
  ));
  return new RegExp(whole ? `^(?:${source})$` : source, `${global ? 'g' : ''}${insensitive ? 'i' : ''}u`);
}

function replaceRule(base: string, pattern: RegExp, replacement: string): string {
  return base.replace(pattern, (...args: unknown[]) => {
    const captures = args.slice(0, args.findIndex((value) => typeof value === 'number')) as string[];
    let result = '';
    for (let index = 0; index < replacement.length; index += 1) {
      const char = replacement[index]!;
      if (char === '\\') {
        if (++index >= replacement.length) throw new IOException('Invalid Hadoop name substitution');
        result += replacement[index];
      } else if (char === '$') {
        const match = /^\d+/.exec(replacement.slice(index + 1));
        if (match === null) throw new IOException('Invalid Hadoop name substitution');
        let number = Number(match[0][0]);
        let used = 1;
        while (used < match[0].length && number * 10 + Number(match[0][used]) < captures.length) {
          number = number * 10 + Number(match[0][used++]);
        }
        if (number >= captures.length) throw new IOException('Invalid Hadoop name substitution group');
        result += captures[number] ?? '';
        index += used;
      } else {
        result += char;
      }
    }
    return result;
  });
}
