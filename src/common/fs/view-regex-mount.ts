import { IllegalArgumentException } from './errors.js';

interface DestinationRewrite {
  readonly pattern: RegExp;
  readonly replacement: string;
}

interface RegexMountMatch {
  readonly source: string;
  readonly target: string;
}

/** A Hadoop ViewFS linkRegex entry and its destination rewrites. */
export class ViewFsRegexMount {
  readonly #pattern: RegExp;
  readonly #target: string;
  readonly #rewrites: readonly DestinationRewrite[];

  constructor(pattern: string, target: string, settings = '') {
    this.#pattern = compilePattern(pattern);
    this.#target = target;
    this.#rewrites = settings === '' ? [] : settings.split(';').map((setting) => {
      const parts = setting.split(':');
      if (parts.length !== 3 || parts[0]?.trim().toLowerCase() !== 'replaceresolveddstpath'
        || parts[1] === '' || parts[2] === '') {
        throw new IllegalArgumentException('Invalid ViewFS regex interceptor: ' + setting);
      }
      return { pattern: compilePattern(parts[1]!), replacement: parts[2]! };
    });
  }

  resolve(path: string, resolveLastComponent: boolean): RegexMountMatch | undefined {
    const candidate = resolveLastComponent ? path : path.slice(0, path.lastIndexOf('/'));
    const pattern = this.#pattern;
    pattern.lastIndex = 0;
    let match: RegExpExecArray | null;
    let source: string | undefined;
    let target = this.#target;
    while ((match = pattern.exec(candidate)) !== null) {
      source = candidate.slice(0, match.index + match[0].length);
      target = expandGroups(target, match);
      // Global JavaScript expressions do not advance after an empty match.
      if (match[0].length === 0) {
        const point = candidate.codePointAt(pattern.lastIndex);
        if (point === undefined) break;
        pattern.lastIndex += point > 0xffff ? 2 : 1;
      }
    }
    if (source === undefined) return undefined;
    for (const rewrite of this.#rewrites) {
      target = replaceJavaMatches(target, rewrite.pattern, rewrite.replacement);
    }
    return { source: source || '/', target };
  }
}

function compilePattern(input: string): RegExp {
  let pattern = input;
  let flags = 'gu';
  // Java permits a leading group of flags such as (?im).
  const leadingFlags = /^\(\?([ims]+)\)/.exec(pattern);
  if (leadingFlags !== null) {
    flags += [...new Set(leadingFlags[1]!)].join('');
    pattern = pattern.slice(leadingFlags[0].length);
  }
  pattern = pattern.replace(/\\Q([\s\S]*?)\\E/g, (_, literal: string) =>
    literal.replace(/[\\^$.*+?()[\]{}|]/g, '\\$&'));
  try {
    return new RegExp(pattern, flags);
  } catch (cause) {
    throw new IllegalArgumentException('Unsupported ViewFS regex: ' + input, { cause });
  }
}

function expandGroups(target: string, match: RegExpExecArray): string {
  return target.replace(/[$](?:[{](\w+)[}]|(\w+))/g, (token, braced: string | undefined, bare: string | undefined) => {
    const group = braced ?? bare!;
    if (/^\d+$/.test(group)) {
      const index = Number(group);
      return index < match.length ? match[index] ?? token : token;
    }
    if (match.groups === undefined || !(group in match.groups)) {
      throw new IllegalArgumentException('Unknown ViewFS regex group: ' + group);
    }
    return match.groups[group] ?? token;
  });
}

function replaceJavaMatches(value: string, pattern: RegExp, replacement: string): string {
  pattern.lastIndex = 0;
  return value.replace(pattern, (...args: unknown[]) => {
    const named = typeof args.at(-1) === 'object' ? args.pop() as Record<string, string | undefined> : undefined;
    args.pop(); // input
    args.pop(); // match offset
    const groups = args as (string | undefined)[];
    let result = '';
    for (let i = 0; i < replacement.length; i++) {
      const char = replacement[i]!;
      if (char === '\\') {
        if (++i >= replacement.length) throw new IllegalArgumentException('Invalid ViewFS regex replacement');
        result += replacement[i];
      } else if (char === '$') {
        if (replacement[i + 1] === '{') {
          const end = replacement.indexOf('}', i + 2);
          const name = end < 0 ? '' : replacement.slice(i + 2, end);
          if (name === '' || named === undefined || !(name in named)) {
            throw new IllegalArgumentException('Unknown ViewFS replacement group: ' + name);
          }
          result += named[name] ?? '';
          i = end;
        } else {
          let index = Number(replacement[++i]);
          if (!/^\d$/.test(replacement[i] ?? '') || index >= groups.length) {
            throw new IllegalArgumentException('Invalid ViewFS regex replacement group');
          }
          while (i + 1 < replacement.length && /^\d$/.test(replacement[i + 1]!)
            && index * 10 + Number(replacement[i + 1]) < groups.length) {
            index = index * 10 + Number(replacement[++i]);
          }
          result += groups[index] ?? '';
        }
      } else {
        result += char;
      }
    }
    return result;
  });
}
