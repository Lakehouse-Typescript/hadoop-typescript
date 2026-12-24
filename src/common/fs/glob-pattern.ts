import { IOException } from '../io/errors.js';

/** Hadoop POSIX glob syntax for one path component. */
export class GlobPattern {
  readonly #expression: RegExp;
  readonly hasWildcard: boolean;

  constructor(pattern: string) {
    let expression = '^';
    let inCharacterClass = false;
    let openGroups = 0;
    let hasWildcard = false;

    for (let index = 0; index < pattern.length; index += 1) {
      const character = pattern[index]!;
      switch (character) {
        case '\\': {
          index += 1;
          const escaped = pattern[index];
          if (escaped === undefined) throw new IOException(`Missing escaped character in glob pattern: ${pattern}`);
          expression += escapeRegularExpression(escaped);
          break;
        }
        case '.':
        case '$':
        case '(':
        case ')':
        case '|':
        case '+':
          expression += `\\${character}`;
          break;
        case '*':
          expression += '.*';
          hasWildcard = true;
          break;
        case '?':
          expression += '.';
          hasWildcard = true;
          break;
        case '{':
          if (inCharacterClass) expression += character;
          else {
            expression += '(?:';
            openGroups += 1;
            hasWildcard = true;
          }
          break;
        case ',':
          expression += openGroups > 0 && !inCharacterClass ? '|' : character;
          break;
        case '}':
          if (openGroups > 0 && !inCharacterClass) {
            expression += ')';
            openGroups -= 1;
          } else expression += character;
          break;
        case '[':
          if (inCharacterClass) throw new IOException(`Unclosed character class in glob pattern: ${pattern}`);
          inCharacterClass = true;
          hasWildcard = true;
          expression += character;
          break;
        case '^':
          expression += inCharacterClass ? character : `\\${character}`;
          break;
        case '!':
          expression += inCharacterClass && pattern[index - 1] === '[' ? '^' : character;
          break;
        case ']':
          inCharacterClass = false;
          expression += character;
          break;
        default:
          expression += character;
      }
    }

    if (inCharacterClass) throw new IOException(`Unclosed character class in glob pattern: ${pattern}`);
    if (openGroups > 0) throw new IOException(`Unclosed group in glob pattern: ${pattern}`);
    try {
      this.#expression = new RegExp(`${expression}$`, 's');
    } catch (error) {
      throw new IOException(`Invalid glob pattern: ${pattern}`, { cause: error });
    }
    this.hasWildcard = hasWildcard;
  }

  matches(value: string): boolean {
    return this.#expression.test(value);
  }
}

/** Expands brace groups that contain a path separator, such as `{a/b,c}/d`. */
export function expandGlobPattern(pattern: string): string[] {
  const group = findGroupWithSeparator(pattern);
  if (group === undefined) return [pattern];
  const prefix = pattern.slice(0, group.start);
  const suffix = pattern.slice(group.end + 1);
  return group.alternatives.flatMap((alternative) => expandGlobPattern(prefix + alternative + suffix));
}

interface GlobGroup {
  readonly start: number;
  readonly end: number;
  readonly alternatives: readonly string[];
}

function findGroupWithSeparator(pattern: string): GlobGroup | undefined {
  let depth = 0;
  let start = 0;
  let alternativeStart = 0;
  let alternatives: string[] = [];
  let hasSeparator = false;
  for (let index = 0; index < pattern.length; index += 1) {
    const character = pattern[index];
    if (character === '\\') index += 1;
    else if (character === '{') {
      if (depth === 0) {
        start = index;
        alternativeStart = index + 1;
        alternatives = [];
        hasSeparator = false;
      }
      depth += 1;
    } else if (depth === 0) continue;
    else if (character === '/') hasSeparator = true;
    else if (character === ',' && depth === 1) {
      alternatives.push(pattern.slice(alternativeStart, index));
      alternativeStart = index + 1;
    } else if (character === '}') {
      depth -= 1;
      if (depth > 0) continue;
      alternatives.push(pattern.slice(alternativeStart, index));
      if (hasSeparator) return { start, end: index, alternatives };
    }
  }
  return undefined;
}

export function unescapeGlobPattern(pattern: string): string {
  let value = '';
  for (let index = 0; index < pattern.length; index += 1) {
    const character = pattern[index]!;
    if (character === '\\' && index + 1 < pattern.length) index += 1;
    value += pattern[index]!;
  }
  return value;
}

function escapeRegularExpression(character: string): string {
  return /[\\^$.*+?()[\]{}|]/.test(character) ? `\\${character}` : character;
}
