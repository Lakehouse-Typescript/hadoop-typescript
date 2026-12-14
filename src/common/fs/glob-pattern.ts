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
