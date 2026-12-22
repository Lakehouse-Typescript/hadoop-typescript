import { IllegalArgumentException } from './errors.js';

const permissionMask = 0o7777;

export enum FsAction {
  NONE = 0,
  EXECUTE = 1,
  WRITE = 2,
  WRITE_EXECUTE = 3,
  READ = 4,
  READ_EXECUTE = 5,
  READ_WRITE = 6,
  ALL = 7,
}

export function isFsAction(value: number): value is FsAction {
  return Number.isInteger(value) && value >= FsAction.NONE && value <= FsAction.ALL;
}

export class FsPermission {
  readonly #mode: number;
  readonly #unmaskedMode: number | undefined;

  constructor(mode: number | bigint | string, unmaskedMode?: number | bigint | string) {
    this.#mode = parseMode(mode);
    this.#unmaskedMode = unmaskedMode === undefined ? undefined : parseMode(unmaskedMode);
  }

  static getDefault(): FsPermission {
    return new FsPermission(0o777);
  }

  static getDirDefault(): FsPermission {
    return new FsPermission(0o777);
  }

  static getFileDefault(): FsPermission {
    return new FsPermission(0o666);
  }

  static getUMask(configuration?: { get(name: string): string | undefined }): FsPermission {
    const value = configuration?.get('fs.permissions.umask-mode') ?? '022';
    return new FsPermission(parseUmask(value));
  }

  static valueOf(value: string): FsPermission {
    if (value.length !== 9 && value.length !== 10) {
      throw new IllegalArgumentException(`Invalid symbolic permission: ${value}`);
    }
    const offset = value.length === 10 ? 1 : 0;
    let mode = 0;
    const positions = ['r', 'w', 'x', 'r', 'w', 'x', 'r', 'w', 'x'];
    for (let index = 0; index < positions.length; index += 1) {
      const character = value[index + offset];
      if (character === positions[index]
        || ((index === 2 || index === 5) && character === 's')
        || (index === 8 && character === 't')) {
        mode |= 1 << (8 - index);
      }
    }
    const otherExecute = value[offset + 8];
    if (otherExecute === 't' || otherExecute === 'T') mode |= 0o1000;
    return new FsPermission(mode);
  }

  toShort(): number {
    return this.#mode;
  }

  getUnmasked(): FsPermission | undefined {
    return this.#unmaskedMode === undefined ? undefined : new FsPermission(this.#unmaskedMode);
  }

  applyUMask(umask: FsPermission): FsPermission {
    return new FsPermission(this.#mode & ~(umask.#mode & 0o777), this.#unmaskedMode ?? this.#mode);
  }

  toString(): string {
    const parts: string[] = [];
    const symbols = [
      [0o400, 'r'], [0o200, 'w'], [0o100, 'x'],
      [0o040, 'r'], [0o020, 'w'], [0o010, 'x'],
      [0o004, 'r'], [0o002, 'w'], [0o001, 'x'],
    ] as const;
    for (const [bit, symbol] of symbols) parts.push((this.#mode & bit) === 0 ? '-' : symbol);
    if ((this.#mode & 0o1000) !== 0) {
      parts[8] = (this.#mode & 0o001) === 0 ? 'T' : 't';
    }
    return parts.join('');
  }
}

function parseMode(value: number | bigint | string): number {
  let mode: number;
  if (typeof value === 'bigint') {
    if (value < 0n || value > BigInt(permissionMask)) {
      throw new IllegalArgumentException(`Permission mode is outside 0000-7777: ${value}`);
    }
    mode = Number(value);
  } else if (typeof value === 'number') {
    mode = value;
  } else {
    if (!/^\s*[0-7]{1,4}\s*$/.test(value)) {
      throw new IllegalArgumentException(`Invalid octal permission: ${value}`);
    }
    mode = Number.parseInt(value.trim(), 8);
  }
  if (!Number.isInteger(mode) || mode < 0 || mode > permissionMask) {
    throw new IllegalArgumentException(`Permission mode is outside 0000-7777: ${mode}`);
  }
  return mode;
}

function parseUmask(value: string): number {
  if (/^\s*[+]?(?:0*)[0-7]{3}\s*$/.test(value)) {
    return Number.parseInt(value.trim().replace(/^\+/, ''), 8);
  }

  let mode = 0;
  const parts = value.matchAll(/\s*([ugoa]*)([+=-])([rwx]*)(?:,|\s|$)/g);
  let matched = '';
  for (const match of parts) {
    matched += match[0];
    const classes = match[1] ?? '';
    const operation = match[2];
    const permissions = match[3] ?? '';
    const selected = classes.length === 0 || classes.includes('a')
      ? ['u', 'g', 'o']
      : [...new Set([...classes])];
    const bits = Number((permissions.includes('r') ? 4 : 0)
      | (permissions.includes('w') ? 2 : 0)
      | (permissions.includes('x') ? 1 : 0));

    for (const selectedClass of selected) {
      const shift = selectedClass === 'u' ? 6 : selectedClass === 'g' ? 3 : 0;
      const classMask = 7 << shift;
      const shiftedBits = bits << shift;
      if (operation === '=') mode = (mode & ~classMask) | shiftedBits;
      else if (operation === '+') mode |= shiftedBits;
      else mode &= ~shiftedBits;
    }
  }
  if (matched.length === 0 || matched.replace(/[\s,]/g, '') !== value.replace(/[\s,]/g, '')) {
    throw new IllegalArgumentException(`Invalid octal or symbolic umask: ${value}`);
  }
  return (~mode) & 0o777;
}
