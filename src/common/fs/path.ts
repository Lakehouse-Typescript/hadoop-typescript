const schemePattern = /^[A-Za-z][A-Za-z0-9+.-]*$/;
const windowsDrivePattern = /^\/?[A-Za-z]:/;
const isWindows = process.platform === 'win32';

export class HadoopUri {
  readonly scheme: string | undefined;
  readonly authority: string | undefined;
  readonly path: string;
  readonly query: string | undefined;
  readonly fragment: string | undefined;
  // "file:///x" has no authority, but keeps its slashes in string form, as in java.net.URI.
  readonly #hasEmptyAuthority: boolean;

  constructor(
    scheme: string | undefined,
    authority: string | undefined,
    path: string,
    query?: string,
    fragment?: string,
  ) {
    this.scheme = scheme;
    this.authority = authority === '' ? undefined : authority;
    this.#hasEmptyAuthority = authority === '';
    this.path = path;
    this.query = query;
    this.fragment = fragment;
  }

  getRawPath(): string {
    return encodeUriPath(this.path);
  }

  toString(): string {
    let value = '';
    if (this.scheme !== undefined) value += `${this.scheme}:`;
    if (this.authority !== undefined) value += `//${encodeAuthority(this.authority)}`;
    else if (this.#hasEmptyAuthority) value += '//';
    value += encodeUriPath(this.path);
    if (this.query !== undefined) value += `?${encodeUriComponent(this.query)}`;
    if (this.fragment !== undefined) value += `#${encodeUriComponent(this.fragment)}`;
    return value;
  }

  equals(other: HadoopUri): boolean {
    return this.scheme?.toLowerCase() === other.scheme?.toLowerCase()
      && this.authority === other.authority
      && this.path === other.path
      && this.query === other.query
      && this.fragment === other.fragment;
  }
}

export class Path {
  private readonly uri: HadoopUri;

  constructor(path: string | URL | HadoopUri | Path);
  constructor(scheme: string | null, authority: string | null, path: string);
  constructor(parent: string | Path, child: string | Path);
  constructor(
    pathOrParent: string | URL | HadoopUri | Path | null,
    authorityOrChild?: string | Path | null,
    componentPath?: string,
  ) {
    if (arguments.length === 3) {
      if (componentPath === undefined) {
        throw new TypeError('Path component must not be null');
      }
      this.uri = this.fromComponents(
        pathOrParent as string | null,
        authorityOrChild as string | null,
        componentPath,
      );
      return;
    }

    if (arguments.length === 2) {
      if (pathOrParent === null || authorityOrChild === undefined || authorityOrChild === null) {
        throw new TypeError('Parent and child paths must not be null');
      }
      const parent = pathOrParent instanceof Path ? pathOrParent : new Path(pathOrParent);
      const child = authorityOrChild instanceof Path ? authorityOrChild : new Path(authorityOrChild);
      this.uri = resolveChild(parent.uri, child.uri);
      return;
    }

    if (pathOrParent === null || pathOrParent === undefined) {
      throw new TypeError('Path must not be null');
    }
    if (pathOrParent instanceof Path) {
      this.uri = pathOrParent.uri;
    } else if (pathOrParent instanceof HadoopUri) {
      const normalizedPath = normalizePath(pathOrParent.scheme, pathOrParent.path);
      this.uri = normalizedPath === pathOrParent.path
        ? pathOrParent
        : new HadoopUri(
          pathOrParent.scheme,
          pathOrParent.authority,
          normalizedPath,
          pathOrParent.query,
          pathOrParent.fragment,
        );
    } else if (pathOrParent instanceof URL) {
      this.uri = uriFromUrl(pathOrParent);
    } else {
      this.uri = this.fromString(pathOrParent);
    }
  }

  static fromUri(uri: string | URL | HadoopUri): Path {
    if (typeof uri === 'string') return new Path(parseUriString(uri));
    return new Path(uri);
  }

  static getPathWithoutSchemeAndAuthority(path: Path): Path {
    const uri = path.toUri();
    return path.isUriPathAbsolute()
      ? new Path(null, null, uri.path)
      : new Path(path);
  }

  static mergePaths(path1: Path, path2: Path): Path {
    const path = path2.toUri().path;
    const child = path.slice(startPositionWithoutWindowsDrive(path));
    return new Path(
      path1.toUri().scheme ?? null,
      path1.toUri().authority ?? null,
      path1.toUri().path + child,
    );
  }

  static isWindowsAbsolutePath(path: string, _slashed: boolean): boolean {
    if (!isWindows) return false;
    const start = startPositionWithoutWindowsDrive(path);
    return start > 0
      && path.length > start
      && (path[start] === '/' || path[start] === '\\');
  }

  toUri(): HadoopUri {
    return this.uri;
  }

  isAbsolute(): boolean {
    const path = this.uri.path;
    const start = startPositionWithoutWindowsDrive(path);
    return path.startsWith('/', start);
  }

  isUriPathAbsolute(): boolean {
    return this.isAbsolute();
  }

  isAbsoluteAndSchemeAuthorityNull(): boolean {
    return this.isAbsolute()
      && this.uri.scheme === undefined
      && this.uri.authority === undefined;
  }

  isRoot(): boolean {
    return this.getParent() === undefined;
  }

  getName(): string {
    const path = this.uri.path;
    return path.slice(path.lastIndexOf('/') + 1);
  }

  getParent(): Path | undefined {
    const path = this.uri.path;
    const lastSlash = path.lastIndexOf('/');
    const start = startPositionWithoutWindowsDrive(path);
    if (path.length === start || (lastSlash === start && path.length === start + 1)) {
      return undefined;
    }
    const parent = lastSlash === -1
      ? '.'
      : path.slice(0, lastSlash === start ? start + 1 : lastSlash);
    return new Path(this.uri.scheme ?? null, this.uri.authority ?? null, parent);
  }

  getOptionalParentPath(): Path | undefined {
    return this.getParent();
  }

  suffix(suffix: string): Path {
    const parent = this.getParent();
    if (parent === undefined) return new Path('/', this.getName() + suffix);
    return new Path(parent, this.getName() + suffix);
  }

  depth(): number {
    const path = this.uri.path;
    let slash = path.length === 1 && path[0] === '/' ? -1 : 0;
    let depth = 0;
    while (slash !== -1) {
      depth += 1;
      slash = path.indexOf('/', slash + 1);
    }
    return depth;
  }

  makeQualified(defaultUri: HadoopUri | URL | string, workingDirectory: Path): Path {
    const defaultValue = typeof defaultUri === 'string'
      ? parseUriString(defaultUri)
      : defaultUri instanceof URL
        ? uriFromUrl(defaultUri)
        : defaultUri;
    const path = this.isAbsolute() ? this : new Path(workingDirectory, this);
    const uri = path.toUri();
    if (uri.scheme !== undefined
      && (uri.authority !== undefined || defaultValue.authority === undefined)) {
      return path;
    }

    const scheme = uri.scheme ?? defaultValue.scheme;
    const authority = uri.authority ?? defaultValue.authority ?? '';
    return new Path(new HadoopUri(
      scheme,
      authority,
      normalizePath(scheme, uri.path),
      undefined,
      uri.fragment,
    ));
  }

  equals(other: unknown): boolean {
    return other instanceof Path && this.uri.equals(other.uri);
  }

  compareTo(other: Path): number {
    return compareComponents(this.uri.scheme?.toLowerCase(), other.uri.scheme?.toLowerCase())
      || compareComponents(this.uri.authority, other.uri.authority)
      || compareComponents(this.uri.path, other.uri.path)
      || compareComponents(this.uri.query, other.uri.query)
      || compareComponents(this.uri.fragment, other.uri.fragment);
  }

  toString(): string {
    let value = '';
    if (this.uri.scheme !== undefined) value += `${this.uri.scheme}:`;
    if (this.uri.authority !== undefined) value += `//${this.uri.authority}`;
    let path = this.uri.path;
    if (path.startsWith('/')
      && hasWindowsDrive(path)
      && this.uri.scheme === undefined
      && this.uri.authority === undefined) {
      path = path.slice(1);
    }
    value += path;
    if (this.uri.fragment !== undefined) value += `#${this.uri.fragment}`;
    return value;
  }

  private fromString(input: string): HadoopUri {
    if (input.length === 0) throw new TypeError('Can not create a Path from an empty string');
    let pathString = input;
    if (hasWindowsDrive(pathString) && pathString[0] !== '/') pathString = `/${pathString}`;

    let scheme: string | undefined;
    let authority: string | undefined;
    let start = 0;
    const colon = pathString.indexOf(':');
    const slash = pathString.indexOf('/');
    if (colon !== -1 && (slash === -1 || colon < slash)) {
      scheme = pathString.slice(0, colon);
      if (!schemePattern.test(scheme)) throw new TypeError(`Invalid URI scheme: ${scheme}`);
      start = colon + 1;
    }
    if (pathString.startsWith('//', start) && pathString.length - start > 2) {
      const nextSlash = pathString.indexOf('/', start + 2);
      const authorityEnd = nextSlash > 0 ? nextSlash : pathString.length;
      authority = pathString.slice(start + 2, authorityEnd);
      start = authorityEnd;
    }
    return new HadoopUri(scheme, authority, normalizePath(scheme, pathString.slice(start)));
  }

  private fromComponents(
    scheme: string | null,
    authority: string | null,
    path: string,
  ): HadoopUri {
    if (path.length === 0) throw new TypeError('Can not create a Path from an empty string');
    let normalizedInput = path;
    if (hasWindowsDrive(normalizedInput) && normalizedInput[0] !== '/') {
      normalizedInput = `/${normalizedInput}`;
    }
    if (!isWindows && normalizedInput[0] !== '/') normalizedInput = `./${normalizedInput}`;
    const normalizedScheme = scheme ?? undefined;
    if (normalizedScheme !== undefined && !schemePattern.test(normalizedScheme)) {
      throw new TypeError(`Invalid URI scheme: ${normalizedScheme}`);
    }
    let normalizedPath = normalizePath(normalizedScheme, normalizedInput);
    if (normalizedScheme?.toLowerCase() === 'file'
      && /^[A-Za-z]:/.test(normalizedPath)) {
      normalizedPath = `/${normalizedPath.replaceAll('\\', '/')}`;
    }
    return new HadoopUri(normalizedScheme, authority ?? undefined, normalizedPath);
  }
}

function resolveChild(parent: HadoopUri, child: HadoopUri): HadoopUri {
  if (child.scheme !== undefined) return child;
  if (child.authority !== undefined) {
    return new HadoopUri(parent.scheme, child.authority, normalizePath(parent.scheme, child.path), child.query, child.fragment);
  }

  let parentPath = parent.path;
  if (parentPath.length === 0 && parent.authority !== undefined) parentPath = '/';
  else if (parentPath !== '/' && parentPath.length > 0) parentPath += '/';
  const path = child.path.startsWith('/') ? child.path : parentPath + child.path;
  return new HadoopUri(parent.scheme, parent.authority, normalizePath(parent.scheme, path), child.query, child.fragment);
}

/** Orders a missing URI component first, as java.net.URI does. */
function compareComponents(left: string | undefined, right: string | undefined): number {
  if (left === right) return 0;
  if (left === undefined) return -1;
  if (right === undefined) return 1;
  return left < right ? -1 : 1;
}

function normalizePath(scheme: string | undefined, input: string): string {
  let path = input.replace(/\/{2,}/g, '/');
  if (isWindows && (hasWindowsDrive(path) || scheme === undefined || scheme === '' || scheme.toLowerCase() === 'file')) {
    path = path.replaceAll('\\', '/');
  }
  const minimumLength = startPositionWithoutWindowsDrive(path) + 1;
  if (path.length > minimumLength && path.endsWith('/')) path = path.slice(0, -1);

  const absolute = path.startsWith('/');
  const segments: string[] = [];
  for (const segment of path.split('/')) {
    if (segment === '' || segment === '.') continue;
    if (segment === '..') {
      const last = segments.at(-1);
      if (last !== undefined && last !== '..') segments.pop();
      else if (!absolute) segments.push('..');
    } else {
      segments.push(segment);
    }
  }
  let normalized = `${absolute ? '/' : ''}${segments.join('/')}`;
  if (normalized === '' && absolute) normalized = '/';
  if (normalized === '' && input === '..') normalized = '..';
  if (scheme === undefined && !absolute && /^[^/]+:/.test(normalized)) {
    normalized = `./${normalized}`;
  }

  if (scheme?.toLowerCase() === 'file' && /^[A-Za-z]:/.test(normalized)) {
    normalized = `/${normalized.replaceAll('\\', '/')}`;
  }
  return normalized;
}

function parseUriString(value: string): HadoopUri {
  const hash = value.indexOf('#');
  const fragment = hash === -1 ? undefined : decodeUriComponent(value.slice(hash + 1));
  const withoutFragment = hash === -1 ? value : value.slice(0, hash);
  const queryIndex = withoutFragment.indexOf('?');
  const query = queryIndex === -1 ? undefined : decodeUriComponent(withoutFragment.slice(queryIndex + 1));
  const withoutQuery = queryIndex === -1 ? withoutFragment : withoutFragment.slice(0, queryIndex);

  let scheme: string | undefined;
  let authority: string | undefined;
  let start = 0;
  const colon = withoutQuery.indexOf(':');
  const slash = withoutQuery.indexOf('/');
  if (colon !== -1 && (slash === -1 || colon < slash)) {
    scheme = withoutQuery.slice(0, colon);
    if (!schemePattern.test(scheme)) throw new TypeError(`Invalid URI scheme: ${scheme}`);
    start = colon + 1;
  }
  if (withoutQuery.startsWith('//', start) && withoutQuery.length - start > 2) {
    const nextSlash = withoutQuery.indexOf('/', start + 2);
    const authorityEnd = nextSlash > 0 ? nextSlash : withoutQuery.length;
    authority = decodeUriComponent(withoutQuery.slice(start + 2, authorityEnd));
    start = authorityEnd;
  }
  const path = decodeUriComponent(withoutQuery.slice(start));
  return new HadoopUri(scheme, authority, normalizePath(scheme, path), query, fragment);
}

function uriFromUrl(url: URL): HadoopUri {
  const scheme = url.protocol.endsWith(':') ? url.protocol.slice(0, -1) : url.protocol;
  const hasAuthority = url.href.slice(scheme.length + 1).startsWith('//');
  const authority = hasAuthority
    ? `${url.username.length === 0 ? '' : `${url.username}${url.password.length === 0 ? '' : `:${url.password}`}@`}${url.host}`
    : undefined;
  return new HadoopUri(
    scheme,
    authority,
    normalizePath(scheme, decodeUriComponent(url.pathname)),
    url.search.length === 0 ? undefined : decodeUriComponent(url.search.slice(1)),
    url.hash.length === 0 ? undefined : decodeUriComponent(url.hash.slice(1)),
  );
}

function decodeUriComponent(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch (error) {
    throw new TypeError(`Invalid escaped URI component: ${value}`, { cause: error });
  }
}

function encodeUriPath(value: string): string {
  return encodeUriComponent(value)
    .replaceAll('%2F', '/')
    .replaceAll('%3A', ':')
    .replaceAll('%40', '@')
    .replaceAll('%21', '!')
    .replaceAll('%24', '$')
    .replaceAll('%26', '&')
    .replaceAll('%27', "'")
    .replaceAll('%28', '(')
    .replaceAll('%29', ')')
    .replaceAll('%2A', '*')
    .replaceAll('%2B', '+')
    .replaceAll('%2C', ',')
    .replaceAll('%3B', ';')
    .replaceAll('%3D', '=');
}

function encodeAuthority(value: string): string {
  return encodeUriComponent(value)
    .replaceAll('%3A', ':')
    .replaceAll('%40', '@')
    .replaceAll('%5B', '[')
    .replaceAll('%5D', ']')
    .replaceAll('%21', '!')
    .replaceAll('%24', '$')
    .replaceAll('%26', '&')
    .replaceAll('%27', "'")
    .replaceAll('%28', '(')
    .replaceAll('%29', ')')
    .replaceAll('%2A', '*')
    .replaceAll('%2B', '+')
    .replaceAll('%2C', ',')
    .replaceAll('%3B', ';')
    .replaceAll('%3D', '=');
}

function encodeUriComponent(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) =>
    `%${character.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}

function hasWindowsDrive(path: string): boolean {
  return isWindows && windowsDrivePattern.test(path);
}

function startPositionWithoutWindowsDrive(path: string): number {
  if (!hasWindowsDrive(path)) return 0;
  return path[0] === '/' ? 3 : 2;
}
