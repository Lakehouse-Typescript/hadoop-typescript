import { createHash, randomUUID } from 'node:crypto';
import { mkdir, open, chmod, rm, stat, symlink } from 'node:fs/promises';
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { YarnConfiguration } from '../../common/config/index.js';
import { IOException } from '../../common/io/index.js';
import { FileSystem, Path } from '../../common/fs/index.js';
import { formatApplicationId } from '../protocol/application-client-protocol.js';
import type { YarnContainerId } from '../protocol/scheduling-protocol.js';
import {
  YarnLocalResourceType,
  YarnLocalResourceVisibility,
  type YarnContainerLaunchContext,
  type YarnLocalResource,
} from '../protocol/container-management-protocol.js';
import { YarnDefaultContainerResourceArchiveExtractor } from './container-resource-archive-extractor.js';

export interface YarnContainerResourceLocalizationRequest {
  readonly containerId: YarnContainerId;
  readonly user: string;
  readonly launchContext: YarnContainerLaunchContext;
}

export interface YarnLocalizedContainerResources {
  readonly workDirectory: string;
  readonly resources: ReadonlyMap<string, string>;
  readonly cleanupPath: string;
}

export interface YarnContainerResourceLocalizer {
  localize(request: YarnContainerResourceLocalizationRequest): Promise<YarnLocalizedContainerResources>;
  cleanup(resources: YarnLocalizedContainerResources): Promise<void>;
}

export interface YarnContainerResourceArchiveExtractor {
  extract(
    archivePath: string,
    destinationPath: string,
    resource: YarnLocalResource,
  ): Promise<void>;
}

export interface YarnFileSystemContainerResourceLocalizerOptions {
  readonly configuration: YarnConfiguration;
  readonly archiveExtractor?: YarnContainerResourceArchiveExtractor;
}

/** Localizes YARN launch-context resources through the registered filesystem implementations. */
export class YarnFileSystemContainerResourceLocalizer implements YarnContainerResourceLocalizer {
  readonly #configuration: YarnConfiguration;
  readonly #archiveExtractor: YarnContainerResourceArchiveExtractor | undefined;

  constructor(options: YarnFileSystemContainerResourceLocalizerOptions) {
    this.#configuration = options.configuration;
    this.#archiveExtractor = options.archiveExtractor ?? new YarnDefaultContainerResourceArchiveExtractor();
  }

  async localize(request: YarnContainerResourceLocalizationRequest): Promise<YarnLocalizedContainerResources> {
    const localRoot = await this.getWritableLocalRoot();
    const applicationId = request.containerId.applicationAttemptId.applicationId;
    const applicationRoot = join(
      localRoot,
      'usercache',
      userCacheSegment(request.user),
      'appcache',
      formatApplicationId(applicationId),
    );
    const containerRoot = join(applicationRoot, formatContainerId(request.containerId));
    const localizedDirectoryName = `._localized-${randomUUID()}`;
    const localizedRoot = join(containerRoot, localizedDirectoryName);
    const workDirectory = containerRoot;
    const resources = new Map<string, string>();
    try {
      const userCacheRoot = join(localRoot, 'usercache');
      const userRoot = join(userCacheRoot, userCacheSegment(request.user));
      const appCacheRoot = join(userRoot, 'appcache');
      for (const directory of [localRoot, userCacheRoot, userRoot, appCacheRoot, applicationRoot]) {
        await mkdir(directory, { recursive: true, mode: 0o755 });
        await chmod(directory, 0o755);
      }
      await mkdir(workDirectory, { recursive: true, mode: 0o700 });
      await chmod(workDirectory, 0o700);
      await mkdir(localizedRoot, { recursive: true, mode: 0o700 });
      await chmod(localizedRoot, 0o700);
      const entries = [...(request.launchContext.localResources ?? new Map())];
      validateResourceAliases([...entries.map(([name]) => name), localizedDirectoryName]);
      for (const [name, resource] of entries) {
        validateLocalResource(name, resource);
        const sourcePath = createResourcePath(resource);
        const sourceFileSystem = FileSystem.get(sourcePath, this.#configuration);
        try {
          const qualifiedSourcePath = sourceFileSystem.makeQualified(sourcePath);
          const sourceStatus = await sourceFileSystem.getFileStatus(qualifiedSourcePath);
          if (sourceStatus.getModificationTime() !== resource.timestamp) {
            throw new IOException(
              `Local resource ${name} changed on its source filesystem: expected timestamp ${resource.timestamp}, `
                + `found ${sourceStatus.getModificationTime()}`,
            );
          }
          if (resource.visibility === YarnLocalResourceVisibility.PUBLIC) {
            await validatePublicVisibility(sourceFileSystem, qualifiedSourcePath, sourceStatus);
          }

          const localizedPath = join(localizedRoot, ...name.split(/[\\/]/u));
          await mkdir(dirname(localizedPath), { recursive: true, mode: 0o700 });
          if (sourceStatus.isDirectory()) {
            await copyDirectory(sourceFileSystem, qualifiedSourcePath, localizedPath, resource.visibility);
          } else if (resource.type === YarnLocalResourceType.FILE) {
            await copyFile(sourceFileSystem, qualifiedSourcePath, localizedPath, resource.visibility, resource.size);
          } else {
            await this.localizeArchive(sourceFileSystem, qualifiedSourcePath, localizedPath, resource);
          }

          const resourceLink = resolve(workDirectory, ...name.split(/[\\/]/u));
          assertPathWithin(workDirectory, resourceLink);
          await mkdir(dirname(resourceLink), { recursive: true, mode: 0o700 });
          const isDirectory = sourceStatus.isDirectory() || isExpandedResource(qualifiedSourcePath, resource);
          await symlink(localizedPath, resourceLink, isDirectory ? 'dir' : 'file');
          resources.set(name, localizedPath);
        } finally {
          await sourceFileSystem.close();
        }
      }
      return { workDirectory, resources, cleanupPath: containerRoot };
    } catch (error) {
      await rm(containerRoot, { recursive: true, force: true });
      throw error;
    }
  }

  async cleanup(resources: YarnLocalizedContainerResources): Promise<void> {
    let remainingDelay = this.#configuration.getLong('yarn.nodemanager.delete.debug-delay-sec', 0n) * 1000n;
    const maximumTimeout = 2_147_483_647n;
    while (remainingDelay > 0n) {
      const timeoutMs = Number(remainingDelay > maximumTimeout ? maximumTimeout : remainingDelay);
      await new Promise<void>((resolveDelay) => {
        const timer = setTimeout(resolveDelay, timeoutMs);
        timer.unref();
      });
      remainingDelay -= BigInt(timeoutMs);
    }
    await rm(resources.cleanupPath, { recursive: true, force: true });
  }

  private async localizeArchive(
    sourceFileSystem: FileSystem,
    sourcePath: Path,
    destinationPath: string,
    resource: YarnLocalResource,
  ): Promise<void> {
    if (!isExpandedResource(sourcePath, resource)) {
      await copyFile(sourceFileSystem, sourcePath, destinationPath, resource.visibility, resource.size);
      return;
    }
    const extractor = this.#archiveExtractor;
    if (extractor === undefined) {
      throw new IOException(
        `Local resource ${sourcePath} uses ${YarnLocalResourceType[resource.type]} and requires an archive extractor`,
      );
    }
    const archivePath = `${destinationPath}.archive`;
    try {
      await mkdir(destinationPath, { recursive: true, mode: 0o700 });
      await copyFile(sourceFileSystem, sourcePath, archivePath, resource.visibility, resource.size);
      await extractor.extract(archivePath, destinationPath, resource);
      await chmodResourceTree(destinationPath, resource.visibility);
    } finally {
      await rm(archivePath, { force: true });
    }
  }

  private async getWritableLocalRoot(): Promise<string> {
    const configured = this.#configuration.getTrimmedStrings('yarn.nodemanager.local-dirs');
    const candidates = configured.length === 0 ? [join(tmpdir(), 'nm-local-dir')] : configured;
    let firstError: unknown;
    for (const candidate of candidates) {
      try {
        const localPath = localDirectoryPath(candidate);
        await mkdir(localPath, { recursive: true, mode: 0o700 });
        const localStatus = await stat(localPath);
        const localPermissions = localStatus.mode & 0o7777;
        await chmod(localPath, localPermissions | 0o755);
        const probePath = join(localPath, `.resource-localizer-${randomUUID()}`);
        const probe = await open(probePath, 'wx', 0o600);
        await probe.close();
        await rm(probePath, { force: true });
        return localPath;
      } catch (error) {
        firstError ??= error;
      }
    }
    throw new IOException(
      `No writable yarn.nodemanager.local-dirs entry is available${firstError instanceof Error
        ? `: ${firstError.message}`
        : ''}`,
    );
  }
}

async function copyFile(
  sourceFileSystem: FileSystem,
  sourcePath: Path,
  destinationPath: string,
  visibility: YarnLocalResourceVisibility,
  expectedSize?: bigint,
): Promise<void> {
  await mkdir(dirname(destinationPath), { recursive: true, mode: 0o700 });
  const input = await sourceFileSystem.open(sourcePath);
  let output: Awaited<ReturnType<typeof open>> | undefined;
  let createdDestination = false;
  let copiedSize = 0n;
  let failed = false;
  let failureReason: unknown;
  try {
    output = await open(destinationPath, 'wx', filePermission(visibility));
    createdDestination = true;
    const buffer = Buffer.allocUnsafe(64 * 1024);
    for (;;) {
      const count = await input.read(buffer);
      if (count < 0) break;
      if (count === 0) continue;
      copiedSize += BigInt(count);
      let written = 0;
      while (written < count) {
        const result = await output.write(buffer, written, count - written);
        if (result.bytesWritten === 0) throw new IOException(`Unable to make progress while copying ${sourcePath}`);
        written += result.bytesWritten;
      }
    }
    if (expectedSize !== undefined && copiedSize !== expectedSize) {
      throw new IOException(
        `Local resource ${sourcePath} has size ${copiedSize}, expected ${expectedSize}`,
      );
    }
    await output.chmod(filePermission(visibility));
  } catch (error) {
    failed = true;
    failureReason = error;
  } finally {
    try {
      await input.close();
    } catch (error) {
      failed = true;
      failureReason ??= error;
    }
    try {
      await output?.close();
    } catch (error) {
      failed = true;
      failureReason ??= error;
    }
  }
  if (failed) {
    if (createdDestination) await rm(destinationPath, { force: true });
    throw failureReason;
  }
}

async function copyDirectory(
  sourceFileSystem: FileSystem,
  sourcePath: Path,
  destinationPath: string,
  visibility: YarnLocalResourceVisibility,
): Promise<void> {
  await mkdir(destinationPath, { recursive: true, mode: directoryPermission(visibility) });
  for (const entry of await sourceFileSystem.listStatus(sourcePath)) {
    const childPath = entry.getPath();
    const childDestination = join(destinationPath, childPath.getName());
    if (entry.isDirectory()) {
      await copyDirectory(sourceFileSystem, childPath, childDestination, visibility);
    } else {
      await copyFile(sourceFileSystem, childPath, childDestination, visibility);
    }
  }
  await chmod(destinationPath, directoryPermission(visibility));
}

async function validatePublicVisibility(
  fileSystem: FileSystem,
  path: Path,
  status: Awaited<ReturnType<FileSystem['getFileStatus']>>,
): Promise<void> {
  const leafRequired = status.isDirectory() ? 0o5 : 0o4;
  if ((status.getPermission().toShort() & 0o7 & leafRequired) !== leafRequired) {
    throw new IOException(`Public local resource ${path} lacks the required other-read permissions`);
  }
  if (status.isDirectory()) {
    for (const child of await fileSystem.listStatus(path)) {
      await validatePublicVisibility(fileSystem, child.getPath(), child);
    }
  }
  let parent = path.getParent();
  while (parent !== undefined) {
    const parentStatus = await fileSystem.getFileStatus(parent);
    if ((parentStatus.getPermission().toShort() & 0o1) === 0) {
      throw new IOException(`Public local resource ${path} has an ancestor that is not executable by other users: ${parent}`);
    }
    parent = parent.getParent();
  }
}

async function chmodResourceTree(path: string, visibility: YarnLocalResourceVisibility): Promise<void> {
  const { readdir, lstat } = await import('node:fs/promises');
  const status = await lstat(path);
  if (status.isSymbolicLink()) return;
  if (status.isDirectory()) {
    for (const name of await readdir(path)) await chmodResourceTree(join(path, name), visibility);
    await chmod(path, directoryPermission(visibility));
  } else {
    await chmod(path, filePermission(visibility));
  }
}

function validateResourceAliases(names: readonly string[]): void {
  const normalizedNames = names.map((name) => {
    const normalized = name.replaceAll('\\', '/');
    if (normalized.length === 0 || normalized.startsWith('/')
      || normalized.split('/').some((part) => part.length === 0 || part === '.' || part === '..')) {
      throw new IOException(`Invalid local resource link name: ${name}`);
    }
    if (process.platform === 'win32' && normalized.split('/').some(isUnsafeWindowsPathSegment)) {
      throw new IOException(`Local resource link name is not valid on Windows: ${name}`);
    }
    return process.platform === 'win32' ? normalized.toLowerCase() : normalized;
  }).sort();
  for (let index = 0; index < normalizedNames.length; index += 1) {
    const current = normalizedNames[index]!;
    const previous = normalizedNames[index - 1];
    const next = normalizedNames[index + 1];
    if (previous === current) {
      throw new IOException(`Local resource link names collide on this filesystem: ${current}`);
    }
    if (next !== undefined && next.startsWith(`${current}/`)) {
      throw new IOException(`Local resource link names overlap: ${current} and ${next}`);
    }
  }
}

function isUnsafeWindowsPathSegment(part: string): boolean {
  return /[<>:"|?*]/u.test(part)
    || /[. ]$/u.test(part)
    || /^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\..*)?$/iu.test(part);
}

function validateLocalResource(name: string, resource: YarnLocalResource): void {
  if (resource.size < 0n || resource.timestamp < 0n) {
    throw new IOException(`Local resource ${name} has a negative size or timestamp`);
  }
  if (resource.resource.file.length === 0) throw new IOException(`Local resource ${name} has an empty URL path`);
  if (resource.type !== YarnLocalResourceType.FILE
    && resource.type !== YarnLocalResourceType.ARCHIVE
    && resource.type !== YarnLocalResourceType.PATTERN) {
    throw new IOException(`Local resource ${name} has an unknown type ${resource.type}`);
  }
  if (resource.visibility !== YarnLocalResourceVisibility.PUBLIC
    && resource.visibility !== YarnLocalResourceVisibility.PRIVATE
    && resource.visibility !== YarnLocalResourceVisibility.APPLICATION) {
    throw new IOException(`Local resource ${name} has an unknown visibility ${resource.visibility}`);
  }
}

function isExpandedResource(sourcePath: Path, resource: YarnLocalResource): boolean {
  if (resource.type === YarnLocalResourceType.FILE) return false;
  const lowerName = sourcePath.getName().toLocaleLowerCase('en-US');
  return lowerName.endsWith('.jar') || lowerName.endsWith('.zip')
    || lowerName.endsWith('.tar') || lowerName.endsWith('.tar.gz') || lowerName.endsWith('.tgz');
}

function createResourcePath(resource: YarnLocalResource): Path {
  const { scheme, host, port, file } = resource.resource;
  if (port !== undefined && host === undefined) throw new IOException('Local resource URL sets a port without a host');
  if (port !== undefined && (!Number.isSafeInteger(port) || port < 0 || port > 65_535)) {
    throw new IOException(`Local resource URL has an invalid port: ${port}`);
  }
  const authority = host === undefined ? null : `${host}${port === undefined ? '' : `:${port}`}`;
  try {
    return new Path(scheme ?? null, authority, file);
  } catch (error) {
    throw new IOException(`Local resource URL is invalid: ${error instanceof Error ? error.message : String(error)}`);
  }
}

function localDirectoryPath(value: string): string {
  if (value.startsWith('file://')) return fileURLToPath(value);
  if (/^[A-Za-z][A-Za-z0-9+.-]*:/u.test(value)) {
    throw new IOException(`NodeManager local directory must use the file filesystem: ${value}`);
  }
  return resolve(value);
}

function assertPathWithin(parent: string, candidate: string): void {
  const childRelative = relative(parent, candidate);
  if (childRelative === '' || childRelative === '..' || childRelative.startsWith(`..${sep}`) || isAbsolute(childRelative)) {
    throw new IOException(`Local resource link escapes its container working directory: ${candidate}`);
  }
}

function userCacheSegment(user: string): string {
  const safe = user.length > 0 && user !== '.' && user !== '..'
    && !user.includes('/') && !user.includes('\\') && !user.includes('\0')
    && (process.platform !== 'win32' || !isUnsafeWindowsPathSegment(user));
  return safe ? user : `user-${createHash('sha256').update(user, 'utf8').digest('hex')}`;
}

function formatContainerId(containerId: YarnContainerId): string {
  const applicationId = containerId.applicationAttemptId.applicationId;
  const epoch = containerId.id >> 40n;
  const sequence = containerId.id & 0xffffffffffn;
  const epochPrefix = epoch > 0n ? `e${epoch.toString().padStart(2, '0')}_` : '';
  return `container_${epochPrefix}${applicationId.clusterTimestamp}_${applicationId.id.toString().padStart(4, '0')}`
    + `_${containerId.applicationAttemptId.attemptId.toString().padStart(2, '0')}`
    + `_${sequence.toString().padStart(6, '0')}`;
}

function filePermission(visibility: YarnLocalResourceVisibility): number {
  return visibility === YarnLocalResourceVisibility.PUBLIC ? 0o555 : 0o500;
}

function directoryPermission(visibility: YarnLocalResourceVisibility): number {
  return visibility === YarnLocalResourceVisibility.PUBLIC ? 0o755 : 0o700;
}
