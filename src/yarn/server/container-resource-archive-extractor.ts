import { constants, createWriteStream } from 'node:fs';
import { copyFile, mkdir } from 'node:fs/promises';
import { dirname, isAbsolute, join, relative, sep } from 'node:path';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { x as extractTar } from 'tar';
import * as yauzl from 'yauzl';
import { CRC32 } from '../../common/io/checksum.js';
import { IOException } from '../../common/io/index.js';
import { Path } from '../../common/fs/index.js';
import {
  YarnLocalResourceType,
  type YarnLocalResource,
} from '../protocol/container-management-protocol.js';
import type { YarnContainerResourceArchiveExtractor } from './container-resource-localizer.js';

/** Extracts YARN archives with bounded streaming and path traversal checks. */
export class YarnDefaultContainerResourceArchiveExtractor implements YarnContainerResourceArchiveExtractor {
  async extract(archivePath: string, destinationPath: string, resource: YarnLocalResource): Promise<void> {
    const sourcePath = new Path(
      resource.resource.scheme ?? null,
      resource.resource.host === undefined
        ? null
        : `${resource.resource.host}${resource.resource.port === undefined ? '' : `:${resource.resource.port}`}`,
      resource.resource.file,
    );
    const archiveName = sourcePath.getName();
    const lowerName = archiveName.toLocaleLowerCase('en-US');
    if (isTarArchive(lowerName)) {
      await mkdir(destinationPath, { recursive: true, mode: 0o700 });
      await extractTar({
        file: archivePath,
        cwd: destinationPath,
        preservePaths: false,
        strict: true,
      });
      return;
    }
    if (lowerName.endsWith('.jar') || lowerName.endsWith('.zip')) {
      await mkdir(destinationPath, { recursive: true, mode: 0o700 });
      const pattern = resource.type === YarnLocalResourceType.PATTERN && lowerName.endsWith('.jar')
        ? compilePattern(resource.pattern)
        : undefined;
      await extractZip(archivePath, destinationPath, pattern);
      if (pattern !== undefined) {
        await copyFile(archivePath, join(destinationPath, archiveName), constants.COPYFILE_EXCL);
      }
      return;
    }
    await copyFile(archivePath, destinationPath, constants.COPYFILE_EXCL);
  }
}

function isTarArchive(name: string): boolean {
  return name.endsWith('.tar') || name.endsWith('.tar.gz') || name.endsWith('.tgz');
}

function compilePattern(value: string | undefined): RegExp {
  const pattern = value ?? '.*';
  try {
    return new RegExp(`^(?:${pattern})$`, 'u');
  } catch (error) {
    throw new IOException(`Local resource has an invalid JAR pattern: ${errorMessage(error)}`);
  }
}

async function extractZip(archivePath: string, destinationPath: string, pattern?: RegExp): Promise<void> {
  const archive = await yauzl.openPromise(archivePath, {
    autoClose: false,
    decodeStrings: true,
    lazyEntries: true,
    strictFileNames: true,
    validateEntrySizes: true,
  });
  try {
    for await (const entry of archive.eachEntry()) {
      if (!Number.isSafeInteger(entry.uncompressedSize) || entry.uncompressedSize < 0) {
        throw new IOException(`ZIP entry ${entry.fileName} has an unsupported uncompressed size`);
      }
      const entryPath = safeArchiveEntryPath(entry.fileName, destinationPath);
      if (entryPath === undefined) continue;
      const isDirectory = entry.fileName.endsWith('/') || (entry.externalFileAttributes & 0x10) !== 0
        || ((entry.externalFileAttributes >>> 16) & 0o170000) === 0o040000;
      if (pattern !== undefined && (isDirectory || !pattern.test(entry.fileName))) continue;
      if (isDirectory) {
        await mkdir(entryPath, { recursive: true, mode: 0o700 });
        continue;
      }
      await mkdir(dirname(entryPath), { recursive: true, mode: 0o700 });
      const input = await archive.openReadStreamPromise(entry);
      const checksum = new CRC32();
      let uncompressedSize = 0n;
      const verifyEntry = new Transform({
        transform(chunk: Buffer, _encoding, callback) {
          checksum.update(chunk);
          uncompressedSize += BigInt(chunk.byteLength);
          callback(null, chunk);
        },
        flush(callback) {
          if (uncompressedSize !== BigInt(entry.uncompressedSize)) {
            callback(new IOException(`ZIP entry ${entry.fileName} has an unexpected uncompressed size`));
          } else if (checksum.digest() !== entry.crc32) {
            callback(new IOException(`ZIP entry ${entry.fileName} failed its CRC32 check`));
          } else {
            callback();
          }
        },
      });
      await pipeline(input, verifyEntry, createWriteStream(entryPath, { flags: 'wx', mode: 0o600 }));
    }
  } finally {
    archive.close();
  }
}

function safeArchiveEntryPath(entryName: string, destinationPath: string): string | undefined {
  if (entryName.length === 0 || entryName.includes('\\') || entryName.includes('\0')
    || entryName.startsWith('/') || /^[A-Za-z]:/u.test(entryName)) {
    throw new IOException(`Archive entry has an invalid path: ${entryName}`);
  }
  const parts = entryName.split('/').filter((part) => part.length > 0 && part !== '.');
  if (parts.some((part) => part === '..')) {
    throw new IOException(`Archive entry escapes its destination directory: ${entryName}`);
  }
  if (process.platform === 'win32' && parts.some(isUnsafeWindowsPathSegment)) {
    throw new IOException(`Archive entry has a path that is not valid on Windows: ${entryName}`);
  }
  if (parts.length === 0) return undefined;
  const targetPath = join(destinationPath, ...parts);
  const targetRelativePath = relative(destinationPath, targetPath);
  if (targetRelativePath === '..' || targetRelativePath.startsWith(`..${sep}`)
    || isAbsolute(targetRelativePath)) {
    throw new IOException(`Archive entry escapes its destination directory: ${entryName}`);
  }
  return targetPath;
}

function isUnsafeWindowsPathSegment(part: string): boolean {
  return /[<>:"|?*]/u.test(part)
    || /[. ]$/u.test(part)
    || /^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\..*)?$/iu.test(part);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
