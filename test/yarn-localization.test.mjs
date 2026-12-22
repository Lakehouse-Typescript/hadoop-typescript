import { chmod, mkdtemp, mkdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { deflateRawSync } from 'node:zlib';
import { c as createTar } from 'tar';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { CRC32 } from '../src/common/io/index.js';
import { YarnFileSystemContainerResourceLocalizer } from '../src/yarn/server/container-resource-localizer.js';
import { YarnDefaultContainerResourceArchiveExtractor } from '../src/yarn/server/container-resource-archive-extractor.js';
import { YarnLocalResourceType as Type, YarnLocalResourceVisibility as Visibility } from '../src/yarn/protocol/container-management-protocol.js';

function zipFiles(files) {
  const local = [], directory = [];
  let offset = 0;
  for (const [name, contents] of files) {
    const filename = Buffer.from(name), data = Buffer.from(contents), compressed = deflateRawSync(data);
    const crc = new CRC32().update(data).digest();
    const header = Buffer.alloc(30);
    header.writeUInt32LE(0x04034b50, 0); header.writeUInt16LE(20, 4); header.writeUInt16LE(8, 8);
    header.writeUInt32LE(crc, 14); header.writeUInt32LE(compressed.length, 18); header.writeUInt32LE(data.length, 22);
    header.writeUInt16LE(filename.length, 26);
    const entry = Buffer.alloc(46);
    entry.writeUInt32LE(0x02014b50, 0); entry.writeUInt16LE(20, 4); entry.writeUInt16LE(20, 6); entry.writeUInt16LE(8, 10);
    entry.writeUInt32LE(crc, 16); entry.writeUInt32LE(compressed.length, 20); entry.writeUInt32LE(data.length, 24);
    entry.writeUInt16LE(filename.length, 28); entry.writeUInt32LE(offset, 42);
    local.push(header, filename, compressed); directory.push(entry, filename);
    offset += header.length + filename.length + compressed.length;
  }
  const central = Buffer.concat(directory), end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0); end.writeUInt16LE(files.length, 8); end.writeUInt16LE(files.length, 10);
  end.writeUInt32LE(central.length, 12); end.writeUInt32LE(offset, 16);
  return Buffer.concat([...local, central, end]);
}

it('localizes files, directories, TARs, ZIPs and matching JAR entries', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-localize-'));
  const source = join(root, 'source'), local = join(root, 'local');
  const config = new YarnConfiguration();
  config.set('yarn.nodemanager.local-dirs', local);
  const localizer = new YarnFileSystemContainerResourceLocalizer({ configuration: config });
  const containerId = { applicationAttemptId: { applicationId: { clusterTimestamp: 123n, id: 1 }, attemptId: 1 }, id: 1n };
  let localized;
  try {
    await chmod(root, 0o755); await mkdir(join(source, 'dir'), { recursive: true });
    await writeFile(join(source, 'dir', 'a.txt'), 'alpha');
    await writeFile(join(source, 'b.txt'), 'bravo');
    await writeFile(join(source, 'bundle.jar'), zipFiles([['a.txt', 'alpha'], ['b.txt', 'bravo']]));
    await writeFile(join(source, 'bundle.zip'), zipFiles([['nested/', ''], ['nested/a.txt', 'alpha'], ['b.txt', 'bravo']]));
    await createTar({ file: join(source, 'bundle.tar.gz'), cwd: source, gzip: true }, ['dir']);
    const resource = async (name, type, visibility, pattern) => {
      const file = join(source, name), info = await stat(file);
      return { resource: { scheme: 'file', file }, size: BigInt(info.size), timestamp: BigInt(Math.floor(info.mtimeMs)),
        type, visibility, ...(pattern === undefined ? {} : { pattern }) };
    };
    const resources = new Map([
      ['plain', await resource('b.txt', Type.FILE, Visibility.PUBLIC)],
      ['tree', await resource('dir', Type.FILE, Visibility.APPLICATION)],
      ['tar', await resource('bundle.tar.gz', Type.ARCHIVE, Visibility.PRIVATE)],
      ['zip', await resource('bundle.zip', Type.ARCHIVE, Visibility.PRIVATE)],
      ['jar', await resource('bundle.jar', Type.PATTERN, Visibility.PRIVATE, 'a\\.txt')],
    ]);
    localized = await localizer.localize({ containerId, user: 'user03', launchContext: { localResources: resources } });
    const work = localized.workDirectory;
    expect(await readFile(join(work, 'plain'), 'utf8')).toBe('bravo');
    expect(await readFile(join(work, 'tree', 'a.txt'), 'utf8')).toBe('alpha');
    expect(await readFile(join(work, 'tar', 'dir', 'a.txt'), 'utf8')).toBe('alpha');
    expect(await readFile(join(work, 'zip', 'nested', 'a.txt'), 'utf8')).toBe('alpha');
    expect(await readFile(join(work, 'jar', 'a.txt'), 'utf8')).toBe('alpha');
    expect((await stat(join(work, 'jar', 'bundle.jar'))).size).toBeGreaterThan(0);
    await expect(stat(join(work, 'jar', 'b.txt'))).rejects.toMatchObject({ code: 'ENOENT' });
    expect((await stat(join(work, 'plain'))).mode & 0o777).toBe(0o555);
    await localizer.cleanup(localized); localized = undefined;
    await expect(localizer.localize({ containerId, user: 'user03', launchContext: {
      localResources: new Map([['bad', { ...resources.get('plain'), timestamp: 0n }]]),
    } })).rejects.toThrow(/changed/);
    await expect(localizer.localize({ containerId, user: 'user03', launchContext: {
      localResources: new Map([['part', resources.get('plain')], ['part/sub', resources.get('plain')]]),
    } })).rejects.toThrow(/overlap/);

    const extractor = new YarnDefaultContainerResourceArchiveExtractor();
    await extractor.extract(join(source, 'b.txt'), join(root, 'copy.txt'), resources.get('plain'));
    expect(await readFile(join(root, 'copy.txt'), 'utf8')).toBe('bravo');
    await expect(extractor.extract(join(source, 'bundle.jar'), join(root, 'bad-pattern'),
      { ...resources.get('jar'), pattern: '[' })).rejects.toThrow(/invalid JAR pattern/);
    const damaged = zipFiles([['a.txt', 'alpha']]);
    const central = damaged.indexOf(Buffer.from([0x50, 0x4b, 0x01, 0x02]));
    damaged.writeUInt32LE((damaged.readUInt32LE(central + 16) ^ 1) >>> 0, central + 16);
    await writeFile(join(source, 'damaged.zip'), damaged);
    await expect(extractor.extract(join(source, 'damaged.zip'), join(root, 'damaged'),
      await resource('damaged.zip', Type.ARCHIVE, Visibility.PRIVATE))).rejects.toThrow(/CRC32/);
  } finally {
    if (localized) await localizer.cleanup(localized);
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);

it('falls back to a writable directory and removes incomplete localizations', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-localize-fallback-'));
  const blocked = join(root, 'blocked'), local = join(root, 'local');
  const source = join(root, 'source.txt'), archive = join(root, 'source.zip');
  const config = new YarnConfiguration();
  config.set('yarn.nodemanager.local-dirs', `${blocked},${local}`);
  const extractor = { extract: async () => { throw new Error('extraction failed'); } };
  const localizer = new YarnFileSystemContainerResourceLocalizer({ configuration: config, archiveExtractor: extractor });
  const containerId = { applicationAttemptId: { applicationId: { clusterTimestamp: 123n, id: 1 }, attemptId: 1 }, id: 2n };
  const resource = async (file, type) => {
    const info = await stat(file);
    return { resource: { scheme: 'file', file }, size: BigInt(info.size), timestamp: BigInt(Math.floor(info.mtimeMs)),
      type, visibility: Visibility.PRIVATE };
  };
  const localize = entry => localizer.localize({ containerId, user: 'user03', launchContext: {
    localResources: new Map([['resource', entry]]),
  } });
  try {
    await writeFile(blocked, 'not a directory');
    await writeFile(source, Buffer.alloc(128 * 1024, 7));
    await writeFile(archive, 'archive');
    const plain = await resource(source, Type.ARCHIVE);
    const result = await localize(plain);
    expect((await readFile(join(result.workDirectory, 'resource'))).length).toBe(128 * 1024);
    await localizer.cleanup(result);
    await expect(localize({ ...plain, size: plain.size + 1n })).rejects.toThrow(/size/);
    await expect(stat(result.workDirectory)).rejects.toMatchObject({ code: 'ENOENT' });
    await expect(localize(await resource(archive, Type.ARCHIVE))).rejects.toThrow(/extraction failed/);
    await expect(stat(result.workDirectory)).rejects.toMatchObject({ code: 'ENOENT' });
    await expect(localize({ ...plain, size: -1n })).rejects.toThrow(/negative size/);
    await expect(localize({ ...plain, type: 999 })).rejects.toThrow(/unknown type/);
    await expect(localize({ ...plain, visibility: 999 })).rejects.toThrow(/unknown visibility/);
    config.set('yarn.nodemanager.local-dirs', blocked);
    await expect(localize(plain)).rejects.toThrow(/No writable/);
  } finally { await rm(root, { recursive: true, force: true }); }
}, 60_000);
