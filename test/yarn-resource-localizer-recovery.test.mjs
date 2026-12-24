import { chmod, mkdtemp, mkdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { FileSystem } from '../src/common/fs/index.js';
import { YarnLocalResourceType as Type, YarnLocalResourceVisibility as Visibility } from '../src/yarn/protocol/container-management-protocol.js';
import { YarnFileSystemContainerResourceLocalizer } from '../src/yarn/server/container-resource-localizer.js';

const containerId = { applicationAttemptId: { applicationId: { clusterTimestamp: 123n, id: 1 }, attemptId: 1 }, id: 3n };

async function resource(file, visibility = Visibility.PRIVATE) {
  const info = await stat(file);
  return { resource: { scheme: 'file', file }, size: BigInt(info.size), timestamp: BigInt(Math.floor(info.mtimeMs)),
    type: Type.FILE, visibility };
}

it('checks public resource trees and reports invalid localization settings', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-localizer-visibility-'));
  const config = new YarnConfiguration();
  config.set('yarn.nodemanager.local-dirs', join(root, 'local'));
  const localizer = new YarnFileSystemContainerResourceLocalizer({ configuration: config });
  const tree = join(root, 'tree'), file = join(tree, 'nested', 'file');
  const localize = entries => localizer.localize({ containerId, user: 'user03', launchContext: { localResources: new Map(entries) } });
  try {
    await chmod(root, 0o755);
    await mkdir(join(tree, 'nested'), { recursive: true, mode: 0o755 });
    await writeFile(file, 'contents', { mode: 0o644 });
    await chmod(tree, 0o755); await chmod(join(tree, 'nested'), 0o755); await chmod(file, 0o644);
    const publicTree = await resource(tree, Visibility.PUBLIC);
    const localized = await localize([['tree', publicTree]]);
    expect(await readFile(join(localized.workDirectory, 'tree', 'nested', 'file'), 'utf8')).toBe('contents');
    await localizer.cleanup(localized);

    await chmod(file, 0o600);
    await expect(localize([['tree', publicTree]])).rejects.toThrow(/other-read/);
    await chmod(file, 0o644); await chmod(root, 0o700);
    await expect(localize([['file', await resource(file, Visibility.PUBLIC)]])).rejects.toThrow(/ancestor/);
    await chmod(root, 0o755);

    const plain = await resource(file);
    await expect(localize([['', plain]])).rejects.toThrow(/link name/);
    await expect(localize([['a/b', plain], ['a\\b', plain]])).rejects.toThrow(/collide/);
    await expect(localize([['file', { ...plain, resource: { file: '', scheme: 'file' } }]])).rejects.toThrow(/empty URL/);
    await expect(localize([['file', { ...plain, resource: { ...plain.resource, port: 10 } }]])).rejects.toThrow(/without a host/);
    await expect(localize([['file', { ...plain, resource: { ...plain.resource, host: 'localhost', port: -1 } }]])).rejects.toThrow(/invalid port/);
    await expect(localize([['file', { ...plain, resource: { ...plain.resource, scheme: 'invalid scheme' } }]])).rejects.toThrow(/URL is invalid/);
    for (const prefix of ['file:', 'file://']) {
      config.set('yarn.nodemanager.local-dirs', prefix + join(root, 'uri'));
      const empty = await localize([]);
      expect(empty.workDirectory.startsWith(join(root, 'uri'))).toBe(true);
      await localizer.cleanup(empty);
    }
    config.set('yarn.nodemanager.local-dirs', 'hdfs://cluster/local');
    await expect(localize([])).rejects.toThrow(/file filesystem/);
  } finally { await rm(root, { recursive: true, force: true }); }
}, 30_000);

it('closes source streams and removes partial copies after failures', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-localizer-stream-'));
  const file = join(root, 'file');
  const config = new YarnConfiguration();
  config.set('yarn.nodemanager.local-dirs', join(root, 'local'));
  const localizer = new YarnFileSystemContainerResourceLocalizer({ configuration: config });
  const get = FileSystem.get.bind(FileSystem);
  let readFails = false, closes = 0;
  const spy = vi.spyOn(FileSystem, 'get').mockImplementation((...args) => {
    const fs = get(...args), open = fs.open.bind(fs);
    fs.open = async path => {
      const input = await open(path);
      return {
        read: async (...readArgs) => { if (readFails) throw new Error('read failed'); return input.read(...readArgs); },
        close: async () => { closes += 1; await input.close(); throw new Error('close failed'); },
      };
    };
    return fs;
  });
  try {
    await writeFile(file, 'contents');
    const request = { containerId, user: 'user03', launchContext: { localResources: new Map([['file', await resource(file)]]) } };
    await expect(localizer.localize(request)).rejects.toThrow(/close failed/);
    readFails = true;
    await expect(localizer.localize(request)).rejects.toThrow(/read failed/);
    expect(closes).toBe(2);
  } finally { spy.mockRestore(); await rm(root, { recursive: true, force: true }); }
});

it('splits long cleanup delays into supported timer intervals', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-localizer-delay-'));
  const config = new YarnConfiguration();
  config.setLong('yarn.nodemanager.delete.debug-delay-sec', 2147484n);
  const localizer = new YarnFileSystemContainerResourceLocalizer({ configuration: config });
  const delays = [];
  const timer = vi.spyOn(globalThis, 'setTimeout').mockImplementation((callback, delay) => {
    delays.push(delay); queueMicrotask(callback); return { unref() {} };
  });
  try {
    await localizer.cleanup({ cleanupPath: root });
    expect(delays).toEqual([2147483647, 353]);
    await expect(stat(root)).rejects.toMatchObject({ code: 'ENOENT' });
  } finally { timer.mockRestore(); await rm(root, { recursive: true, force: true }); }
});
