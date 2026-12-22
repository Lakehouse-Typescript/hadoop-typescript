import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it, vi } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { FileSystem } from '../src/common/fs/index.js';
import { YarnNodeLabelManager } from '../src/yarn/server/node-label-manager.js';

const gpu = { name: 'gpu', exclusive: true };
const batch = { name: 'batch', exclusive: false };
const first = { host: 'first', port: 1234 };
const second = { host: 'second', port: 1234 };

function manager(root, mode = 'centralized') {
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'fs.defaultFS': 'file:///',
    'yarn.node-labels.enabled': 'true', 'yarn.node-labels.configuration-type': mode,
    'yarn.node-labels.fs-store.root-dir': pathToFileURL(root).href })) config.set(key, value);
  return new YarnNodeLabelManager(config, { queueUsesLabel: () => false });
}

it('replays removals against existing mappings', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-replay-'));
  let store = manager(root);
  try {
    await store.initialize();
    await store.addToClusterNodeLabels([gpu, batch]);
    await store.replaceLabelsOnNodes([{ nodeId: first, labels: ['gpu'] }, { nodeId: second, labels: ['batch'] }],
      new Set(), false);
    await store.removeFromClusterNodeLabels(['gpu']);
    await store.close();
    store = manager(root);
    await store.initialize();
    expect(store.getClusterNodeLabels()).toEqual([batch]);
    expect(store.getNodeLabel(first)).toBe('');
    expect(store.getNodeLabel(second)).toBe('batch');
    await expect(store.removeFromClusterNodeLabels(['gpu'])).rejects.toThrow(/does not exist/);
  } finally {
    await store.close();
    await rm(root, { recursive: true, force: true });
  }
});

it('preserves the previous mirror when a rename fails', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-mirror-'));
  const get = FileSystem.get.bind(FileSystem);
  let store = manager(root);
  try {
    await store.initialize();
    await store.close();
    const original = await readFile(join(root, 'nodelabel.mirror'));
    for (const failedRename of ['preserve', 'commit']) {
      const renames = [];
      const spy = vi.spyOn(FileSystem, 'get').mockImplementation((...args) => {
        const fs = get(...args);
        const rename = fs.rename.bind(fs);
        fs.rename = async (source, destination) => {
          const from = source.getName(), to = destination.getName();
          renames.push([from, to]);
          if ((failedRename === 'preserve' && from === 'nodelabel.mirror')
            || (failedRename === 'commit' && from === 'nodelabel.mirror.writing')) return false;
          return rename(source, destination);
        };
        return fs;
      });
      store = manager(root);
      try {
        await expect(store.initialize()).rejects.toThrow(failedRename === 'preserve' ? /preserve/ : /commit/);
        expect(await readFile(join(root, 'nodelabel.mirror'))).toEqual(original);
        if (failedRename === 'commit') expect(renames.at(-1)).toEqual(['nodelabel.mirror.old', 'nodelabel.mirror']);
      } finally {
        await store.close();
        spy.mockRestore();
      }
    }
    store = manager(root);
    await store.initialize();
  } finally {
    await store.close();
    vi.restoreAllMocks();
    await rm(root, { recursive: true, force: true });
  }
});

it('keeps label changes atomic when an edit cannot be written', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-write-'));
  const get = FileSystem.get.bind(FileSystem);
  let fs, store = manager(root);
  const spy = vi.spyOn(FileSystem, 'get').mockImplementation((...args) => { fs = get(...args); return fs; });
  try {
    await store.initialize();
    spy.mockRestore();
    const append = fs.append.bind(fs);
    let closed = false;
    fs.append = async (...args) => {
      const output = await append(...args);
      const close = output.close.bind(output);
      output.write = async () => { throw new Error('disk write failed'); };
      output.close = async () => { closed = true; await close(); };
      return output;
    };
    await expect(store.addToClusterNodeLabels([gpu])).rejects.toThrow(/disk write failed/);
    expect(closed).toBe(true);
    expect(store.getClusterNodeLabels()).toEqual([]);
    fs.append = append;
    await store.addToClusterNodeLabels([batch]);
    await store.close();
    store = manager(root);
    await store.initialize();
    expect(store.getClusterNodeLabels()).toEqual([batch]);
  } finally {
    await store.close();
    spy.mockRestore();
    await rm(root, { recursive: true, force: true });
  }
});

it('rejects invalid legacy stores and oversized labels', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-invalid-'));
  let store = manager(root);
  try {
    await writeFile(join(root, 'nodelabel.mirror.json'), JSON.stringify({ version: 2, labels: [], mappings: [] }));
    await expect(store.initialize()).rejects.toMatchObject({
      message: /Could not recover/, cause: { message: /unsupported or invalid schema/ },
    });
    await store.close();
    await rm(join(root, 'nodelabel.mirror.json'));
    store = manager(root);
    await store.initialize();
    await expect(store.addToClusterNodeLabels([{ name: '', exclusive: true }])).rejects.toThrow(/empty or longer/);
    await expect(store.addToClusterNodeLabels([{ name: 'x'.repeat(256), exclusive: true }]))
      .rejects.toThrow(/empty or longer/);
    await expect(store.replaceLabelsOnNodes([{ nodeId: { host: '', port: 1 }, labels: [] }], new Set(), false))
      .rejects.toThrow(/Invalid node ID/);
    expect(() => manager(root, 'unknown')).toThrow(/Invalid yarn.node-labels.configuration-type/);
  } finally {
    await store.close();
    await rm(root, { recursive: true, force: true });
  }
});
