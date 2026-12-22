import { mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { expect, it } from 'vitest';
import { YarnConfiguration } from '../src/common/config/index.js';
import { YarnNodeLabelManager } from '../src/yarn/server/node-label-manager.js';

const gpu = { name: 'gpu', exclusive: true };
const batch = { name: 'batch', exclusive: false };
const node = { host: 'worker', port: 1234 };
const host = { host: 'worker', port: 0 };
const mapping = (nodeId, ...labels) => ({ nodeId, labels });
function manager(root, type = 'centralized', used = () => false, enabled = true) {
  const config = new YarnConfiguration();
  for (const [key, value] of Object.entries({
    'user.name': userInfo().username, 'fs.defaultFS': 'file:///',
    'yarn.node-labels.enabled': String(enabled), 'yarn.node-labels.configuration-type': type,
    'yarn.node-labels.fs-store.root-dir': pathToFileURL(root).href,
  })) config.set(key, value);
  return new YarnNodeLabelManager(config, { queueUsesLabel: used });
}

it('replays label edits, restores a backup mirror, and preserves host mappings', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-store-'));
  let store = manager(root, 'centralized', label => label === 'batch');
  try {
    await store.initialize();
    await store.initialize();
    await store.addToClusterNodeLabels([gpu, batch, gpu]);
    await store.replaceLabelsOnNodes([mapping(node, 'gpu')], new Set(['worker:1234']), true);
    expect(store.getNodeLabel(node)).toBe('gpu');
    await store.replaceLabelsOnNodes([mapping(host, 'batch')], new Set(['worker:1234']), true);
    expect(store.getNodeLabel(node)).toBe('batch');
    expect(store.getLabelsToNodes([], [node])).toEqual([{ label: 'batch', nodeIds: [node] }]);
    expect(store.getNodeToLabels([node])).toEqual([mapping(host, 'batch'), mapping(node, 'batch')]);
    await expect(store.removeFromClusterNodeLabels(['batch'])).rejects.toThrow(/queue is using/);
    await store.removeFromClusterNodeLabels(['gpu']);
    await store.close();
    await rename(join(root, 'nodelabel.mirror'), join(root, 'nodelabel.mirror.old'));

    store = manager(root);
    await store.initialize();
    expect(store.getClusterNodeLabels()).toEqual([batch]);
    expect(store.getNodeLabel(node)).toBe('batch');
    expect(store.hasNodeLabel('gpu')).toBe(false);
    expect(store.isExclusiveNodeLabel('batch')).toBe(false);
    await store.removeFromClusterNodeLabels(['batch', 'batch']);
    expect(store.getNodeLabel(node)).toBe('');
    await store.close();
    await writeFile(join(root, 'nodelabel.editlog'), Buffer.from([0, 0, 0, 0, 128]));
    store = manager(root);
    await store.initialize();
    expect(store.getClusterNodeLabels()).toEqual([batch]);
    expect(store.getNodeLabel(node)).toBe('batch');
  } finally {
    await store.close();
    await rm(root, { recursive: true, force: true });
  }
});

it('migrates a legacy backup and validates label changes atomically', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-legacy-'));
  let store = manager(root);
  try {
    await writeFile(join(root, 'nodelabel.mirror.json'), 'invalid json');
    await writeFile(join(root, 'nodelabel.mirror.json.old'), JSON.stringify({
      version: 1, labels: [gpu], mappings: [mapping(node, 'gpu')],
    }));
    await store.initialize();
    expect(store.getNodeLabel(node)).toBe('gpu');
    expect(store.getClusterNodeLabels()).toEqual([gpu]);
    await expect(readFile(join(root, 'nodelabel.mirror.json'))).rejects.toThrow();
    await expect(store.addToClusterNodeLabels([{ ...gpu, exclusive: false }])).rejects.toThrow(/different exclusivity/);
    await expect(store.addToClusterNodeLabels([batch, { ...batch, exclusive: true }])).rejects.toThrow(/conflicting/);
    await expect(store.addToClusterNodeLabels([{ name: 'bad label', exclusive: true }])).rejects.toThrow(/must start/);
    await expect(store.replaceLabelsOnNodes([mapping(node, 'missing')], new Set(), false)).rejects.toThrow(/not present/);
    await expect(store.replaceLabelsOnNodes([mapping(node, 'gpu'), mapping(node, 'gpu')], new Set(), false))
      .rejects.toThrow(/more than once/);
    await expect(store.replaceLabelsOnNodes([mapping({ host: 'other', port: 1 }, 'gpu')], new Set(), true))
      .rejects.toThrow(/unknown node/);
    expect(store.getClusterNodeLabels()).toEqual([gpu]);
    expect(store.getNodeLabel(node)).toBe('gpu');
    await expect(store.updateNodeLabelsFromProvider([mapping(node, 'gpu')])).rejects.toThrow(/delegated-centralized/);
  } finally {
    await store.close();
    await rm(root, { recursive: true, force: true });
  }
});

it('handles distributed and delegated node partitions', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-modes-'));
  let store = manager(root, 'distributed');
  try {
    await store.initialize();
    await store.addToClusterNodeLabels([gpu, batch]);
    store.setNodeLabelsFromNodeManager(node, [gpu]);
    expect(store.getNodeLabel(node)).toBe('gpu');
    expect(store.getNodeToLabels([node])).toEqual([mapping(node, 'gpu')]);
    expect(() => store.setNodeLabelsFromNodeManager(node, [gpu, batch])).toThrow(/at most one/);
    await expect(store.replaceLabelsOnNodes([mapping(node, 'gpu')], new Set(), false)).rejects.toThrow(/unavailable/);
    await store.removeFromClusterNodeLabels(['gpu']);
    expect(store.getNodeLabel(node)).toBe('');
    await store.close();

    store = manager(root, 'delegated-centralized');
    await store.initialize();
    await store.addToClusterNodeLabels([gpu]);
    const sibling = { host: 'worker', port: 4321 };
    await store.updateNodeLabelsFromProvider([mapping(node, 'gpu'), mapping(sibling, 'gpu')]);
    await store.updateNodeLabelsFromProvider([mapping(host, 'batch')]);
    expect(store.getNodeLabel(node)).toBe('batch');
    expect(store.getNodeLabel(sibling)).toBe('batch');
    expect(store.getLabelsToNodes(['batch'], [sibling, node])).toEqual([{ label: 'batch', nodeIds: [node, sibling] }]);
    expect(store.getNodeToLabels([node, sibling])).toEqual([
      mapping(host, 'batch'), mapping(node, 'batch'), mapping(sibling, 'batch'),
    ]);
    expect(() => store.setNodeLabelsFromNodeManager(node, [batch])).toThrow(/distributed/);
    await expect(store.updateNodeLabelsFromProvider([mapping(node, 'batch'), mapping(node, 'batch')]))
      .rejects.toThrow(/more than once/);
    await store.close();

    store = manager(root, 'delegated-centralized');
    await store.initialize();
    expect(store.getNodeLabel(node)).toBe('batch');
    await store.updateNodeLabelsFromProvider([]);
  } finally {
    await store.close();
    await rm(root, { recursive: true, force: true });
  }
});

it('reports disabled stores and unknown edit log records', async () => {
  const root = await mkdtemp(join(tmpdir(), 'yarn-label-errors-'));
  let store = manager(root, 'centralized', () => false, false);
  try {
    await store.initialize();
    await expect(store.addToClusterNodeLabels([gpu])).rejects.toThrow(/disabled/);
    await store.close();
    store = manager(root);
    await store.initialize();
    await store.close();
    await writeFile(join(root, 'nodelabel.editlog'), Buffer.from([0, 0, 0, 9, 0]));
    store = manager(root);
    await expect(store.initialize()).rejects.toThrow(/Unknown.*opcode/);
  } finally {
    await store.close();
    await rm(root, { recursive: true, force: true });
  }
});
