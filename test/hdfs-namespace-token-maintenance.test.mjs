import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { decodeHdfsDelegationTokenIdentifier } from '../src/hdfs/protocol/delegation-token.js';
import { HdfsNamespace } from '../src/hdfs/server/namespace.js';

it('persists key rotation and token expiry during namespace maintenance', async () => {
  const root = await mkdtemp(join(tmpdir(), 'namespace-tokens-'));
  const start = Date.now();
  let now = start;
  const clock = vi.spyOn(Date, 'now').mockImplementation(() => now);
  try {
    const disabled = new HdfsNamespace(join(root, 'disabled'));
    await disabled.maintainDelegationTokens();
    expect(disabled.getDelegationTokenMaintenanceInterval()).toBeUndefined();
    const config = new HdfsConfiguration();
    config.set('dfs.namenode.delegation.token.always-use', 'true');
    config.set('dfs.namenode.delegation.key.update-interval', '100');
    config.set('dfs.namenode.delegation.token.renew-interval', '50');
    config.set('dfs.namenode.delegation.token.max-lifetime', '500');
    const ns = new HdfsNamespace(root, { configuration: config });
    await ns.initialize();
    expect(ns.getDelegationTokenMaintenanceInterval()).toBe(100);
    const first = await ns.getDelegationToken('user03', 'user03');
    const firstId = decodeHdfsDelegationTokenIdentifier(first.identifier);
    now += 101;
    ns.setInSafeMode(true);
    await ns.maintainDelegationTokens();
    now = start + 1;
    expect(ns.resolveDelegationToken(first.identifier).effectiveUser).toBe('user03');
    now = start + 101;
    ns.setInSafeMode(false);
    await ns.maintainDelegationTokens();
    const second = await ns.getDelegationToken('user06', 'user06');
    expect(decodeHdfsDelegationTokenIdentifier(second.identifier).masterKeyId).toBe(firstId.masterKeyId + 1);
    const restored = new HdfsNamespace(root, { configuration: config });
    await restored.initialize();
    expect(restored.resolveDelegationToken(second.identifier).effectiveUser).toBe('user06');
    now = start + 1;
    expect(restored.resolveDelegationToken(first.identifier)).toBeUndefined();
  } finally {
    clock.mockRestore();
    await rm(root, { recursive: true, force: true });
  }
});
