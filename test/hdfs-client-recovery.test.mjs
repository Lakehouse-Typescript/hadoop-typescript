import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir, userInfo } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { HdfsDataNodeServer, HdfsNameNodeClient, HdfsNameNodeServer } from '../src/hdfs/index.js';

async function cluster(run) {
  const root = await mkdtemp(join(tmpdir(), 'hdfs-client-recovery-'));
  const configuration = new HdfsConfiguration();
  for (const [key, value] of Object.entries({ 'user.name': userInfo().username, 'dfs.replication': '1',
    'dfs.namenode.safemode.threshold-pct': '0', 'dfs.namenode.safemode.extension': '0' })) configuration.set(key, value);
  const blockPoolId = 'BP-client-recovery';
  const nn = new HdfsNameNodeServer({ namespaceDirectory: join(root, 'nn'), blockPoolId, configuration,
    host: '127.0.0.1', port: 0 });
  let dn, client;
  const clients = [];
  try {
    await nn.listen();
    const port = nn.getAddress().port;
    dn = new HdfsDataNodeServer({ dataDirectory: join(root, 'dn'), blockPoolId, configuration,
      nameNode: { host: '127.0.0.1', port, heartbeatIntervalMs: 100 } });
    await dn.listen();
    const connect = async () => {
      const connected = await HdfsNameNodeClient.connect({ host: '127.0.0.1', port, configuration });
      clients.push(connected);
      return connected;
    };
    client = await connect();
    await run(client, connect, configuration);
  } finally {
    for (const connected of clients) connected.close();
    await dn?.close(); await nn.close(); await rm(root, { recursive: true, force: true });
  }
}

it('checksums paginated block maps and reports changed or incomplete maps', async () => {
  await cluster(async (client, _connect, configuration) => {
    const data = Buffer.from(Array.from({ length: 9000 }, (_, i) => i % 251));
    const output = await client.createOutputStream('/file', { blockSize: 4096, replication: 1 });
    try { await output.write(data); await output.close(); } finally { await output.abort(); }
    const expected = await client.getFileChecksum('/file', 7000n);
    const expectedFull = await client.getFileChecksum('/file');
    const located = await client.getBlockLocations('/file', 0n, BigInt(data.length));
    expect(located.blocks.length).toBeGreaterThan(1);
    const original = client.getBlockLocations.bind(client);
    const pages = vi.spyOn(client, 'getBlockLocations').mockImplementation(async (...args) => {
      const page = await original(...args);
      return page === undefined ? undefined : { ...page, blocks: page.blocks.slice(0, 1), lastBlock: undefined };
    });
    try {
      expect(await client.getFileChecksum('/file', 7000n)).toEqual(expected);
      expect(pages.mock.calls.some(([, offset]) => offset > 0n)).toBe(true);
      pages.mockImplementation(async (...args) => {
        const page = await original(...args);
        if (page === undefined) return undefined;
        const [first] = page.blocks;
        return first !== undefined && first.fileOffset + first.numBytes >= BigInt(data.length)
          ? { ...page, blocks: [], lastBlock: first }
          : { ...page, blocks: page.blocks.slice(0, 1), lastBlock: undefined };
      });
      expect(await client.getFileChecksum('/file')).toEqual(expectedFull);
      pages.mockResolvedValue({ ...located, blocks: [], lastBlock: undefined });
      await expect(client.getFileChecksum('/file')).rejects.toThrow(/no progress/);
      pages.mockResolvedValueOnce({ ...located, blocks: located.blocks.slice(0, 1), lastBlock: undefined })
        .mockResolvedValueOnce({ ...located, underConstruction: true });
      await expect(client.getFileChecksum('/file')).rejects.toThrow(/changed while checksumming/);
      pages.mockResolvedValue(undefined);
      await expect(client.getFileChecksum('/file')).rejects.toThrow(/no block locations/);
      await expect(client.readRange('/file')).rejects.toThrow(/no block locations/);
      pages.mockResolvedValue({ ...located, underConstruction: true });
      await expect(client.getFileChecksum('/file')).rejects.toThrow(/under construction/);
      pages.mockResolvedValue({ ...located, blocks: [{ ...located.blocks[0], corrupt: true }], lastBlock: undefined });
      await expect(client.readRange('/file', 0n, 10n)).rejects.toThrow(/marked block.*corrupt/);
      pages.mockResolvedValue({ ...located, blocks: [{ ...located.blocks[0], fileOffset: 1n }], lastBlock: undefined });
      await expect(client.readRange('/file', 0n, 10n)).rejects.toThrow(/gap/);
      pages.mockResolvedValue({ ...located, blocks: [], lastBlock: undefined });
      await expect(client.readRange('/file', 0n, 10n)).rejects.toThrow(/ended/);
    } finally { pages.mockRestore(); }
    configuration.set('dfs.checksum.combine.mode', 'invalid');
    await expect(client.getFileChecksum('/file')).rejects.toThrow(/combine mode/);
    await expect(client.getFileChecksum('/')).rejects.toThrow(/directory/);
    await expect(client.getFileChecksum('/missing')).rejects.toThrow(/does not exist/);
  });
}, 60_000);

it('releases created and appended files when stream initialization fails', async () => {
  await cluster(async (client, connect) => {
    const initial = await client.createOutputStream('/existing', { blockSize: 4096, replication: 1 });
    try { await initial.write('existing'); await initial.close(); } finally { await initial.abort(); }
    const failing = await connect();
    const failure = new Error('Data transfer configuration unavailable');
    const defaults = vi.spyOn(failing, 'getServerDefaults').mockRejectedValue(failure);
    const complete = vi.spyOn(failing, 'complete');
    try {
      await expect(failing.createOutputStream('/created', { blockSize: 4096, replication: 1 })).rejects.toBe(failure);
      expect(complete).toHaveBeenCalledOnce();
      expect((await client.getBlockLocations('/created', 0n, 0n)).underConstruction).toBe(false);
      await expect(failing.appendOutputStream('/existing')).rejects.toBe(failure);
      expect(complete).toHaveBeenCalledTimes(2);
      expect((await client.getBlockLocations('/existing', 0n, 0n)).underConstruction).toBe(false);
      complete.mockResolvedValueOnce(false);
      const error = await failing.createOutputStream('/cleanup-failed', { blockSize: 4096, replication: 1 }).catch(e => e);
      expect(error.message).toMatch(/empty file could not be closed/);
      expect(error.cause).toBeInstanceOf(AggregateError);
      complete.mockRestore();
      const status = await client.getFileInfo('/cleanup-failed');
      expect(await failing.complete('/cleanup-failed', { fileId: status.getFileId() })).toBe(true);
    } finally { defaults.mockRestore(); complete.mockRestore(); }
    expect((await client.readRange('/existing')).toString()).toBe('existing');
  });
}, 60_000);
