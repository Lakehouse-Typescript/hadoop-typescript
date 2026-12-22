import { mkdtemp, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, vi } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { Path, RawLocalFileSystem } from '../src/common/fs/index.js';

const commands = vi.hoisted(() => ({ calls: [], uid: 0, gid: 0, failGetent: false }));
vi.mock('node:child_process', async original => {
  const actual = await original();
  const execFile = () => { throw new Error('Unexpected callback execution'); };
  execFile[Symbol.for('nodejs.util.promisify.custom')] = async (command, args) => {
    commands.calls.push([command, ...args]);
    if (command === 'getent') {
      if (commands.failGetent) throw new Error('Lookup unavailable');
      return { stdout: args[0] === 'passwd' ? `worker:x:${commands.uid}:` : `staff:x:${commands.gid}:` };
    }
    if (command === 'id') return { stdout: args[0] === '-u' ? String(commands.uid) : 'worker\n' };
    if (command === 'dscl') return { stdout: `PrimaryGroupID: ${commands.gid}\n` };
    if (command === 'dscacheutil') return { stdout: 'name: staff\n' };
    throw new Error('Unexpected command');
  };
  return { ...actual, execFile };
});

async function onPlatform(platform, work) {
  const descriptor = Object.getOwnPropertyDescriptor(process, 'platform');
  try {
    Object.defineProperty(process, 'platform', { ...descriptor, value: platform });
    return await work();
  } finally { Object.defineProperty(process, 'platform', descriptor); }
}

it.skipIf(process.platform !== 'linux')('resolves local owners and groups across platform lookup paths', async () => {
  const root = await mkdtemp(join(tmpdir(), 'local-identity-'));
  const file = join(root, 'file');
  const filesystem = () => new RawLocalFileSystem(new Configuration({ loadDefaults: false }));
  try {
    await writeFile(file, 'data');
    const metadata = await stat(file);
    commands.uid = metadata.uid; commands.gid = metadata.gid; commands.calls.length = 0; commands.failGetent = false;
    await onPlatform('darwin', async () => {
      const fs = filesystem();
      const status = await fs.getFileStatus(new Path(file));
      expect([status.getOwner(), status.getGroup()]).toEqual(['worker', 'staff']);
      await fs.setOwner(new Path(file), 'worker', 'staff');
    });
    expect(commands.calls.some(call => call[0] === 'dscl')).toBe(true);
    expect(commands.calls.some(call => call[0] === 'dscacheutil')).toBe(true);
    commands.calls.length = 0;
    await onPlatform('win32', async () => {
      const fs = filesystem();
      expect(await fs.localName(BigInt(commands.uid), 'user')).toBe(String(commands.uid));
      expect(await fs.localName(BigInt(commands.gid), 'group')).toBe(String(commands.gid));
    });
    expect(commands.calls).toEqual([]);
    commands.failGetent = true;
    await onPlatform('linux', async () => {
      const fs = filesystem();
      expect(await fs.localName(BigInt(commands.uid), 'user')).toBe('worker');
      expect(await fs.localName(BigInt(commands.gid), 'group')).toBe(String(commands.gid));
      await expect(fs.setOwner(new Path(file), undefined, 'unknown')).rejects.toThrow(/resolve local group/);
    });
  } finally {
    commands.failGetent = false;
    await rm(root, { recursive: true, force: true });
  }
});
