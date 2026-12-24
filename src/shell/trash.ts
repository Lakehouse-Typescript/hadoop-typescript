import { randomUUID } from 'node:crypto';
import { IOException } from '../common/io/errors.js';
import { FsPermission, HadoopIOException, Path, type FileSystem } from '../common/fs/index.js';
import { HdfsFileSystem } from '../hdfs/client/hdfs-file-system.js';
import { WebHdfsFileSystem } from '../hdfs/client/webhdfs-file-system.js';
import { RenameOption } from '../hdfs/protocol/rename.js';
import { FileSystemPool, formatDate, isWithin, type ShellLocation } from './common.js';

const minuteMs = 60_000;
const maximumCheckpointAttempts = 1000;

/** Reads the trash interval in minutes, preferring the NameNode's setting. */
async function getTrashInterval(pool: FileSystemPool, fs: FileSystem): Promise<number> {
  const interval = pool.configuration.getFloat('fs.trash.interval', 0);
  if (!(fs instanceof HdfsFileSystem || fs instanceof WebHdfsFileSystem)) return interval;
  try {
    const serverInterval = (await fs.getServerDefaults()).trashInterval;
    return serverInterval === 0n ? interval : Number(serverInterval);
  } catch (error) {
    if (!(error instanceof IOException)) throw error;
    return interval;
  }
}

/**
 * Deletes trash checkpoints older than the trash interval, then turns the
 * current trash into a checkpoint. `immediate` deletes every checkpoint.
 */
export async function expungeTrash(pool: FileSystemPool, fs: FileSystem, immediate: boolean): Promise<void> {
  const intervalMs = await getTrashInterval(pool, fs) * minuteMs;
  const now = Date.now();
  for (const root of await fs.getTrashRoots(false)) {
    if (immediate) await checkpointTrash(fs, root.getPath(), now);
    for (const status of await fs.listStatus(root.getPath())) {
      const createdAt = parseCheckpointTime(status.getPath().getName());
      if (createdAt === undefined || (!immediate && now - intervalMs <= createdAt)) continue;
      if (!await fs.delete(status.getPath(), true)) {
        throw new HadoopIOException('Could not delete trash checkpoint: ' + status.getPath());
      }
    }
    if (!immediate) await checkpointTrash(fs, root.getPath(), now);
  }
}

async function checkpointTrash(fs: FileSystem, root: Path, time: number): Promise<void> {
  const current = new Path(root, 'Current');
  if (!await fs.exists(current)) return;
  const name = formatDate(BigInt(time), true).slice(2).replace(/\D/g, '');
  for (let attempt = 0; attempt < maximumCheckpointAttempts; attempt += 1) {
    const checkpoint = new Path(root, attempt === 0 ? name : name + '-' + attempt);
    if (await fs.exists(checkpoint)) continue;
    if (!await fs.rename(current, checkpoint)) throw new HadoopIOException('Could not checkpoint trash: ' + checkpoint);
    return;
  }
  throw new HadoopIOException('Could not checkpoint trash: ' + new Path(root, name));
}

/** Parses Hadoop's local-time yyMMddHHmmss and yyMMddHHmm checkpoint names. */
function parseCheckpointTime(name: string): number | undefined {
  const match = /^(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})?(?:-\d+)?$/.exec(name);
  if (match === null) return undefined;
  const [year, month, day, hour, minute, second] = match.slice(1).map((part) => Number(part ?? 0)) as
    [number, number, number, number, number, number];
  if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) return undefined;
  const time = new Date(2000 + year, month - 1, day, hour, minute, second);
  // Java reads two-digit years more than 20 years ahead as the previous century.
  if (time.getFullYear() > new Date().getFullYear() + 20) time.setFullYear(1900 + year);
  return time.getTime();
}

export async function moveToTrash(pool: FileSystemPool, source: ShellLocation): Promise<Path | undefined> {
  let physical = source;
  const parent = source.path.getParent();
  if (parent !== undefined) {
    const resolvedParent = await source.fs.resolvePath(parent);
    physical = pool.location(new Path(resolvedParent, source.path.getName()));
  }
  const interval = await getTrashInterval(pool, physical.fs);
  if (interval <= 0) return undefined;
  const root = pool.location(await source.fs.getTrashRoot(source.path));
  if (physical.fs !== root.fs) {
    throw new HadoopIOException('Trash root is on a different filesystem: ' + root.path);
  }
  if (isWithin(root.path, physical.path)) return undefined;
  if (isWithin(physical.path, root.path)) {
    throw new HadoopIOException('Cannot move a directory containing its trash root: ' + source.path);
  }
  const current = new Path(root.path, 'Current');
  let target = Path.mergePaths(current, new Path(null, null, physical.path.toUri().path));
  const targetParent = target.getParent();
  if (targetParent === undefined || !await root.fs.mkdirs(targetParent, new FsPermission(0o700))) {
    throw new HadoopIOException('Could not create trash directory for ' + source.path);
  }
  while (await root.fs.exists(target)) target = target.suffix('.' + randomUUID());
  const renamed = physical.fs instanceof HdfsFileSystem || physical.fs instanceof WebHdfsFileSystem
    ? await physical.fs.rename(physical.path, target, [RenameOption.TO_TRASH])
    : await physical.fs.rename(physical.path, target);
  if (!renamed) throw new HadoopIOException('Could not move path to trash: ' + source.path);
  return target;
}
