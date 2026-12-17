import { randomUUID } from 'node:crypto';
import { IOException } from '../common/io/errors.js';
import { FsPermission, HadoopIOException, Path } from '../common/fs/index.js';
import { HdfsFileSystem } from '../hdfs/client/hdfs-file-system.js';
import { WebHdfsFileSystem } from '../hdfs/client/webhdfs-file-system.js';
import { RenameOption } from '../hdfs/protocol/rename.js';
import { FileSystemPool, isWithin, type ShellLocation } from './common.js';

export async function moveToTrash(pool: FileSystemPool, source: ShellLocation): Promise<Path | undefined> {
  let interval = pool.configuration.getFloat('fs.trash.interval', 0);
  let physical = source;
  const parent = source.path.getParent();
  if (parent !== undefined) {
    const resolvedParent = await source.fs.resolvePath(parent);
    physical = pool.location(new Path(resolvedParent, source.path.getName()));
  }
  if (physical.fs instanceof HdfsFileSystem || physical.fs instanceof WebHdfsFileSystem) {
    try {
      const serverInterval = (await physical.fs.getServerDefaults()).trashInterval;
      if (serverInterval !== 0n) interval = Number(serverInterval);
    } catch (error) {
      if (!(error instanceof IOException)) throw error;
    }
  }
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
