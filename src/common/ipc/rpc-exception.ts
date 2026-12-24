import { IOException } from '../io/errors.js';

const javaExceptionNames = new Map<string, string>([
  ['IOException', 'java.io.IOException'],
  ['HadoopIOException', 'java.io.IOException'],
  ['EOFException', 'java.io.EOFException'],
  ['UTFDataFormatException', 'java.io.UTFDataFormatException'],
  ['ChecksumException', 'org.apache.hadoop.fs.ChecksumException'],
  ['FileNotFoundException', 'java.io.FileNotFoundException'],
  ['FileAlreadyExistsException', 'org.apache.hadoop.fs.FileAlreadyExistsException'],
  ['ParentNotDirectoryException', 'org.apache.hadoop.fs.ParentNotDirectoryException'],
  ['DirectoryNotEmptyException', 'org.apache.hadoop.fs.PathIsNotEmptyDirectoryException'],
  ['AccessControlException', 'org.apache.hadoop.security.AccessControlException'],
  ['QuotaExceededException', 'org.apache.hadoop.hdfs.protocol.QuotaExceededException'],
  ['InvalidRequestException', 'org.apache.hadoop.fs.InvalidRequestException'],
  ['SafeModeException', 'org.apache.hadoop.hdfs.server.namenode.SafeModeException'],
  ['UnsupportedFileSystemException', 'org.apache.hadoop.fs.UnsupportedFileSystemException'],
  ['UnsupportedOperationException', 'java.lang.UnsupportedOperationException'],
  ['IllegalArgumentException', 'java.lang.IllegalArgumentException'],
  ['ClassNotFoundException', 'java.lang.ClassNotFoundException'],
  ['RangeError', 'java.lang.IllegalArgumentException'],
  ['TypeError', 'java.lang.IllegalArgumentException'],
]);

export function getHadoopRpcExceptionClassName(error: unknown): string {
  if (!(error instanceof Error)) return 'java.io.IOException';
  if (/^(?:java|javax|org)\./.test(error.name)) return error.name;
  return javaExceptionNames.get(error.name)
    ?? (error instanceof IOException ? 'java.io.IOException' : 'java.lang.RuntimeException');
}
