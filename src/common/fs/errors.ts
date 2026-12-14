import { IOException } from '../io/errors.js';

export class HadoopIOException extends IOException {}

export class FileNotFoundException extends HadoopIOException {}

export class FileAlreadyExistsException extends HadoopIOException {}

export class ParentNotDirectoryException extends HadoopIOException {}

export class DirectoryNotEmptyException extends HadoopIOException {}

export class AccessControlException extends HadoopIOException {}

export class QuotaExceededException extends HadoopIOException {}

export class SafeModeException extends HadoopIOException {}

export class UnsupportedFileSystemException extends HadoopIOException {}

export class UnsupportedOperationException extends HadoopIOException {}

export class IllegalArgumentException extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}
