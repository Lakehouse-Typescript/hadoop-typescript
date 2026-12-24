/**
 * Compares the UTF-8 bytes of file names in the order that HDFS lists them. Java compares signed bytes, so names
 * that start with a non-ASCII character come before all others.
 */
export function compareHdfsNames(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index += 1) {
    if (left[index] !== right[index]) return (left[index]! ^ 0x80) - (right[index]! ^ 0x80);
  }
  return left.length - right.length;
}
