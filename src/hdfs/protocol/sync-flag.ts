export enum HdfsSyncFlag {
  UPDATE_LENGTH = 'UPDATE_LENGTH',
  END_BLOCK = 'END_BLOCK',
}

export function hdfsSyncFlags(flags: Iterable<HdfsSyncFlag>): ReadonlySet<HdfsSyncFlag> {
  const result = new Set(flags);
  for (const flag of result) {
    if (flag !== HdfsSyncFlag.UPDATE_LENGTH && flag !== HdfsSyncFlag.END_BLOCK) {
      throw new RangeError(`Invalid HDFS sync flag: ${flag}`);
    }
  }
  return result;
}
