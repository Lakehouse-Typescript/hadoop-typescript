/** Sentinel used by HDFS setQuota calls to leave a quota unchanged. */
export const HDFS_QUOTA_DONT_SET = 0x7fff_ffff_ffff_ffffn;

/** Sentinel used by HDFS setQuota calls to clear a quota. */
export const HDFS_QUOTA_RESET = -1n;
