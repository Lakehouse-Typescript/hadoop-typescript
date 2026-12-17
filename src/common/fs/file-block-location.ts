export interface FileBlockLocation {
  readonly hosts: readonly string[];
  readonly offset: bigint;
  readonly length: bigint;
  readonly names?: readonly string[];
  readonly cachedHosts?: readonly string[];
  readonly topologyPaths?: readonly string[];
  readonly storageIds?: readonly string[];
  readonly storageTypes?: readonly string[];
  readonly corrupt?: boolean;
}
