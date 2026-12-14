export interface FileBlockLocation {
  readonly hosts: readonly string[];
  readonly offset: bigint;
  readonly length: bigint;
}
