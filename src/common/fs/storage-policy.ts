export interface BlockStoragePolicy {
  readonly id: number;
  readonly name: string;
  readonly storageTypes: readonly number[];
  readonly creationFallbacks: readonly number[];
  readonly replicationFallbacks: readonly number[];
}
