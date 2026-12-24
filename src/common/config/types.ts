export type ConfigurationLayer = 'core' | 'hdfs' | 'yarn' | 'mapreduce';

export type ConfigurationTimeUnit = 'ns' | 'us' | 'ms' | 's' | 'm' | 'h' | 'd';

export interface ConfigurationOptions {
  loadDefaults?: boolean;
  layers?: readonly ConfigurationLayer[];
  confDir?: string;
  environment?: Readonly<Record<string, string | undefined>>;
  systemProperties?: Readonly<Record<string, string | undefined>>;
}

export interface ConfigurationEntry {
  readonly name: string;
  readonly value: string;
  readonly final: boolean;
  readonly sources: readonly string[];
}

export type ConfigurationResource =
  | { readonly kind: 'file'; readonly path: string; readonly name?: string }
  | { readonly kind: 'xml'; readonly xml: string; readonly name: string };

export interface ParsedConfigurationProperty {
  readonly name: string;
  readonly value: string | undefined;
  readonly final: boolean;
  readonly sources: readonly string[];
}
