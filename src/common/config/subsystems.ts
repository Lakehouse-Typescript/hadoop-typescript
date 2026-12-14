import { Configuration } from './configuration.js';
import type { ConfigurationLayer, ConfigurationOptions } from './types.js';

const allLayers: readonly ConfigurationLayer[] = ['core', 'hdfs', 'yarn', 'mapreduce'];

export class HadoopConfiguration extends Configuration {
  constructor(options: ConfigurationOptions = {}) {
    super({ ...options, layers: options.layers ?? allLayers });
  }
}

export class HdfsConfiguration extends Configuration {
  constructor(options: ConfigurationOptions = {}) {
    super({ ...options, layers: options.layers ?? ['core', 'hdfs'] });
  }
}

export class YarnConfiguration extends Configuration {
  constructor(options: ConfigurationOptions = {}) {
    super({ ...options, layers: options.layers ?? ['core', 'yarn'] });
  }
}

export class MapReduceConfiguration extends Configuration {
  constructor(options: ConfigurationOptions = {}) {
    super({ ...options, layers: options.layers ?? ['core', 'mapreduce'] });
  }
}
