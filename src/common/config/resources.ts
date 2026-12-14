import type { ConfigurationLayer } from './types.js';

export const DEFAULT_RESOURCES: Readonly<Record<ConfigurationLayer, readonly string[]>> = {
  core: ['core-default.xml', 'core-site.xml'],
  hdfs: [
    'hdfs-default.xml',
    'hdfs-rbf-default.xml',
    'hdfs-site.xml',
    'hdfs-rbf-site.xml',
  ],
  yarn: [
    'yarn-default.xml',
    'capacity-scheduler-default.xml',
    'yarn-site.xml',
    'capacity-scheduler.xml',
    'resource-types.xml',
  ],
  mapreduce: [
    'mapred-default.xml',
    'mapred-site.xml',
    'yarn-default.xml',
    'capacity-scheduler-default.xml',
    'yarn-site.xml',
    'capacity-scheduler.xml',
    'resource-types.xml',
  ],
};
