import type { Configuration } from '../../common/config/configuration.js';
import { HadoopIOException } from '../../common/fs/errors.js';
import type { MapReduceClassRegistry } from '../class-registry.js';
import type { HadoopInputSplit } from './job-split-writer.js';

/** Construct a registered Writable split for reading a job's split files. */
export function createRegisteredInputSplit(
  registry: MapReduceClassRegistry, className: string, configuration?: Configuration,
): HadoopInputSplit {
  const valueClass = registry.getClass(className, 'writable');
  let split: HadoopInputSplit;
  try {
    split = Reflect.construct(valueClass, []) as HadoopInputSplit;
  } catch (cause) {
    throw new HadoopIOException('Input split needs a no argument constructor: ' + className, { cause });
  }
  if (split.className !== className || typeof split.getLength !== 'function' || typeof split.getLocations !== 'function'
    || typeof split.readFields !== 'function' || typeof split.write !== 'function') {
    throw new HadoopIOException('Registered class is not an input split: ' + className);
  }
  const configurable = split as HadoopInputSplit & { setConf?: (configuration: Configuration) => void };
  if (configuration !== undefined) configurable.setConf?.(configuration);
  return split;
}
