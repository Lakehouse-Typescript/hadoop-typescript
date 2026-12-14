import { Configuration } from '../config/configuration.js';
import { IOException } from './errors.js';
import { NullWritable } from './null-writable.js';
import type { Writable } from './writable.js';

export type WritableClass<T extends Writable = Writable> = Function & { readonly prototype: T };
export type WritableFactory<T extends Writable = Writable> = (configuration: Configuration) => T;
export type WritableFactoryRegistry = ReadonlyMap<Function, WritableFactory>;

let defaultConfiguration: Configuration | undefined;

/** Creates Writable instances and applies their Hadoop configuration. */
export class WritableFactories {
  static readonly #factories = new Map<Function, WritableFactory>([
    [NullWritable, () => NullWritable.get()],
  ]);

  static setFactory<T extends Writable>(valueClass: WritableClass<T>, factory: WritableFactory<T>): void {
    this.#factories.set(valueClass, factory as WritableFactory);
  }

  static getFactory<T extends Writable>(valueClass: WritableClass<T>): WritableFactory<T> | undefined {
    return this.#factories.get(valueClass) as WritableFactory<T> | undefined;
  }

  static removeFactory(valueClass: Function): void {
    if (valueClass !== NullWritable) this.#factories.delete(valueClass);
  }

  static newInstance<T extends Writable>(
    valueClass: WritableClass<T>,
    configuration?: Configuration,
    factories?: WritableFactoryRegistry,
  ): T {
    const effectiveConfiguration = configuration ?? getDefaultConfiguration();
    const factory = factories?.get(valueClass) ?? this.#factories.get(valueClass);
    let writable: T;
    try {
      writable = factory === undefined
        ? Reflect.construct(valueClass, []) as T
        : factory(effectiveConfiguration) as T;
    } catch (error) {
      throw new IOException(`Could not create Writable ${valueClass.name}`, { cause: error });
    }

    const configurable = writable as T & { setConf?: (value: Configuration) => void };
    configurable.setConf?.(effectiveConfiguration);
    return writable;
  }
}

function getDefaultConfiguration(): Configuration {
  defaultConfiguration ??= new Configuration();
  return defaultConfiguration;
}
