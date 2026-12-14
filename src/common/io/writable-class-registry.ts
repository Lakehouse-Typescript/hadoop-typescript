import { IOException } from './errors.js';
import type { Writable } from './writable.js';
import type { WritableClass } from './writable-factories.js';

export interface WritableClassRegistration<T extends Writable = Writable> {
  readonly className: string;
  readonly valueClass: WritableClass<T>;
  readonly classId?: number;
}

/** Maps Hadoop class names and fixed Writable IDs to TypeScript constructors. */
export class WritableClassRegistry {
  readonly #classesByName = new Map<string, WritableClass>();
  readonly #namesByClass = new Map<Function, string>();
  readonly #classesById = new Map<number, WritableClass>();
  readonly #idsByClass = new Map<Function, number>();

  constructor(registrations: readonly WritableClassRegistration[] = []) {
    for (const registration of registrations) {
      this.register(registration.className, registration.valueClass, registration.classId);
    }
  }

  register<T extends Writable>(
    className: string,
    valueClass: WritableClass<T>,
    classId?: number,
  ): this {
    if (className.trim().length === 0) throw new RangeError('Writable class name must not be empty');
    const existingClass = this.#classesByName.get(className);
    if (existingClass !== undefined && existingClass !== valueClass) {
      throw new IOException(`Writable class name ${className} is already registered`);
    }
    const existingName = this.#namesByClass.get(valueClass);
    if (existingName !== undefined && existingName !== className) {
      throw new IOException(`Writable ${valueClass.name} is already registered as ${existingName}`);
    }

    if (classId !== undefined) {
      if (!Number.isInteger(classId) || classId < -127 || classId > -1) {
        throw new RangeError(`Fixed Writable class ID must be between -127 and -1: ${classId}`);
      }
      const existingIdClass = this.#classesById.get(classId);
      if (existingIdClass !== undefined && existingIdClass !== valueClass) {
        throw new IOException(`Writable class ID ${classId} is already registered`);
      }
      const existingClassId = this.#idsByClass.get(valueClass);
      if (existingClassId !== undefined && existingClassId !== classId) {
        throw new IOException(`Writable ${valueClass.name} is already registered with ID ${existingClassId}`);
      }
      this.#classesById.set(classId, valueClass);
      this.#idsByClass.set(valueClass, classId);
    }

    this.#classesByName.set(className, valueClass);
    this.#namesByClass.set(valueClass, className);
    return this;
  }

  getClassName(valueClass: Function): string | undefined {
    return this.#namesByClass.get(valueClass);
  }

  getClass(className: string): WritableClass | undefined {
    return this.#classesByName.get(className);
  }

  getClassById(classId: number): WritableClass | undefined {
    return this.#classesById.get(classId);
  }

  getClassId(valueClass: Function): number | undefined {
    return this.#idsByClass.get(valueClass);
  }

  clone(): WritableClassRegistry {
    const clone = new WritableClassRegistry();
    for (const [className, valueClass] of this.#classesByName) {
      clone.register(className, valueClass, this.#idsByClass.get(valueClass));
    }
    return clone;
  }

  entries(): IterableIterator<readonly [string, WritableClass]> {
    return this.#classesByName.entries();
  }
}

export const GLOBAL_WRITABLE_CLASS_REGISTRY = new WritableClassRegistry();
