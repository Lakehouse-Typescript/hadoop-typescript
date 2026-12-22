import { expect, it } from 'vitest';
import { ClassNotFoundException, MapReduceClassRegistry } from '../src/mapreduce/class-registry.js';
import { Mapper, Reducer } from '../src/mapreduce/classes.js';

it('keeps class names and roles consistent across registration and cloning', () => {
  class FirstMapper extends Mapper {}
  class SecondMapper extends Mapper {}
  class CustomReducer extends Reducer {}
  class Comparator { compare() { return 0; } }
  const registry = new MapReduceClassRegistry(false);

  expect(() => registry.register(' ', 'mapper', FirstMapper)).toThrow(/empty/);
  expect(() => registry.register('wrong', 'mapper', CustomReducer)).toThrow(/mapper contract/);
  expect(() => registry.register('wrong', 'writable', FirstMapper)).toThrow(/writable contract/);
  expect(() => registry.register('wrong', 'comparator', FirstMapper)).toThrow(/comparator contract/);
  registry.register(' first ', 'mapper', FirstMapper).register('first', 'mapper', FirstMapper);
  expect(() => registry.register('first', 'mapper', SecondMapper)).toThrow(/already registered/);
  expect(() => registry.register('other', 'mapper', FirstMapper)).toThrow(/already registered/);
  expect(registry.getClass(' first ', 'mapper')).toBe(FirstMapper);
  expect(registry.getClassName(FirstMapper, 'mapper')).toBe('first');
  expect(() => registry.getClass('first', 'reducer')).toThrow(ClassNotFoundException);
  expect(() => registry.getClassName(FirstMapper, 'reducer')).toThrow(ClassNotFoundException);
  expect(() => registry.getClassName(SecondMapper, 'mapper')).toThrow(ClassNotFoundException);

  const clone = registry.clone();
  clone.register('compare', 'comparator', Comparator);
  expect([...registry.entries()]).toEqual([['first', 'mapper', FirstMapper]]);
  expect([...clone.entries()]).toEqual([['first', 'mapper', FirstMapper], ['compare', 'comparator', Comparator]]);
});
