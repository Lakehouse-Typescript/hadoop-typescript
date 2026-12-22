import { describe, expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import {
  ArrayWritable, DataInputBuffer, DataOutputBuffer, GenericWritable, IntWritable, IOException,
  MapWritable, ObjectWritable, ObjectWritableTypeRegistry, ObjectWritableTypes,
  SerializationFactory, SortedMapWritable, Text, TwoDArrayWritable, WritableClassRegistry,
  WritableComparator, WritableFactories, WritableSerialization, WritableUtils,
} from '../src/common/io/index.js';

const inputOf = (...values) => new DataInputBuffer(WritableUtils.toByteArray(...values));

describe('Writable collections', () => {
  it('round trips ragged arrays and supports defensive copies', () => {
    const array = new ArrayWritable(Text, [new Text('one'), new Text('two')]);
    expect(array.getValueClass()).toBe(Text);
    expect(array.toStrings()).toEqual(['one', 'two']);
    array.toArray().pop();
    expect(array.get()).toHaveLength(2);
    const copy = new ArrayWritable(Text);
    copy.readFields(inputOf(array));
    expect(copy.toStrings()).toEqual(['one', 'two']);
    copy.set([new Text('three')]);
    expect(copy.toString()).toContain('three');
    const rows = new TwoDArrayWritable(IntWritable, [[new IntWritable(1)], [], [new IntWritable(2), new IntWritable(3)]]);
    const restored = new TwoDArrayWritable(IntWritable);
    restored.readFields(inputOf(rows));
    expect(restored.getValueClass()).toBe(IntWritable);
    expect(restored.toArray().map(row => row.map(v => v.get()))).toEqual([[1], [], [2, 3]]);
    restored.toArray()[0].pop();
    expect(restored.get()[0]).toHaveLength(1);
    restored.set([]);
    expect(restored.get()).toEqual([]);
    expect(() => new ArrayWritable(undefined)).toThrow(TypeError);
    expect(() => new TwoDArrayWritable(undefined)).toThrow(TypeError);
    const bad = new DataOutputBuffer();
    bad.writeInt(-1);
    expect(() => copy.readFields(new DataInputBuffer(bad.toBuffer()))).toThrow(IOException);
    expect(() => restored.readFields(new DataInputBuffer(bad.toBuffer()))).toThrow(IOException);
  });

  it('serializes maps with fixed and registered custom class IDs', () => {
    class CustomText extends Text {}
    const registry = new WritableClassRegistry().register('example.CustomText', CustomText);
    const map = new MapWritable({ classRegistry: registry });
    map.put(new Text('a'), new IntWritable(1));
    map.putAll([[new Text('b'), new CustomText('value')]]);
    expect(map.size()).toBe(2);
    expect(map.containsKey(new Text('a'))).toBe(true);
    expect(map.containsValue(new IntWritable(1))).toBe(true);
    expect(map.put(new Text('a'), new IntWritable(2)).get()).toBe(1);
    expect(map.get(new Text('missing'))).toBeUndefined();
    expect(map.entrySet()).toHaveLength(2);
    expect(map.keySet()).toHaveLength(2);
    expect(map.values()).toHaveLength(2);
    const restored = new MapWritable({ classRegistry: registry });
    restored.readFields(inputOf(map));
    expect(restored.equals(map)).toBe(true);
    expect(restored.hashCode()).toBe(map.hashCode());
    expect(restored.toString()).toContain('a=2');
    expect(restored.remove(new Text('a')).get()).toBe(2);
    expect(restored.remove(new Text('a'))).toBeUndefined();
    expect(restored.equals(map)).toBe(false);
    restored.clear();
    expect(restored.isEmpty()).toBe(true);
    expect(() => new MapWritable().put(new Text('x'), new CustomText('x'))).toThrow(IOException);
    expect(() => new MapWritable().readFields(inputOf(map))).toThrow(IOException);
    expect(() => new MapWritable().readFields(new DataInputBuffer(Buffer.from([0xff])))).toThrow(IOException);
    expect(() => new MapWritable().readFields(new DataInputBuffer(Buffer.from([0, 0, 0, 0, 1, 0])))).toThrow(IOException);
  });

  it('orders sorted maps and provides bounded views', () => {
    const map = new SortedMapWritable();
    expect(() => map.firstKey()).toThrow(RangeError);
    expect(() => map.lastKey()).toThrow(RangeError);
    for (const key of ['c', 'a', 'd', 'b']) map.put(new Text(key), new IntWritable(key.charCodeAt(0)));
    expect(map.keySet().map(String)).toEqual(['a', 'b', 'c', 'd']);
    expect(String(map.firstKey())).toBe('a');
    expect(String(map.lastKey())).toBe('d');
    expect(map.comparator()).toBeUndefined();
    expect(map.headMap(new Text('c')).keySet().map(String)).toEqual(['a', 'b']);
    expect(map.subMap(new Text('b'), new Text('d')).keySet().map(String)).toEqual(['b', 'c']);
    expect(map.tailMap(new Text('c')).keySet().map(String)).toEqual(['c', 'd']);
    expect(() => map.subMap(new Text('z'), new Text('a'))).toThrow(RangeError);
    const copy = new SortedMapWritable();
    copy.readFields(inputOf(map));
    expect(copy.equals(map)).toBe(true);
    expect(copy.hashCode()).toBe(map.hashCode());
  });

  it('keeps identity hashes stable for writables without a hash implementation', () => {
    const value = new ArrayWritable(Text, [new Text('one')]);
    const first = new MapWritable(), second = new MapWritable();
    first.put(new Text('key'), value);
    second.put(new Text('key'), value);
    const hash = first.hashCode();
    expect(first.hashCode()).toBe(hash);
    expect(second.hashCode()).toBe(hash);
    expect(first.equals(second)).toBe(true);
    second.put(new Text('key'), new ArrayWritable(Text, [new Text('one')]));
    expect(second.equals(first)).toBe(false);
    expect(second.hashCode()).not.toBe(hash);
  });

  it('serializes registered GenericWritable types and rejects unknown ones', () => {
    class Variant extends GenericWritable {
      getTypes() { return [Text, IntWritable]; }
    }
    const value = new Variant();
    expect(value.toString()).toContain('(null)');
    expect(() => value.write(new DataOutputBuffer())).toThrow(IOException);
    value.set(new IntWritable(42));
    const copy = new Variant();
    copy.readFields(inputOf(value));
    expect(copy.get().get()).toBe(42);
    expect(copy.toString()).toContain('IntWritable');
    expect(() => value.set(new MapWritable())).toThrow(IOException);
    expect(() => copy.readFields(new DataInputBuffer(Buffer.from([255])))).toThrow(IOException);
    const conf = new Configuration();
    copy.setConf(conf);
    expect(copy.getConf()).toBe(conf);
  });
});

describe('Writable creation and comparison', () => {
  it('registers classes and factories with collision checks', () => {
    class Special extends Text {
      setConf(conf) { this.conf = conf; }
    }
    const registry = new WritableClassRegistry([{ className: 'example.Special', valueClass: Special, classId: -1 }]);
    expect(registry.getClass('example.Special')).toBe(Special);
    expect(registry.getClassById(-1)).toBe(Special);
    expect(registry.getClassName(Special)).toBe('example.Special');
    expect(registry.getClassId(Special)).toBe(-1);
    expect([...registry.clone().entries()]).toHaveLength(1);
    expect(() => registry.register('', Text)).toThrow(RangeError);
    expect(() => registry.register('other', Special)).toThrow(IOException);
    expect(() => registry.register('example.Special', Text)).toThrow(IOException);
    expect(() => registry.register('other', Text, -1)).toThrow(IOException);
    expect(() => registry.register('other', Text, 0)).toThrow(RangeError);
    const conf = new Configuration();
    WritableFactories.setFactory(Special, () => new Special('factory'));
    try {
      expect(WritableFactories.getFactory(Special)).toBeTypeOf('function');
      const instance = WritableFactories.newInstance(Special, conf);
      expect(instance.toString()).toBe('factory');
      expect(instance.conf).toBe(conf);
      const overridden = WritableFactories.newInstance(Special, conf, new Map([[Special, () => new Special('override')]]));
      expect(overridden.toString()).toBe('override');
    } finally {
      WritableFactories.removeFactory(Special);
    }
    expect(WritableFactories.getFactory(Special)).toBeUndefined();
    class Broken { constructor() { throw new Error('broken'); } }
    expect(() => WritableFactories.newInstance(Broken)).toThrow(IOException);
  });

  it('compares values and serialized keys and registers comparators', () => {
    class Key extends IntWritable {}
    const comparator = new WritableComparator(Key);
    const a = new Key(1), b = new Key(2);
    expect(comparator.getKeyClass()).toBe(Key);
    expect(comparator.newKey()).toBeInstanceOf(Key);
    expect(comparator.compare(a, b)).toBeLessThan(0);
    const left = WritableUtils.toByteArray(a), right = WritableUtils.toByteArray(b);
    expect(comparator.compare(left, 0, left.length, right, 0, right.length)).toBeLessThan(0);
    WritableComparator.define(Key, comparator);
    const conf = new Configuration();
    expect(WritableComparator.get(Key, conf)).toBe(comparator);
    expect(comparator.getConf()).toBe(conf);
    expect(WritableComparator.get(IntWritable).newKey()).toBeInstanceOf(IntWritable);
    expect(() => new WritableComparator().newKey()).toThrow(IOException);
    expect(() => new WritableComparator().compareRaw(left, 0, 4, right, 0, 4)).toThrow(IOException);
    const out = new DataOutputBuffer();
    out.writeFloat(1.5);
    out.writeDouble(2.25);
    expect(WritableComparator.readFloat(out.toBuffer(), 0)).toBe(1.5);
    expect(WritableComparator.readDouble(out.toBuffer(), 4)).toBe(2.25);
    const vint = WritableUtils.toByteArray(new IntWritable(0));
    expect(WritableComparator.readVInt(Buffer.from([0x8f, 0x80]), 0)).toBe(128);
    expect(WritableComparator.readVLong(Buffer.from([0xff]), 0)).toBe(-1n);
    expect(WritableComparator.hashBytes(vint, 0, vint.length)).toBe(new IntWritable(0).hashCode() + 31 ** 4);
  });

  it('opens, reuses and closes writable serialization streams', () => {
    const factory = new SerializationFactory();
    expect(factory.getSerialization(String)).toBeUndefined();
    const serialization = factory.getSerialization(Text);
    expect(serialization).toBeInstanceOf(WritableSerialization);
    const serializer = factory.getSerializer(Text);
    const deserializer = factory.getDeserializer(Text);
    expect(() => serializer.serialize(new Text())).toThrow(IOException);
    expect(() => deserializer.deserialize()).toThrow(IOException);
    const out = new DataOutputBuffer();
    serializer.open(out);
    serializer.serialize(new Text('hello'));
    expect(() => serializer.serialize({})).toThrow(TypeError);
    serializer.close();
    deserializer.open(new DataInputBuffer(out.toBuffer()));
    const reused = new Text();
    expect(deserializer.deserialize(reused)).toBe(reused);
    expect(reused.toString()).toBe('hello');
    deserializer.close();
    expect(() => deserializer.deserialize()).toThrow(IOException);
    const conf = new Configuration({ loadDefaults: false });
    conf.set('io.serializations', '');
    expect(new SerializationFactory(conf).getSerializer(Text)).toBeUndefined();
  });
});

describe('ObjectWritable', () => {
  it.each([
    ['boolean', true, true], ['byte', -128, -128], ['char', '漢', 0x6f22],
    ['char', 65, 65], ['short', -30000, -30000], ['int', -2147483648, -2147483648],
    ['long', -(1n << 63n), -(1n << 63n)], ['float', 1.5, 1.5], ['double', Math.PI, Math.PI],
    ['string', 'hello 😀', 'hello 😀'], ['void', null, null],
  ])('round trips Java %s', (type, value, expected) => {
    const object = new ObjectWritable(value, ObjectWritableTypes[type]);
    const copy = new ObjectWritable();
    copy.readFields(inputOf(object));
    expect(copy.get()).toEqual(expected);
    expect(copy.getDeclaredClass()).toBe(ObjectWritableTypes[type].className);
    expect(copy.getDeclaredType().kind).toBe(ObjectWritableTypes[type].kind);
    expect(copy.toString()).toContain('OW[');
  });

  it('round trips inferred, array, writable, enum and protobuf types', () => {
    const enumType = ObjectWritableTypes.enum('example.Color', value => String(value), name => name);
    const protoType = ObjectWritableTypes.protobuf('example.Message', value => Buffer.from(value), bytes => Buffer.from(bytes).toString());
    const types = new ObjectWritableTypeRegistry([enumType, protoType]);
    const options = { typeRegistry: types };
    const cases = [
      [true, undefined, true], ['abc', undefined, 'abc'], [7n, undefined, 7n],
      [new Text('value'), undefined, new Text('value')],
      [[0, 128, 255], ObjectWritableTypes.array(ObjectWritableTypes.byte), [0, -128, -1]],
      [['a', 'b'], ObjectWritableTypes.array(ObjectWritableTypes.string), ['a', 'b']],
      [[[1], [2, 3]], ObjectWritableTypes.array(ObjectWritableTypes.array(ObjectWritableTypes.int)), [[1], [2, 3]]],
      ['RED', enumType, 'RED'], ['abc', protoType, 'abc'], [null, ObjectWritableTypes.string, null],
    ];
    for (const [value, type, expected] of cases) {
      const out = new DataOutputBuffer();
      const object = new ObjectWritable(value, type, options);
      object.write(out);
      const target = new ObjectWritable();
      const decoded = ObjectWritable.readObject(new DataInputBuffer(out.toBuffer()), options);
      if (expected instanceof Text) expect(decoded.equals(expected)).toBe(true);
      else expect(decoded).toEqual(expected);
      ObjectWritable.readObjectInto(new DataInputBuffer(out.toBuffer()), target, options);
      expect(target.getDeclaredClass()).toBe(object.getDeclaredClass());
    }
    expect(types.clone().get('example.Color')).toBe(enumType);
    expect(() => types.register({ kind: 'enum', className: '' })).toThrow(RangeError);
  });

  it('rejects ambiguous and invalid values and damaged input', () => {
    expect(() => new ObjectWritable(1)).toThrow(IOException);
    expect(() => new ObjectWritable(null)).toThrow(IOException);
    expect(() => new ObjectWritable([])).toThrow(IOException);
    expect(() => new ObjectWritable({})).toThrow(IOException);
    expect(() => new ObjectWritable(undefined)).toThrow(TypeError);
    expect(() => new ObjectWritable().write(new DataOutputBuffer())).toThrow(IOException);
    const invalid = [
      [1, ObjectWritableTypes.boolean], ['ab', ObjectWritableTypes.char],
      [128, ObjectWritableTypes.byte], ['x', ObjectWritableTypes.long],
      ['x', ObjectWritableTypes.float], ['x', ObjectWritableTypes.void],
      [1, ObjectWritableTypes.string], [1, ObjectWritableTypes.writable()],
      [1, ObjectWritableTypes.array(ObjectWritableTypes.int)],
    ];
    for (const [value, type] of invalid) {
      expect(() => new ObjectWritable(value, type).write(new DataOutputBuffer())).toThrow(IOException);
    }
    expect(() => ObjectWritableTypes.array(ObjectWritableTypes.void)).toThrow(RangeError);
  });
});
