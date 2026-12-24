import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { DataInputBuffer, DataOutputBuffer, WritableUtils } from '../src/common/io/index.js';
import {
  Counter, CounterKey, Counters, FILE_SYSTEM_COUNTER_GROUP, FileSystemCounter,
  JOB_COUNTER_GROUP, JobCounter, TASK_COUNTER_GROUP, TaskCounter,
} from '../src/mapreduce/counters.js';

function serialize(value) {
  const output = new DataOutputBuffer();
  value.write(output);
  return output.toBuffer();
}

function encodedIntegers(...values) {
  const output = new DataOutputBuffer();
  for (const value of values) WritableUtils.writeVInt(output, value);
  return output.toBuffer();
}

it('round trips framework, filesystem and named counters in their wire order', () => {
  const counters = new Counters();
  counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_INPUT_RECORDS).increment(23);
  const peak = counters.findCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_PHYSICAL_MEMORY_BYTES_MAX);
  peak.increment(128n);
  peak.increment(64n);
  peak.increment(256n);
  counters.getCounter(JOB_COUNTER_GROUP, JobCounter.NUM_FAILED_MAPS).increment(-2);
  counters.getFileSystemCounter('hdfs', FileSystemCounter.BYTES_READ).increment(1n << 40n);
  counters.getFileSystemCounter('file', FileSystemCounter.WRITE_OPS).increment(4);
  const named = counters.getCounter(new CounterKey('custom', 'rows', 'Rows processed'));
  named.increment(17);
  named.setDisplayName('Processed rows');
  counters.getGroup('custom').setDisplayName('Custom group');
  counters.getCounter('custom', 'bytes').increment(3);

  const restored = new Counters();
  restored.readFields(new DataInputBuffer(serialize(counters)));
  expect(restored.getGroupNames()).toEqual([FILE_SYSTEM_COUNTER_GROUP, JOB_COUNTER_GROUP, TASK_COUNTER_GROUP, 'custom'].sort());
  expect(restored.countCounters()).toBe(7);
  expect(restored.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_INPUT_RECORDS).getValue()).toBe(23n);
  expect(restored.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_PHYSICAL_MEMORY_BYTES_MAX).getValue()).toBe(256n);
  expect(restored.getCounter(JOB_COUNTER_GROUP, JobCounter.NUM_FAILED_MAPS).getValue()).toBe(-2n);
  expect(restored.getFileSystemCounter('HDFS', FileSystemCounter.BYTES_READ).getValue()).toBe(1n << 40n);
  expect(restored.getGroup('custom').getDisplayName()).toBe('Custom group');
  expect(restored.getCounter('custom', 'rows').getDisplayName()).toBe('Processed rows');
  expect(restored.getCounter('custom', 'rows').getUnderlyingCounter().getValue()).toBe(17n);
  expect(serialize(restored)).toEqual(serialize(counters));

  const copy = counters.copy();
  copy.getCounter('custom', 'rows').increment(2);
  copy.incrAllCounters(restored);
  expect(copy.getCounter('custom', 'rows').getValue()).toBe(36n);
  expect(counters.getCounter('custom', 'rows').getValue()).toBe(17n);
  expect(copy.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_PHYSICAL_MEMORY_BYTES_MAX).getValue()).toBe(256n);
  copy.clear();
  expect(copy.countCounters()).toBe(0);
});

it('finds existing and framework counters and applies counter limits', () => {
  const config = new Configuration({ loadDefaults: false });
  config.set('mapreduce.job.counters.groups.max', '1');
  config.set('mapreduce.job.counters.max', '2');
  config.set('mapreduce.job.counters.group.name.max', '5');
  config.set('mapreduce.job.counters.counter.name.max', '4');
  const counters = new Counters(config);
  const group = counters.getGroup('custom-long');
  expect(group.getName()).toBe('cust');
  expect(group.findCounter('abcdef').getName()).toBe('abc');
  expect(group.findCounter('abc')).toBe(group.getCounter('abc'));
  group.addCounter('next', 'Next counter', 5);
  expect(() => group.getCounter('third')).toThrow(/Too many counters/);
  expect(() => counters.getGroup('other')).toThrow(/Too many counter groups/);
  const framework = counters.getGroup(TASK_COUNTER_GROUP);
  expect(framework.findCounter('NOT_A_COUNTER')).toBeUndefined();
  expect(framework.findCounter(TaskCounter.MAP_INPUT_RECORDS).getValue()).toBe(0n);
  expect(() => framework.getCounter('NOT_A_COUNTER')).toThrow(/Unknown counter/);
  const fs = counters.getGroup(FILE_SYSTEM_COUNTER_GROUP);
  expect(fs.findCounter('invalid')).toBeUndefined();
  expect(fs.findCounter('HDFS_UNKNOWN')).toBeUndefined();
  expect(fs.findCounter('hdfs_BYTES_READ').getName()).toBe('HDFS_BYTES_READ');
  expect(() => fs.getCounter('bad')).toThrow(/Invalid filesystem counter/);
  expect(() => fs.getCounter('HDFS_UNKNOWN')).toThrow(/Unknown filesystem counter/);
  expect(() => counters.getCounter('group')).toThrow(/counter name is required/);
  expect(() => counters.findCounter('group')).toThrow(/counter name is required/);
  expect(counters.findCounter(new CounterKey('cust', 'abc'))).toBe(group.getCounter('abc'));
  expect(() => new Counter('n', 'n', 1.5)).toThrow(/safe integer/);
  expect(() => new Counter('n', 'n', 1n << 63n)).toThrow(/64-bit/);
  const value = new Counter('n', 'n', (1n << 63n) - 1n);
  value.increment();
  expect(value.getValue()).toBe(-(1n << 63n));
});

it('reports invalid counter streams and accepts counters with default display names', () => {
  for (const [data, message] of [
    [encodedIntegers(2), /version mismatch/],
    [encodedIntegers(1, -1), /framework counter groups/],
    [encodedIntegers(1, 1, 4), /Unsupported framework/],
    [encodedIntegers(1, 1, 0, 7), /Unknown framework/],
    [encodedIntegers(1, 1, 0, 0, -1), /number of counters/],
    [encodedIntegers(1, 1, 0, 0, 1, 999), /counter ordinal/],
    [encodedIntegers(1, 1, 1, -1), /filesystem counter schemes/],
    [encodedIntegers(1, 0, -1), /number of counter groups/],
  ]) expect(() => new Counters().readFields(new DataInputBuffer(data))).toThrow(message);

  const original = new Counter('same', 'same', -1234n);
  const restored = new Counter();
  restored.readFields(new DataInputBuffer(serialize(original)));
  expect([restored.getName(), restored.getDisplayName(), restored.getValue()]).toEqual(['same', 'same', -1234n]);

  const output = new DataOutputBuffer();
  for (const value of [1, 1, 1, 1]) WritableUtils.writeVInt(output, value);
  WritableUtils.writeString(output, 'HDFS');
  WritableUtils.writeVInt(output, 1);
  WritableUtils.writeVInt(output, 999);
  expect(() => new Counters().readFields(new DataInputBuffer(output.toBuffer()))).toThrow(/filesystem counter ordinal/);
});

it('exchanges filesystem counters with Hadoop and reads the earlier format', () => {
  // Written by org.apache.hadoop.mapreduce.Counters 3.5.0.
  const java = Buffer.from('010201020000000446494c45010402000000044844465301006400000100070106637573746f6d06637573746f6d'
    + '0104726f77730003', 'hex');
  // Earlier versions of this package wrote a one-byte scheme length.
  const earlier = Buffer.from(java.toString('hex').replaceAll('00000004', '04'), 'hex');
  expect(earlier.byteLength).toBe(java.byteLength - 6);
  for (const bytes of [java, earlier]) {
    const counters = new Counters();
    const input = new DataInputBuffer(bytes);
    counters.readFields(input);
    expect(input.available()).toBe(0);
    expect(counters.countCounters()).toBe(4);
    expect(counters.getFileSystemCounter('hdfs', FileSystemCounter.BYTES_READ).getValue()).toBe(100n);
    expect(counters.getFileSystemCounter('file', FileSystemCounter.WRITE_OPS).getValue()).toBe(2n);
    expect(counters.getCounter(TASK_COUNTER_GROUP, TaskCounter.MAP_INPUT_RECORDS).getValue()).toBe(7n);
    expect(counters.getCounter('custom', 'rows').getValue()).toBe(3n);
    expect(serialize(counters)).toEqual(java);
  }
  const negative = Buffer.from(java);
  negative[4] = 0xff;
  expect(() => new Counters().readFields(new DataInputBuffer(negative))).toThrow(/scheme length/);
});
