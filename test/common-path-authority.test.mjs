import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { FileSystem, HadoopUri, Path } from '../src/common/fs/index.js';
import '../src/hdfs/index.js';

// Every expected string in this file was produced by Hadoop 3.5.0.
it('separates a child from a parent that has only an authority', () => {
  for (const [parent, child, expected] of [
    ['hdfs://nn:8020', 'data', 'hdfs://nn:8020/data'],
    ['hdfs://nn:8020', 'data/x', 'hdfs://nn:8020/data/x'],
    ['hdfs://nn:8020', '/data', 'hdfs://nn:8020/data'],
    ['hdfs://nn:8020/', 'data', 'hdfs://nn:8020/data'],
    ['hdfs://nn:8020/a', 'b', 'hdfs://nn:8020/a/b'],
    ['hdfs:///', 'data', 'hdfs:/data'],
    ['file:///', 'data', 'file:/data'],
    ['viewfs:///', 'data', 'viewfs:/data'],
  ]) {
    const path = new Path(parent, child);
    expect(path.toString()).toBe(expected);
    expect(path.getName()).toBe(expected.slice(expected.lastIndexOf('/') + 1));
  }
});

it('treats an empty authority as a missing one', () => {
  for (const scheme of ['hdfs', 'file', 'viewfs']) {
    const path = new Path(`${scheme}:///x`);
    expect(path.toUri().authority).toBeUndefined();
    expect(path.toString()).toBe(`${scheme}:/x`);
    expect(path.equals(new Path(`${scheme}:/x`))).toBe(true);
  }
  const root = new HadoopUri('hdfs', 'nn:8020', '/');
  const working = new Path('hdfs://nn:8020/user/alice');
  for (const [path, expected] of [['hdfs:///x', '/x'], ['hdfs:/x', '/x'], ['/x', '/x'], ['x', '/user/alice/x'],
    ['hdfs://nn:8020/x', '/x']]) {
    expect(new Path(path).makeQualified(root, working).toString()).toBe('hdfs://nn:8020' + expected);
  }
});

it('sends paths without an authority to the default filesystem of the same scheme', async () => {
  const configuration = new HdfsConfiguration();
  configuration.set('fs.defaultFS', 'hdfs://127.0.0.1:9');
  const fs = FileSystem.get('hdfs:///x', configuration);
  try {
    expect(fs.getUri().authority).toBe('127.0.0.1:9');
    expect(fs.makeQualified(new Path('hdfs:///x')).toString()).toBe('hdfs://127.0.0.1:9/x');
    expect(fs.makeQualified(new Path('hdfs://127.0.0.1:9', 'b')).toString()).toBe('hdfs://127.0.0.1:9/b');
  } finally { await fs.close(); }
  const local = FileSystem.get('file:///', configuration);
  try {
    expect(local.makeQualified(new Path('file:///a')).toString()).toBe('file:/a');
    expect(local.getUri().toString()).toBe('file:///');
  } finally { await local.close(); }
});

it('orders paths by scheme, authority and path with missing parts first', () => {
  const paths = ['hdfs://nn/a', 'hdfs:/a', '/a', 'file:/b', 'hdfs://nn/A', 'hdfs:/b', 'b'].map(value => new Path(value));
  expect(paths.sort((left, right) => left.compareTo(right)).map(String))
    .toEqual(['/a', 'b', 'file:/b', 'hdfs:/a', 'hdfs:/b', 'hdfs://nn/A', 'hdfs://nn/a']);
});
