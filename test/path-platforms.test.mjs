import { expect, it, vi } from 'vitest';
import { HadoopUri, Path } from '../src/common/fs/path.js';

it('normalizes and qualifies paths while preserving URI components', () => {
  expect(new Path('../../a/../b').toString()).toBe('../../b');
  expect(new Path('/a/../../b').toString()).toBe('/b');
  expect(new Path('hdfs://first/a', '//second/b').toString()).toBe('hdfs://second/b');
  expect(new Path('hdfs://first/a', 'hdfs://second/b').toString()).toBe('hdfs://second/b');
  expect(new Path('hdfs://nn/a').makeQualified('hdfs://other/', new Path('/work')).toString()).toBe('hdfs://nn/a');
  expect(new Path('relative').getOptionalParentPath().toUri().path).toBe('');
  expect(Path.fromUri(new HadoopUri('hdfs', 'nn', '/a b', 'q=one', 'part')).toUri().toString())
    .toBe('hdfs://nn/a%20b?q%3Done#part');
  expect(new HadoopUri(undefined, undefined, "/a!'()*").toString()).toBe("/a!'()*");
  expect(() => Path.fromUri('hdfs://nn/%zz')).toThrow(/escaped URI component/);
  expect(() => new Path('bad scheme', null, '/a')).toThrow(/Invalid URI scheme/);
  expect(() => new Path(null, null, undefined)).toThrow(/component/);
  expect(Path.isWindowsAbsolutePath('C:\\folder', false)).toBe(process.platform === 'win32');
});

it('handles Windows drive paths and file URIs', async () => {
  const platform = Object.getOwnPropertyDescriptor(process, 'platform');
  try {
    Object.defineProperty(process, 'platform', { ...platform, value: 'win32' });
    vi.resetModules();
    const { Path: WindowsPath } = await import('../src/common/fs/path.js');
    expect(WindowsPath.isWindowsAbsolutePath('C:\\folder', false)).toBe(true);
    expect(WindowsPath.isWindowsAbsolutePath('C:relative', false)).toBe(false);
    expect(new WindowsPath('C:\\folder\\file').toString()).toBe('C:/folder/file');
    expect(new WindowsPath('C:\\folder\\file').isAbsolute()).toBe(true);
    expect(new WindowsPath('file', null, 'C:\\folder\\file').toString()).toBe('file:///C:/folder/file');
    expect(WindowsPath.mergePaths(new WindowsPath('C:\\base'), new WindowsPath('D:\\child')).toString())
      .toBe('C:/base/child');
  } finally {
    Object.defineProperty(process, 'platform', platform);
    vi.resetModules();
  }
});
