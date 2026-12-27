import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import {
  Configuration, ConfigurationError, HadoopConfiguration, HdfsConfiguration,
  MapReduceConfiguration, YarnConfiguration,
} from '../src/common/config/index.js';
import { parseConfigurationXml } from '../src/common/config/xml.js';

const directories = [];
function directory() {
  const path = mkdtempSync(join(tmpdir(), 'hadoop-config-'));
  directories.push(path);
  return path;
}
afterEach(() => { for (const path of directories.splice(0)) rmSync(path, { recursive: true, force: true }); });
const xml = (body) => '<configuration>' + body + '</configuration>';
const property = (name, value, extra = '') => '<property><name>' + name + '</name><value>' + value + '</value>' + extra + '</property>';

describe('Hadoop configuration', () => {
  it('loads subsystem defaults and supports isolated layered clones', () => {
    const core = new Configuration();
    expect(core.get('fs.defaultFS')).toBe('file:///');
    const hdfs = core.clone({ additionalLayers: ['hdfs', 'hdfs'] });
    expect(hdfs.get('dfs.replication')).toBe('3');
    expect(core.get('dfs.replication')).toBeUndefined();
    hdfs.set('fs.defaultFS', 'hdfs://cluster');
    const clone = hdfs.clone();
    clone.set('dfs.replication', '5');
    expect(hdfs.get('dfs.replication')).toBe('3');
    expect(clone.get('fs.defaultFS')).toBe('hdfs://cluster');
    expect(new HdfsConfiguration().get('dfs.replication')).toBe('3');
    expect(new YarnConfiguration().has('yarn.resourcemanager.address')).toBe(true);
    expect(new MapReduceConfiguration().has('mapreduce.framework.name')).toBe(true);
    expect(new HadoopConfiguration().has('dfs.replication')).toBe(true);
  });

  it('isolates site files, substitutions, overrides and property sources when reusing defaults', () => {
    const confDir = directory();
    const site = join(confDir, 'yarn-site.xml');
    const host = 'yarn.resourcemanager.hostname';
    const address = 'yarn.resourcemanager.address';
    writeFileSync(site, xml(property(host, 'first')));
    const first = new YarnConfiguration({ confDir, systemProperties: { 'user.name': 'alice' } });
    first.set('fs.defaultFS', 'hdfs://first');
    writeFileSync(site, xml(property(host, 'second')));
    const second = new YarnConfiguration({ confDir, systemProperties: { 'user.name': 'bob' } });
    expect(first.get(address)).toBe('first:8032');
    expect(second.get(address)).toBe('second:8032');
    expect(first.get('hadoop.tmp.dir')).toBe('/tmp/hadoop-alice');
    expect(second.get('hadoop.tmp.dir')).toBe('/tmp/hadoop-bob');
    expect(second.get('fs.defaultFS')).toBe('file:///');
    expect(first.getPropertySources(address)).not.toBe(second.getPropertySources(address));
    const reloaded = first.reloaded();
    expect(reloaded.get(address)).toBe('second:8032');
    expect(reloaded.get('fs.defaultFS')).toBe('hdfs://first');
    expect(reloaded.get('hadoop.tmp.dir')).toBe('/tmp/hadoop-alice');
  });

  it('merges resources, respects final values and tracks sources', () => {
    const dir = directory();
    writeFileSync(join(dir, 'core-site.xml'), xml(property('locked', 'first', '<final>true</final><source>site</source>') + property('mutable', 'one')));
    writeFileSync(join(dir, 'extra.xml'), xml(property('locked', 'second') + property('mutable', 'two')));
    const conf = new Configuration({ confDir: dir });
    conf.addOptionalResource('missing.xml').addResource(join(dir, 'extra.xml'));
    expect(conf.get('locked')).toBe('first');
    expect(conf.getPropertySources('locked')).toEqual(['site', 'core-site.xml']);
    expect(conf.get('mutable')).toBe('two');
    expect(conf.resolveResourcePath('extra.xml')).toBe(join(dir, 'extra.xml'));
    expect(conf.resolveResourcePath(join(dir, 'extra.xml'))).toBe(join(dir, 'extra.xml'));
    conf.set('locked', 'override', 'runtime');
    expect(conf.getPropertySources('locked')).toEqual(['runtime']);
    writeFileSync(join(dir, 'extra.xml'), xml(property('mutable', 'three')));
    const reloaded = conf.reloaded();
    expect(reloaded.get('mutable')).toBe('three');
    expect(reloaded.get('locked')).toBe('override');
    expect(conf.get('mutable')).toBe('two');
    expect([...reloaded].find(item => item.name === 'locked').final).toBe(true);
    expect(reloaded.toMap().get('mutable')).toBe('three');
    rmSync(join(dir, 'extra.xml'));
    expect(conf.reloaded().get('mutable')).toBe('one');
  });

  it('expands variables and environment defaults while preserving unresolved references', () => {
    const conf = new Configuration({
      loadDefaults: false, environment: { HOME: '/home/test', EMPTY: '' },
      systemProperties: { 'user.name': 'user03', root: '/system' },
    });
    conf.set('base', '${env.HOME}/${user.name}')
      .set('path', '${base}/data/${root}')
      .set('fallback', '${env.MISSING:-fallback}/${env.EMPTY-default}/${env.EMPTY:-empty}')
      .set('unresolved', '${missing}')
      .set('cycle', '${cycle}');
    expect(conf.getRaw('path')).toBe('${base}/data/${root}');
    expect(conf.get('path')).toBe('/home/test/user03/data//system');
    expect(conf.get('fallback')).toBe('fallback//empty');
    expect(conf.get('unresolved')).toBe('${missing}');
    expect(conf.get('cycle')).toBe('${cycle}');
    expect(conf.get('absent', '${user.name}')).toBe('user03');
    expect(conf.getTrimmed('absent', '  default  ')).toBe('default');
    conf.set('a', '${b}').set('b', '${a}');
    expect(() => conf.get('a')).toThrow(ConfigurationError);
    for (let i = 0; i < 22; i++) conf.set('chain' + i, '${chain' + (i + 1) + '}');
    conf.set('chain22', 'end');
    expect(() => conf.get('chain0')).toThrow(ConfigurationError);
  });

  it('reads and writes typed properties and validates numeric ranges', () => {
    const conf = new Configuration({ loadDefaults: false });
    conf.setBoolean('enabled', true).setBooleanIfUnset('enabled', false).setBooleanIfUnset('other', false)
      .setInt('int', -42).setLong('long', -(1n << 63n)).setFloat('float', 1.5).setDouble('double', Math.PI)
      .setStrings('list', '1', '2', '3').set('bytes', '2G').set('hex', '+0x20')
      .set('words', ' a, b\n c, ').set('bad-bool', 'yes');
    expect(conf.getBoolean('enabled', false)).toBe(true);
    expect(conf.getBoolean('other', true)).toBe(false);
    expect(conf.getBoolean('bad-bool', true)).toBe(true);
    expect(conf.getBoolean('absent', false)).toBe(false);
    expect(conf.getInt('int', 0)).toBe(-42);
    expect(conf.getInt('hex', 0)).toBe(32);
    expect(conf.getLong('long', 0n)).toBe(-(1n << 63n));
    expect(conf.getLongBytes('bytes', 0n)).toBe(2n << 30n);
    expect(conf.getFloat('float', 0)).toBe(1.5);
    expect(conf.getDouble('double', 0)).toBe(Math.PI);
    expect(conf.getInts('list')).toEqual([1, 2, 3]);
    expect(conf.getStrings('words')).toEqual([' a', ' b\n c', ' ']);
    expect(conf.getTrimmedStrings('words')).toEqual(['a', 'b', 'c']);
    expect(conf.getClassName('missing', 'example.Class')).toBe('example.Class');
    expect(conf.getStrings('missing')).toBeUndefined();
    conf.setIfUnset('int', '99').setIfUnset('new', 'value').unset('new');
    expect(conf.getInt('int', 0)).toBe(-42);
    expect(conf.has('new')).toBe(false);
    conf.set('bad', 'not-a-number').set('huge', '9223372036854775808').set('bigint', '2147483648');
    expect(() => conf.getInt('bad', 0)).toThrow(ConfigurationError);
    expect(() => conf.getInt('bigint', 0)).toThrow(ConfigurationError);
    expect(() => conf.getLong('huge', 0n)).toThrow(ConfigurationError);
    expect(() => conf.getLongBytes('bad', 0n)).toThrow(ConfigurationError);
    expect(() => conf.getDouble('bad', 0)).toThrow(ConfigurationError);
    expect(() => conf.setInt('bad', 2 ** 31)).toThrow(ConfigurationError);
    expect(() => conf.setLong('bad', 1n << 63n)).toThrow(ConfigurationError);
    expect(() => conf.set('bad', null)).toThrow(ConfigurationError);
    expect(() => conf.get(null)).toThrow(ConfigurationError);
    conf.set('limits', '-2147483648, 2147483647, 0x10').set('too-large-list', '1,2147483648')
      .set('too-large-bytes', '8E').set('negative-bytes', '-8E');
    expect(conf.getInts('limits')).toEqual([-2147483648, 2147483647, 16]);
    expect(conf.getInts('missing')).toEqual([]);
    expect(() => conf.getInts('too-large-list')).toThrow(/32-bit/);
    expect(() => conf.getLongBytes('too-large-bytes', 0n)).toThrow(/64-bit/);
    expect(conf.getLongBytes('negative-bytes', 0n)).toBe(-(1n << 63n));
  });

  it('reads durations with unit suffixes and default units', () => {
    const conf = new Configuration({ loadDefaults: false });
    for (const [value, milliseconds] of [
      ['5', 5000n], ['5s', 5000n], ['5S', 5000n], ['250ms', 250n], ['1500us', 1n], ['5ns', 0n],
      ['2m', 120_000n], ['1h', 3_600_000n], ['1d', 86_400_000n], ['-1s', -1000n], [' 3s ', 3000n],
    ]) {
      expect(conf.set('time', value).getTimeDuration('time', 7n, 's', 'ms')).toBe(milliseconds);
    }
    expect(conf.set('time', '90s').getTimeDuration('time', 7n, 'm')).toBe(1n);
    expect(conf.set('time', '9223372036854775807d').getTimeDuration('time', 7n, 'ms')).toBe((1n << 63n) - 1n);
    expect(conf.getTimeDuration('absent', 2n, 's', 'ms')).toBe(2000n);
    expect(conf.getTimeDuration('absent', '3m', 'ms', 's')).toBe(180n);
    for (const invalid of ['', 's', '1.5s', '5min', '7 s', '9223372036854775808']) {
      expect(() => conf.set('time', invalid).getTimeDuration('time', 7n, 's')).toThrow(ConfigurationError);
    }
  });

  it('formats floating-point values as Java does', () => {
    const conf = new Configuration({ loadDefaults: false });
    for (const [value, text] of [
      [0.1, '0.1'], [1, '1.0'], [100, '100.0'], [0.001, '0.001'], [1.5e-5, '1.5E-5'], [9_999_999, '9999999.0'],
      [1e7, '1.0E7'], [1e10, '1.0E10'], [-0, '-0.0'], [0, '0.0'], [-2.5, '-2.5'],
      [NaN, 'NaN'], [Infinity, 'Infinity'], [-Infinity, '-Infinity'],
    ]) {
      expect(conf.setFloat('value', value).get('value')).toBe(text);
      expect(conf.setDouble('value', value).get('value')).toBe(text);
    }
    expect(conf.setFloat('value', 123456.789).get('value')).toBe('123456.79');
    expect(conf.setDouble('value', 123456.789).get('value')).toBe('123456.789');
    expect(conf.setFloat('value', 1.4e-45).get('value')).toBe('1.4E-45');
    expect(conf.setDouble('value', 5e-324).get('value')).toBe('4.9E-324');
    expect(conf.setFloat('value', 0.95).getFloat('value', 0)).toBe(Math.fround(0.95));
  });

  it('applies deprecated names to their current settings', () => {
    const conf = new Configuration({ loadDefaults: false });
    conf.addResourceXml(xml(property('fs.default.name', 'hdfs://old:1') + property('mapred.reduce.tasks', '4', '<final>true</final>')));
    conf.addResourceXml(xml(property('mapreduce.job.reduces', '9')));
    expect(conf.get('fs.defaultFS')).toBe('hdfs://old:1');
    expect(conf.get('fs.default.name')).toBe('hdfs://old:1');
    expect(conf.getInt('mapreduce.job.reduces', 0)).toBe(4);
    conf.set('dfs.block.size', '1m').set('reference', '${dfs.block.size}');
    expect(conf.getLongBytes('dfs.blocksize', 0n)).toBe(1n << 20n);
    expect(conf.get('reference')).toBe('1m');
    expect(conf.getPropertySources('dfs.blocksize')).toEqual(['because dfs.block.size is deprecated']);
    expect([...conf.toMap().keys()]).not.toContain('dfs.block.size');
    expect(conf.clone().get('dfs.block.size')).toBe('1m');
    conf.set('dfs.blocksize', '2m');
    expect(conf.get('dfs.block.size')).toBe('2m');
    expect(conf.unset('dfs.block.size').has('dfs.blocksize')).toBe(false);
    // The caller identity stays separate from the job submitter setting.
    conf.set('mapreduce.job.user.name', 'submitter');
    expect(conf.get('user.name')).toBeUndefined();
  });

  it('expands nested variable names from the inside out', () => {
    const conf = new Configuration({ loadDefaults: false });
    conf.set('zone', 'east').set('path.east', '/data/east').set('path', '${path.${zone}}').set('spaced', '${ zone }');
    expect(conf.get('path')).toBe('/data/east');
    expect(conf.get('spaced')).toBe('${ zone }');
  });

  it('resolves local XIncludes and fallbacks and reports malformed XML', () => {
    const dir = directory();
    mkdirSync(join(dir, 'nested'));
    const included = join(dir, 'nested', 'included.xml');
    writeFileSync(included, xml(property('included', 'yes')));
    const main = join(dir, 'main.xml');
    writeFileSync(main, xml(
      '<xi:include xmlns:xi="http://www.w3.org/2001/XInclude" href="nested/included.xml"><xi:fallback>' + property('ignored', 'no') + '</xi:fallback></xi:include>' +
      '<xi:include xmlns:xi="http://www.w3.org/2001/XInclude" href="missing.xml"><xi:fallback>' + property('fallback', 'yes') + '</xi:fallback></xi:include>' +
      '<include href="' + pathToFileURL(included).href + '"/>'
    ));
    const conf = new Configuration({ loadDefaults: false });
    conf.addResource({ kind: 'file', path: main });
    expect(conf.get('included')).toBe('yes');
    expect(conf.get('fallback')).toBe('yes');
    expect(conf.get('ignored')).toBeUndefined();
    conf.addResourceXml(xml('<property name="attr" value="ok"/><property><name>cd</name><value><![CDATA[a<b]]></value></property><property><name>missing</name></property>'));
    expect(conf.get('attr')).toBe('ok');
    expect(conf.get('cd')).toBe('a<b');
    expect(conf.has('missing')).toBe(false);
    for (const invalid of ['<bad/>', '<configuration><property>', xml('<fallback/>'), xml('<include href="missing"/>'), xml('<property><property/></property>')]) {
      expect(() => conf.addResourceXml(invalid)).toThrow();
    }
    expect(() => parseConfigurationXml(xml('<include/>'), 'test')).toThrow();
  });

  it('bounds recursive XInclude resources', () => {
    const contents = xml('<include href="again.xml"/>');
    const resolve = () => ({ name: 'again.xml', path: 'again.xml', xml: contents });
    expect(() => parseConfigurationXml(contents, 'root.xml', resolve)).toThrow(/XInclude nesting exceeds/);
  });
});
