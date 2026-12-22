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
