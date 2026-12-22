import { expect, it } from 'vitest';
import { HdfsConfiguration } from '../src/common/config/index.js';
import { createHadoopUserNameMapper } from '../src/common/security/kerberos-name.js';

function mapper(rule, mechanism = 'hadoop') {
  const configuration = new HdfsConfiguration();
  configuration.set('hadoop.security.auth_to_local', rule);
  configuration.set('hadoop.security.auth_to_local.mechanism', mechanism);
  return createHadoopUserNameMapper(configuration, true, 'EXAMPLE.COM');
}

it('applies capture substitutions, literal escapes, and global name rules', () => {
  expect(mapper('RULE:[1:$1]s/(a)(b)/$2X$1/g/L')('ab@EXAMPLE.COM')).toBe('bxa');
  expect(mapper('RULE:[1:$1]s/(a)(b)/$2$1/g')('abab@EXAMPLE.COM')).toBe('baba');
  expect(mapper('RULE:[1:$1]s/(a)/$12/')('alice@EXAMPLE.COM')).toBe('a2lice');
  expect(mapper(String.raw`RULE:[1:$1]s/a/\-/`)('alice@EXAMPLE.COM')).toBe('-lice');
  expect(mapper('RULE:[2:$1-$2](service-.*)s/-/_/L DEFAULT')('service/HOST@EXAMPLE.COM')).toBe('service_host');
  expect(mapper('DEFAULT', 'mit')('alice@OTHER.COM')).toBe('alice@OTHER.COM');
});

it('reports invalid substitutions and non-simple results', () => {
  for (const rule of [String.raw`RULE:[1:$1]s/a/\/`, 'RULE:[1:$1]s/a/$/', 'RULE:[1:$1]s/a/$9/',
    'RULE:[1:$9]', 'RULE:[1:$1]/invalid', 'RULE:[3:$1]']) {
    expect(() => mapper(rule)('alice@EXAMPLE.COM')).toThrow();
  }
  expect(() => mapper('RULE:[1:$1]s/a/a@other/')('alice@EXAMPLE.COM')).toThrow(/non-simple/);
  expect(() => mapper('DEFAULT')('invalid/name/extra@EXAMPLE.COM')).toThrow();
});
