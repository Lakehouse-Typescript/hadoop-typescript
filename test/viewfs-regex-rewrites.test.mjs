import { expect, it } from 'vitest';
import { IllegalArgumentException } from '../src/common/fs/index.js';
import { ViewFsRegexMount } from '../src/common/fs/view-regex-mount.js';

it('supports Java regex flags, quoted literals, named rewrites and empty matches', () => {
  const quoted = new ViewFsRegexMount('(?i)^/\\Qfoo.bar\\E/(?<user>[a-z]+)', 'file:///data/${user}');
  expect(quoted.resolve('/FOO.BAR/alice/file', true)).toEqual({ source: '/FOO.BAR/alice', target: 'file:///data/alice' });
  expect(quoted.resolve('/fooXbar/alice', true)).toBeUndefined();
  const named = new ViewFsRegexMount('^/([a-z]+)', 'file:///data/$1',
    'replaceresolveddstpath:(?<name>alice):${name}-home');
  expect(named.resolve('/alice/file', true).target).toBe('file:///data/alice-home');
  const numbered = new ViewFsRegexMount('^/([a-z]+)', 'file:///data/$1',
    'replaceresolveddstpath:(a)(l)(i)(c)(e)(x)?(y)?(z)?(q)?(p)?:$10-$1');
  expect(numbered.resolve('/alice/file', true).target).toBe('file:///data/-a');
  const empty = new ViewFsRegexMount('(?=.)', 'file:///data');
  expect(empty.resolve('/a', true)).toBeDefined();
  const invalid = new ViewFsRegexMount('^/a', 'file:///data', 'replaceresolveddstpath:data:$9');
  expect(() => invalid.resolve('/a', true)).toThrow(IllegalArgumentException);
});
