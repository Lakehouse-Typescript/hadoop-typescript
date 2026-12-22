import { expect, it, vi } from 'vitest';

const native = vi.hoisted(() => ({
  available: false,
  create: vi.fn((acceptor, principal, store) => ({ acceptor, principal, store })),
  run: vi.fn(async (_handle, operation, data, confidential) => {
    if (data.toString() === 'fail') throw new Error('native failure');
    return { data: Buffer.from(data), complete: true, encrypted: confidential,
      sizeLimit: operation === 3 ? data.readUInt32BE(0) - 16 : 0, identity: 'user03@EXAMPLE.COM' };
  }),
  close: vi.fn(),
  defaultRealm: vi.fn(() => 'EXAMPLE.COM'),
}));

vi.mock('node:module', async importOriginal => {
  const original = await importOriginal();
  return { ...original, createRequire: () => () => {
    if (!native.available) throw new Error('bridge unavailable');
    return native;
  } };
});

import { loadHadoopGssApi } from '../src/common/security/gssapi.js';

it('loads the optional bridge and serializes native context operations', async () => {
  expect(() => loadHadoopGssApi()).toThrow(/GSSAPI bridge is unavailable/);
  native.available = true;
  const provider = loadHadoopGssApi();
  expect(loadHadoopGssApi()).toBe(provider);
  expect(provider.getDefaultRealm()).toBe('EXAMPLE.COM');
  const initiator = provider.createInitiator('hdfs/host@EXAMPLE.COM', 'cache');
  const acceptor = provider.createAcceptor('hdfs/host@EXAMPLE.COM', 'keytab');
  expect(native.create.mock.calls).toEqual([
    [false, 'hdfs/host@EXAMPLE.COM', 'cache'], [true, 'hdfs/host@EXAMPLE.COM', 'keytab'],
  ]);
  const step = initiator.step(Buffer.from('hello'));
  const failure = initiator.wrap(Buffer.from('fail'), true);
  const wrapped = initiator.wrap(Buffer.from('secret'), true);
  expect(await step).toEqual({ data: Buffer.from('hello'), complete: true, identity: 'user03@EXAMPLE.COM' });
  await expect(failure).rejects.toThrow(/native failure/);
  expect(await wrapped).toEqual(Buffer.from('secret'));
  expect(await initiator.unwrap(Buffer.from('token'))).toEqual({ data: Buffer.from('token'), encrypted: false });
  expect(await initiator.wrapSizeLimit(1024, true)).toBe(1008);
  await expect(initiator.wrapSizeLimit(0, false)).rejects.toThrow(RangeError);
  const pending = acceptor.step(Buffer.from('last'));
  acceptor.close(); acceptor.close();
  await pending;
  await expect(acceptor.step(Buffer.alloc(0))).rejects.toThrow(/closed/);
  initiator.close();
  await Promise.resolve();
  expect(native.close).toHaveBeenCalledTimes(2);
});
