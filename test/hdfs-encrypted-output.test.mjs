import { createCipheriv, createDecipheriv } from 'node:crypto';
import { expect, it, vi } from 'vitest';
import { HdfsEncryptedOutputStream } from '../src/hdfs/client/hdfs-encrypted-output-stream.js';

const key = Buffer.alloc(32, 1), iv = Buffer.alloc(16, 2);
function backend() {
  const chunks = [], events = [];
  return { chunks, events, getPos: () => BigInt(Buffer.concat(chunks).length), hasCapability: name => name === 'hsync',
    async write(bytes) { chunks.push(Buffer.from(bytes)); events.push('write'); },
    async flush() { events.push('flush'); }, async hflush() { events.push('hflush'); },
    async hsync(flags) { events.push(['hsync', flags]); }, async close() { events.push('close'); },
    async abort() { events.push('abort'); } };
}
const stream = output => new HdfsEncryptedOutputStream(output, createCipheriv('aes-256-ctr', key, iv));

it('encrypts ordered writes and forwards synchronization and close', async () => {
  const output = backend(), encrypted = stream(output);
  expect(encrypted.hasCapability('hsync')).toBe(true);
  expect(() => encrypted.write(Buffer.alloc(2), 1, 2)).toThrow(/buffer range/);
  await Promise.all([encrypted.write('hello'), encrypted.write(Buffer.from(' world'), 0, 6), encrypted.write('')]);
  await encrypted.flush(); await encrypted.hflush(); await encrypted.hsync();
  expect(encrypted.getPos()).toBe(11n);
  await encrypted.close(); await encrypted.close();
  const decipher = createDecipheriv('aes-256-ctr', key, iv);
  expect(Buffer.concat([decipher.update(Buffer.concat(output.chunks)), decipher.final()]).toString()).toBe('hello world');
  expect(output.events).toEqual(['write', 'write', 'flush', 'hflush', ['hsync', []], 'close']);
  await expect(encrypted.write('late')).rejects.toThrow(/closed/);
});

it('preserves write failures and releases the backend on close or abort', async () => {
  const output = backend(), failure = new Error('write failed');
  output.write = vi.fn(async () => { throw failure; });
  const encrypted = stream(output);
  await expect(encrypted.write('data')).rejects.toBe(failure);
  await expect(encrypted.hflush()).rejects.toBe(failure);
  await expect(encrypted.close()).rejects.toBe(failure);
  expect(output.events).toEqual(['close']);
  const aborted = backend(), other = stream(aborted);
  await other.write('data');
  await other.abort(); await other.abort();
  expect(aborted.events).toEqual(['write', 'abort']);
  await expect(other.flush()).rejects.toThrow(/closed/);
});
