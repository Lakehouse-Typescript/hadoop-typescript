import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { expect, it, vi } from 'vitest';
import { Path } from '../src/common/fs/index.js';
import { withWebHdfs } from './helpers/webhdfs-test-server.mjs';

it('reads an open encrypted file after a key lookup has failed', async () => {
  const keys = new Map();
  const kms = createServer(async (request, response) => {
    const operation = new URL(request.url, 'http://localhost').searchParams.get('eek_op');
    let body = '';
    for await (const chunk of request) body += chunk;
    let value = { cipher: 'AES/CTR/NoPadding' };
    if (operation === 'generate') {
      const material = randomBytes(32).toString('base64');
      keys.set(material, randomBytes(32).toString('base64'));
      value = [{ versionName: 'key@0', iv: randomBytes(16).toString('base64'), encryptedKeyVersion: { versionName: 'EEK', material } }];
    } else if (operation === 'decrypt') value = { versionName: 'EK', material: keys.get(JSON.parse(body).material) };
    response.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(value));
  });
  kms.listen(0, '127.0.0.1');
  await once(kms, 'listening');
  const originalFetch = globalThis.fetch;
  let broken;
  vi.stubGlobal('fetch', (url, options) => broken !== undefined && String(url).includes(broken)
    ? Promise.resolve(new Response('{}', { status: 503 })) : originalFetch(url, options));
  try {
    await withWebHdfs(async ({ fs, web }) => {
      const file = new Path('/zone/file'), data = Buffer.from('encrypted '.repeat(300));
      await fs.mkdirs(file.getParent());
      await fs.createEncryptionZone(file.getParent(), 'key');
      const output = await fs.create(file);
      await output.write(data);
      await output.close();
      for (const [fileSystem, failure] of [[fs, 'eek_op=decrypt'], [web, 'op=GETSERVERDEFAULTS'], [web, 'eek_op=decrypt']]) {
        const input = await fileSystem.open(file);
        broken = failure;
        await expect(input.readFully(Buffer.alloc(100))).rejects.toThrow();
        broken = undefined;
        const bytes = Buffer.alloc(data.length);
        await input.readFully(bytes);
        expect(bytes).toEqual(data);
        await input.close();
      }
    }, { 'hadoop.security.key.provider.path': `kms://http@127.0.0.1:${kms.address().port}/kms` });
  } finally {
    vi.unstubAllGlobals();
    kms.closeAllConnections();
    kms.close();
  }
});
