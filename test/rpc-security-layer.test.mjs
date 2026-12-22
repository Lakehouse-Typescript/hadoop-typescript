import { expect, it } from 'vitest';
import { HadoopDigestRpcSecurityLayer } from '../src/common/ipc/rpc-security-layer.js';

it.each([
  { qop: 'auth-int' },
  { qop: 'auth-conf', cipher: 'rc4' },
  { qop: 'auth-conf', cipher: '3des' },
])('frames RPC data with $qop and $cipher protection', async protection => {
  const parameters = { ...protection, maxBuffer: 128, ha1: Buffer.alloc(16, 7) };
  const client = new HadoopDigestRpcSecurityLayer(parameters, true);
  const server = new HadoopDigestRpcSecurityLayer(parameters, false);
  const data = Buffer.from('rpc payload '.repeat(50));
  const frames = [];
  try {
    await client.wrap(data, async frame => { frames.push(frame); });
    expect(frames.length).toBeGreaterThan(1);
    const decoded = [];
    for (const frame of frames) decoded.push(await server.unwrap(frame));
    expect(Buffer.concat(decoded)).toEqual(data);
    const replies = [];
    await server.wrap(Buffer.from('response'), frame => { replies.push(frame); });
    expect((await client.unwrap(replies[0])).toString()).toBe('response');
    await client.wrap(Buffer.alloc(0), () => { throw new Error('Unexpected frame'); });
  } finally { client.close(); server.close(); }
});
