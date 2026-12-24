import { once } from 'node:events';
import { createServer } from 'node:http';
import { createServer as createSecureServer } from 'node:https';
import { connect } from 'node:net';
import { connect as connectSecure } from 'node:tls';
import { expect, it } from 'vitest';
import { acceptRawRequestLines, HttpRequestLineEncoder } from '../src/hdfs/server/webhdfs-request-line.js';

// A body that looks like a request must not be changed.
const body = Buffer.concat([Buffer.from('GET /ü HTTP/1.1\r\n\r\n'), Buffer.from([0x80, 0xff, 0x0a, 0x0d, 0x0a, 0xc3])]);
const chunks = [
  Buffer.from(`${body.length.toString(16)}\r\n`), body, Buffer.from(`\r\n${body.length.toString(16).toUpperCase()};name=value\r\n`), body,
  Buffer.from('\r\n0\r\nX-Trailer: done\r\n\r\n'),
];
const requests = path => Buffer.concat([
  Buffer.from(`PUT ${path('/ü/文件?user=é')} HTTP/1.1\r\nHost: x\r\nContent-Length: ${body.length}\r\n\r\n`), body,
  Buffer.from(`POST ${path('/😀')} HTTP/1.1\r\nHost: x\r\ntransfer-encoding:  Chunked \r\n\r\n`), ...chunks,
  Buffer.from(`\r\nGET ${path('/%20ï')} HTTP/1.1\r\nHost: x\r\n\r\n`),
  Buffer.from('GET /plain HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n'),
]);
const raw = requests(path => path);
const encoded = requests(path => path.replace(/[^\x00-\x7f]+/g, encodeURIComponent));

it('encodes only request lines, however the data is split', () => {
  for (let size = 1; size <= raw.length; size += 1) {
    const encoder = new HttpRequestLineEncoder(), output = [];
    for (let offset = 0; offset < raw.length; offset += size) output.push(encoder.encode(raw.subarray(offset, offset + size)));
    expect(Buffer.concat(output).equals(encoded)).toBe(true);
  }
});

it.each([
  ['two body lengths', 'Content-Length: 0\r\nContent-Length: 5\r\n'],
  ['a length and chunks', 'Content-Length: 0\r\nTransfer-Encoding: chunked\r\n'],
  ['another transfer encoding', 'Transfer-Encoding: gzip, chunked\r\n'],
  ['an invalid length', 'Content-Length: +0\r\n'],
  ['a space after a header name', 'Content-Length : 0\r\n'],
  ['a folded header', 'X-Header: a\r\n b\r\n'],
  ['a bare line feed', 'X-Header: a\n'],
  ['a bare carriage return', 'X-Header: a\rb\r\n'],
  ['an upgrade', 'Upgrade: other\r\n'],
  ['an overlong header', `X-Header: ${'a'.repeat(70_000)}\r\n`],
])('leaves a connection alone after %s', (_name, headers) => {
  const data = Buffer.from(`GET /plain HTTP/1.1\r\n${headers}\r\nGET /ü HTTP/1.1\r\n\r\n`);
  expect(new HttpRequestLineEncoder().encode(data)).toEqual(data);
});

const psk = { psk: Buffer.alloc(32, 1), identity: 'test' };
it.each([
  ['HTTP', listener => createServer(listener), 'connection', port => connect(port, '127.0.0.1')],
  ['HTTPS', listener => createSecureServer({ ciphers: 'PSK', pskCallback: () => psk.psk }, listener), 'secureConnection',
    port => connectSecure({ port, host: '127.0.0.1', ciphers: 'PSK', pskCallback: () => psk, checkServerIdentity: () => undefined })],
])('serves pipelined requests with raw paths over %s', async (scheme, createServerFor, event, open) => {
  const received = [];
  const server = createServerFor(async (request, response) => {
    const entry = { url: decodeURI(request.url), encrypted: request.socket.encrypted, address: request.socket.remoteAddress };
    received.push(entry);
    const parts = [], number = received.length;
    for await (const part of request) parts.push(part);
    entry.body = Buffer.concat(parts);
    response.end(`answer ${number}`);
  });
  acceptRawRequestLines(server, event);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const socket = open(server.address().port);
    let answers = '';
    socket.on('data', data => { answers += data; });
    socket.write(raw);
    await once(socket, 'close');
    const common = { encrypted: scheme === 'HTTPS', address: '127.0.0.1' };
    expect(received).toEqual([
      { url: '/ü/文件?user=é', body, ...common }, { url: '/😀', body: Buffer.concat([body, body]), ...common },
      { url: '/%20ï', body: Buffer.alloc(0), ...common }, { url: '/plain', body: Buffer.alloc(0), ...common },
    ].map(entry => ({ ...entry, url: decodeURI(entry.url) })));
    expect(answers.match(/answer \d/g)).toEqual(['answer 1', 'answer 2', 'answer 3', 'answer 4']);
  } finally { server.closeAllConnections(); server.close(); }
});

it('closes idle connections and reports aborted requests', async () => {
  let aborted;
  const server = createServer((request, response) => {
    if (request.method === 'GET') { response.end('ok'); return; }
    aborted = once(request, 'error');
    request.resume();
  });
  server.keepAliveTimeout = 50;
  server.keepAliveTimeoutBuffer = 0;
  acceptRawRequestLines(server, 'connection');
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const idle = connect(server.address().port, '127.0.0.1');
    idle.write('GET / HTTP/1.1\r\nHost: x\r\n\r\n');
    idle.resume();
    await once(idle, 'close');
    const upload = connect(server.address().port, '127.0.0.1');
    upload.write('PUT / HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\npart');
    await once(server, 'request');
    upload.destroy();
    expect((await aborted)[0].code).toBe('ECONNRESET');
  } finally { server.closeAllConnections(); server.close(); }
});
