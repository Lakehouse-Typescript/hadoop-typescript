export function gssTestProvider() {
  const closed = [];
  const context = role => {
    let step = 0;
    return {
      async step(token) {
        if (role === 'client' && step++ === 0) return { data: Buffer.from('client'), complete: false };
        if (role === 'client' && Buffer.from(token).toString() === 'server') {
          return { data: Buffer.alloc(0), complete: true, identity: 'user03@REALM' };
        }
        if (role === 'server' && Buffer.from(token).toString() === 'client') {
          return { data: Buffer.from('server'), complete: true, identity: 'user03@REALM' };
        }
        throw new Error('Unexpected handshake step');
      },
      async wrap(data, confidential) { return Buffer.concat([Buffer.from([confidential ? 1 : 0]), Buffer.from(data)]); },
      async unwrap(token) { return { encrypted: token[0] === 1, data: Buffer.from(token.subarray(1)) }; },
      async wrapSizeLimit(maximum) { return maximum - 1; },
      close() { closed.push(role); },
    };
  };
  return { closed, getDefaultRealm: () => 'REALM', createInitiator: () => context('client'), createAcceptor: () => context('server') };
}
