import { expect, it } from 'vitest';
import { ProtobufReader, ProtobufWriter, DefaultCodec } from '../src/common/io/index.js';
import { decodeDelimitedMessage, encodeDelimitedMessage } from '../src/common/io/protobuf.js';
import { parseAclSpec, XAttrNamespace } from '../src/common/fs/index.js';
import { HdfsStorageType } from '../src/hdfs/protocol/block-locations.js';
import { encodeHdfsErasureCodingPolicyXAttrValue, HDFS_ERASURE_CODING_POLICY_XATTR_NAME,
  HDFS_SYSTEM_ERASURE_CODING_POLICIES } from '../src/hdfs/protocol/erasure-coding-policy.js';
import { parseHdfsFsImage, serializeHdfsFsImage } from '../src/hdfs/server/fsimage.js';
import { addProtobufForwardFields } from './helpers/protobuf-forward-fields.mjs';

const inode = (path, fileId, directory = false) => ({
  path, fileId, directory, permission: directory ? 0o755 : 0o644, owner: 'user03', group: 'staff',
  modificationTime: 10n, accessTime: 5n, replication: directory ? 0 : 1,
  blockSize: directory ? 0n : 1024n, length: 0n, underConstruction: false, blocks: [],
});
const metadata = { namespaceId: 1, transactionId: 2n, lastInodeId: 16388n, lastAllocatedBlockId: 10n,
  generationStampV1: 1n, generationStampV1Limit: 2n, generationStampV2: 3n };
function fixture() {
  const entries = [inode('/', 16385n, true), inode('/data', 16386n, true), inode('/data/sub', 16387n, true), inode('/data/sub/file', 16388n)];
  const snapshot = { id: 0, rootFileId: 16386n, rootPath: '/data', name: 'before',
    modificationTime: 10n, entries: entries.slice(1) };
  return { entries, metadata: { ...metadata }, history: {
    snapshotCounter: 1, snapshottableDirectories: [16386n], snapshots: [snapshot],
  }, options: {} };
}
const invalid = [
  ['namespace ID', f => { f.metadata.namespaceId = -1; }, /namespace ID/],
  ['transaction ID', f => { f.metadata.transactionId = -1n; }, /transaction ID/],
  ['striped block ID', f => { f.metadata.lastAllocatedStripedBlockId = 10n; }, /striped block ID/],
  ['snapshot counter', f => { f.history.snapshotCounter = -1; }, /snapshot counter/],
  ['duplicate path', f => { f.entries.push(inode('/data', 8n, true)); }, /duplicate paths or inode IDs/],
  ['duplicate inode', f => { f.entries.push(inode('/other', 16386n, true)); }, /duplicate paths or inode IDs/],
  ['file as snapshot root', f => { f.history.snapshottableDirectories = [16388n]; }, /not a directory/],
  ['duplicate snapshot root', f => { f.history.snapshottableDirectories.push(16386n); }, /Duplicate.*snapshottable/],
  ['snapshot ID', f => { f.history.snapshots[0].id = 1; }, /snapshot ID/],
  ['unknown snapshot root', f => { f.history.snapshots[0].rootFileId = 16387n; }, /non-snapshottable/],
  ['snapshot time', f => { f.history.snapshots[0].modificationTime = -1n; }, /modification time/],
  ['snapshot name', f => { f.history.snapshots[0].name = 'bad/name'; }, /snapshot path or name/],
  ['snapshot path', f => { f.history.snapshots[0].rootPath = '/data/../data'; }, /snapshot path or name/],
  ['duplicate snapshot name', f => { f.history.snapshotCounter = 2; f.history.snapshots.push({ ...f.history.snapshots[0], id: 1 }); }, /Duplicate.*snapshot name/],
  ['duplicate snapshot inode', f => { f.history.snapshots[0].entries = [...f.entries.slice(1), f.entries[1]]; }, /duplicate paths or inode IDs/],
  ['missing snapshot root', f => { f.history.snapshots[0].entries = f.entries.slice(2); }, /missing its root/],
  ['snapshot outside root', f => { f.history.snapshots[0].entries = [...f.entries.slice(1), inode('/elsewhere', 8n)]; }, /Invalid path in HDFS FSImage snapshot/],
  ['missing snapshot parent', f => { f.history.snapshots[0].entries = [f.entries[1], f.entries[3]]; }, /no parent directory/],
  ['directory symlink', f => { f.entries[1].symlink = '/other'; }, /both directories and symbolic links/],
  ['missing live parent', f => { f.history = { snapshotCounter: 0, snapshottableDirectories: [], snapshots: [] }; f.entries.splice(2, 1); }, /no parent directory/],
  ['invalid permissions', f => { f.entries[3].permission = 65536; }, /permission mode/],
  ['invalid quota', f => { f.entries[1].namespaceQuota = -2n; }, /quota is outside/],
  ['invalid storage quota', f => { f.entries[1].storageTypeQuotas = [{ type: HdfsStorageType.RAM_DISK, quota: 1n }]; }, /storage type quota/],
  ['invalid symlink', f => { f.entries[3].symlink = '/target'; }, /Invalid.*symbolic link/],
  ['duplicate xattr', f => { f.entries[3].xAttrs = Array(2).fill({ namespace: XAttrNamespace.USER, name: 'tag' }); }, /duplicate XAttr/],
  ['duplicate EC policy', f => { const p = { id: 64, name: 'RS-3-2-2k', state: 1, cellSize: 2048, schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2 } }; f.options.erasureCodingPolicies = [p, p]; }, /duplicate erasure coding policy/],
  ['invalid EC policy', f => { f.options.erasureCodingPolicies = [{ id: 0 }]; }, /invalid erasure coding policy/],
];

it.each(invalid)('rejects an FSImage with invalid %s', (_name, change, message) => {
  const f = fixture();
  change(f);
  expect(() => serializeHdfsFsImage(f.entries, f.metadata, f.history, f.options)).toThrow(message);
});

function rewriteSummary(image, change) {
  const length = image.readUInt32BE(image.length - 4);
  const offset = image.length - 4 - length;
  const reader = new ProtobufReader(image.subarray(offset, image.length - 4)).readDelimitedMessage();
  const summary = { sections: [] };
  for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
    if (field.fieldNumber === 1) summary.version = reader.readUInt32(field);
    else if (field.fieldNumber === 2) summary.layout = reader.readUInt32(field);
    else if (field.fieldNumber === 3) summary.codec = reader.readString(field);
    else if (field.fieldNumber === 4) {
      const section = reader.readMessage(field), value = {};
      for (let part = section.nextField(); part !== null; part = section.nextField()) {
        if (part.fieldNumber === 1) value.name = section.readString(part);
        else if (part.fieldNumber === 2) value.length = section.readUInt64(part);
        else if (part.fieldNumber === 3) value.offset = section.readUInt64(part);
        else section.skipField(part);
      }
      summary.sections.push(value);
    } else reader.skipField(field);
  }
  change(summary);
  const writer = new ProtobufWriter().writeUInt32(1, summary.version).writeUInt32(2, summary.layout);
  if (summary.codec !== undefined) writer.writeString(3, summary.codec);
  for (const section of summary.sections) {
    writer.writeMessage(4, new ProtobufWriter().writeString(1, section.name)
      .writeUInt64(2, section.length).writeUInt64(3, section.offset));
  }
  const encoded = writer.toDelimitedBuffer(), footer = Buffer.alloc(4);
  footer.writeUInt32BE(encoded.length);
  return Buffer.concat([image.subarray(0, offset), encoded, footer]);
}

function rewriteSection(image, name, change) {
  let sections;
  rewriteSummary(image, summary => { sections = summary.sections; });
  const summaryOffset = image.length - 4 - image.readUInt32BE(image.length - 4);
  const parts = [image.subarray(0, 8)], updated = [];
  let offset = 8n;
  for (const section of sections) {
    const start = Number(section.offset), end = start + Number(section.length);
    const original = image.subarray(start, end);
    const data = section.name === name ? change(original) : original;
    updated.push({ ...section, offset, length: BigInt(data.length) });
    parts.push(data);
    offset += BigInt(data.length);
  }
  parts.push(image.subarray(summaryOffset));
  return rewriteSummary(Buffer.concat(parts), summary => { summary.sections = updated; });
}

function omitFields(message, omitted) {
  const reader = new ProtobufReader(message), parts = [];
  while (!reader.isAtEnd) {
    const start = reader.position, field = reader.nextField();
    reader.skipField(field);
    if (!omitted.includes(field.fieldNumber)) parts.push(message.subarray(start, reader.position));
  }
  return Buffer.concat(parts);
}

function rewriteRecord(data, index, change) {
  const parts = [];
  let recordIndex = 0;
  for (let offset = 0; offset < data.length;) {
    const record = decodeDelimitedMessage(data, offset);
    parts.push(encodeDelimitedMessage(recordIndex++ === index ? change(record.message) : record.message));
    offset = record.nextOffset;
  }
  if (recordIndex <= index) throw new Error('FSImage record not found');
  return Buffer.concat(parts);
}

function rewriteRecords(data, change) {
  const records = [];
  for (let offset = 0, index = 0; offset < data.length; index++) {
    const record = decodeDelimitedMessage(data, offset);
    records.push(encodeDelimitedMessage(change(record.message, index)));
    offset = record.nextOffset;
  }
  return Buffer.concat(records);
}

it('reads FSImage sections and nested records with future protobuf fields', () => {
  const f = fixture();
  f.history.snapshots[0].entries = f.entries.slice(1).map(entry => ({ ...entry }));
  f.entries[3].path = '/data/sub/renamed';
  f.entries[3].underConstruction = true;
  f.entries[3].clientName = 'writer';
  f.entries[3].blocks = [{ blockId: 10n, generationStamp: 3n, numBytes: 20n, fileOffset: 0n, complete: false }];
  f.entries[3].length = 20n;
  f.entries[3].aclEntries = parseAclSpec('user::rw-,user:user06:r--,group::r--,mask::r--,other::r--');
  f.entries[3].xAttrs = [{ namespace: XAttrNamespace.USER, name: 'tag', value: Buffer.from('saved') }];
  f.entries.push({ ...inode('/data/link', 16389n), symlink: 'sub/renamed', replication: 0, blockSize: 0n });
  const image = serializeHdfsFsImage(f.entries, f.metadata, f.history);
  const inodeFields = { 4: { 6: {}, 7: {}, 8: {}, 9: { 1: {} } }, 5: { 5: {}, 6: { 1: {} }, 7: { 1: {} } }, 6: {} };
  const sections = {
    NS_INFO: () => ({}), ERASURE_CODING: () => ({ 1: { 2: { 4: {} } } }),
    INODE: index => index === 0 ? {} : inodeFields, INODE_DIR: () => ({}),
    FILES_UNDERCONSTRUCTION: () => ({}), SNAPSHOT: index => index === 0 ? {} : { 2: inodeFields },
    SNAPSHOT_DIFF: () => ({}), INODE_REFERENCE: () => ({}), STRING_TABLE: () => ({}),
  };
  let extended = image;
  for (const [name, fields] of Object.entries(sections)) {
    extended = rewriteSection(extended, name, data => rewriteRecords(data,
      (message, index) => addProtobufForwardFields(message, fields(index))));
  }
  expect(parseHdfsFsImage(extended)).toEqual(parseHdfsFsImage(image));
});

function rewriteInodePayload(image, inodeId, payloadField, change) {
  return rewriteSection(image, 'INODE', data => {
    const parts = [];
    for (let offset = 0; offset < data.length;) {
      const record = decodeDelimitedMessage(data, offset);
      const reader = new ProtobufReader(record.message);
      let id, payload;
      for (let field = reader.nextField(); field !== null; field = reader.nextField()) {
        if (field.fieldNumber === 2 && offset !== 0) id = reader.readUInt64(field);
        else if (field.fieldNumber === payloadField && offset !== 0) payload = reader.readBytes(field);
        else reader.skipField(field);
      }
      const message = id === inodeId
        ? Buffer.concat([omitFields(record.message, [payloadField]), new ProtobufWriter()
          .writeMessage(payloadField, change(payload)).toBuffer()])
        : record.message;
      parts.push(encodeDelimitedMessage(message));
      offset = record.nextOffset;
    }
    return Buffer.concat(parts);
  });
}

it('validates file and directory fields when reading an FSImage', () => {
  const f = fixture(), image = serializeHdfsFsImage(f.entries, f.metadata, f.history);
  const append = (payload, field) => Buffer.concat([payload, field.toBuffer()]);
  const cases = [
    [16388n, 4, p => omitFields(p, [5]), /file inode is missing required fields/],
    [16388n, 4, p => append(p, new ProtobufWriter().writeUInt32(10, 99)), /unknown storage policy ID/],
    [16388n, 4, p => append(p, new ProtobufWriter().writeUInt32(12, 128)), /invalid erasure coding policy ID/],
    [16388n, 4, p => append(p, new ProtobufWriter().writeEnum(11, 1)), /block type does not match/],
    [16388n, 4, p => append(p, new ProtobufWriter().writeMessage(8,
      new ProtobufWriter().writeBytes(2, Buffer.from([1])))), /invalid packed-entry length/],
    [16388n, 4, p => append(p, new ProtobufWriter().writeMessage(9,
      new ProtobufWriter().writeMessage(1, new ProtobufWriter()))), /compact XAttr is missing its name/],
    [16387n, 5, p => omitFields(p, [1]), /directory inode is missing required fields/],
    [16387n, 5, p => append(p, new ProtobufWriter().writeUInt64(2, 1n << 63n)), /quota exceeds the signed 64-bit range/],
    [16387n, 5, p => append(p, new ProtobufWriter().writeMessage(7,
      new ProtobufWriter().writeMessage(1, new ProtobufWriter().writeEnum(1, HdfsStorageType.RAM_DISK)
        .writeUInt64(2, 1n)))), /storage type quota entry is invalid/],
  ];
  for (const [id, field, change, message] of cases) {
    expect(() => parseHdfsFsImage(rewriteInodePayload(image, id, field, change))).toThrow(message);
  }
});

it('validates section records and directory references when loading an FSImage', () => {
  const f = fixture(), image = serializeHdfsFsImage(f.entries, f.metadata, f.history);
  const omit = (index, fields) => data => rewriteRecord(data, index, message => omitFields(message, fields));
  const append = (index, fields) => data => rewriteRecord(data, index, message => Buffer.concat([message, fields.toBuffer()]));
  const record = writer => () => writer.toDelimitedBuffer();
  const cases = [
    ['NS_INFO', omit(0, [1]), /namespace info is missing required fields/],
    ['NS_INFO', append(0, new ProtobufWriter().writeUInt64(8, 12n)), /invalid last allocated striped block ID/],
    ['INODE', omit(0, [2]), /inode section header is invalid/],
    ['INODE', append(0, new ProtobufWriter().writeUInt64(2, 999n)), /inode count does not match/],
    ['INODE_DIR', record(new ProtobufWriter().writeUInt64(1, 16385n).writeUInt64(2, 999n)), /directory child is invalid/],
    ['INODE_DIR', record(new ProtobufWriter().writeUInt64(1, 16385n).writeUInt32(3, 999)), /invalid inode reference/],
    ['INODE_REFERENCE', record(new ProtobufWriter().writeUInt64(1, 16385n)), /inode reference is invalid/],
    ['FILES_UNDERCONSTRUCTION', record(new ProtobufWriter().writeUInt64(1, 16388n)), /under-construction file entry is invalid/],
    ['STRING_TABLE', omit(0, [2]), /string table header is invalid/],
    ['STRING_TABLE', omit(1, [1]), /string table entry is invalid/],
    ['STRING_TABLE', append(0, new ProtobufWriter().writeUInt32(1, 0)), /string table count does not match/],
    ['SNAPSHOT', omit(0, [1]), /snapshot section header is missing required fields/],
    ['SNAPSHOT', omit(1, [1]), /snapshot root record is invalid/],
    ['SNAPSHOT_DIFF', record(new ProtobufWriter().writeEnum(1, 3).writeUInt64(2, 16386n).writeUInt32(3, 0)), /unsupported type/],
    ['CACHE_MANAGER', omit(0, [3]), /Invalid HDFS FSImage CACHE_MANAGER header/],
    ['SECRET_MANAGER', data => Buffer.concat([data, encodeDelimitedMessage(Buffer.alloc(0))]), /section has extra records/],
  ];
  for (const [section, change, message] of cases) {
    expect(() => parseHdfsFsImage(rewriteSection(image, section, change)), section).toThrow(message);
  }
});

it('validates snapshot diffs and their block records', () => {
  const f = fixture(), image = serializeHdfsFsImage(f.entries, f.metadata, f.history);
  const header = type => new ProtobufWriter().writeEnum(1, type).writeUInt64(2, 16388n).writeUInt32(3, 1);
  const cases = [
    [new ProtobufWriter().writeEnum(1, 1), undefined, /snapshot diff entry is missing required fields/],
    [header(1), new ProtobufWriter().writeUInt32(1, 0), /file snapshot diff is missing required fields/],
    [header(1), new ProtobufWriter().writeUInt32(1, 0).writeUInt64(2, 0n)
      .writeMessage(5, new ProtobufWriter().writeUInt64(1, 10n).writeUInt64(2, 1n)), /block is missing required fields/],
    [header(2), new ProtobufWriter().writeUInt32(1, 0), /directory snapshot diff is invalid/],
    [header(2), new ProtobufWriter().writeUInt32(1, 0).writeUInt32(2, 1).writeUInt32(8, 999), /invalid inode reference/],
    [header(2), new ProtobufWriter().writeUInt32(1, 0).writeUInt32(2, 1).writeUInt32(6, 1),
      /created list entry is missing its name/, new ProtobufWriter()],
  ];
  for (const [head, diff, message, created] of cases) {
    const data = Buffer.concat([head, diff, created].filter(Boolean).map(record => record.toDelimitedBuffer()));
    expect(() => parseHdfsFsImage(rewriteSection(image, 'SNAPSHOT_DIFF', () => data))).toThrow(message);
  }
});

it('validates symbolic link targets and lease metadata when reading an FSImage', () => {
  const f = fixture();
  f.entries.push({ ...inode('/data/link', 16389n), symlink: 'sub/file', replication: 0, blockSize: 0n });
  f.entries[3].underConstruction = true;
  f.entries[3].clientName = 'writer';
  const image = serializeHdfsFsImage(f.entries, f.metadata);
  expect(parseHdfsFsImage(image).entries.find(entry => entry.path === '/data/link').symlink).toBe('sub/file');
  const cases = [
    [p => omitFields(p, [1]), /symbolic link inode is missing required fields/],
    [p => Buffer.concat([p, new ProtobufWriter().writeBytes(2, Buffer.from([0xff])).toBuffer()]), /target is not valid UTF-8/],
    [p => Buffer.concat([p, new ProtobufWriter().writeBytes(2, Buffer.alloc(0)).toBuffer()]), /symbolic link target is invalid/],
  ];
  for (const [change, message] of cases) {
    expect(() => parseHdfsFsImage(rewriteInodePayload(image, 16389n, 6, change))).toThrow(message);
  }
  const wrongLease = rewriteSection(image, 'FILES_UNDERCONSTRUCTION', data => rewriteRecord(data, 0, message =>
    Buffer.concat([omitFields(message, [2]), new ProtobufWriter().writeString(2, '/wrong').toBuffer()])));
  expect(() => parseHdfsFsImage(wrongLease)).toThrow(/lease metadata does not match/);
});

it('validates FSImage summaries and compression boundaries', () => {
  const f = fixture();
  const image = serializeHdfsFsImage(f.entries, f.metadata, f.history);
  expect(parseHdfsFsImage(image).snapshots[0].name).toBe('before');
  const badFooter = Buffer.from(image);
  badFooter.writeUInt32BE(0, badFooter.length - 4);
  expect(() => parseHdfsFsImage(badFooter)).toThrow(/summary footer/);
  const changes = [
    [s => { s.version = 2; }, /Unsupported HDFS FSImage version/],
    [s => { s.codec = 'example.UnknownCodec'; }, /Unsupported.*compression codec/],
    [s => { s.sections.push({ ...s.sections[0] }); }, /duplicate section/],
    [s => { s.sections[0].name = 'UNKNOWN'; }, /section UNKNOWN is not supported/],
    [s => { s.sections = s.sections.filter(x => x.name !== 'INODE'); }, /missing the INODE section/],
    [s => { s.sections[0].offset = 0n; }, /section is outside/],
  ];
  for (const [change, message] of changes) expect(() => parseHdfsFsImage(rewriteSummary(image, change))).toThrow(message);
  expect(() => serializeHdfsFsImage(f.entries, f.metadata, f.history, { compressionCodec: { className: 'example.Codec' } }))
    .toThrow(/cannot compress/);
  expect(() => serializeHdfsFsImage(f.entries, f.metadata, f.history, {
    compressionCodec: { className: 'example.Codec', compressBuffer() { throw new Error('failed'); } },
  })).toThrow(/Could not compress/);
  const compressed = serializeHdfsFsImage(f.entries, f.metadata, f.history, { compressionCodec: new DefaultCodec() });
  expect(() => parseHdfsFsImage(compressed, { getCodecByClassName: () => ({ className: 'example.Codec' }) }))
    .toThrow(/cannot decompress/);
  expect(() => parseHdfsFsImage(compressed, { getCodecByClassName: () => ({
    className: 'example.Codec', decompressBuffer() { throw new Error('failed'); },
  }) })).toThrow(/Could not decompress/);
});

it('checks inode names, types and parent relationships in loaded images', () => {
  const f = fixture(), image = serializeHdfsFsImage(f.entries, f.metadata);
  const change = (index, fields, extra) => rewriteSection(image, 'INODE', data =>
    rewriteRecord(data, index, message => Buffer.concat([omitFields(message, fields), extra.toBuffer()])));
  const cases = [
    [1, [2], new ProtobufWriter().writeUInt64(2, 900n), /missing the root inode/],
    [4, [3], new ProtobufWriter().writeBytes(3, Buffer.from([0xff])), /invalid UTF-8 name/],
    [4, [3], new ProtobufWriter().writeString(3, '..'), /invalid local name/],
    [4, [1], new ProtobufWriter().writeEnum(1, 99), /unsupported or inconsistent type/],
    [4, [3], new ProtobufWriter(), /inode is missing required fields/],
  ];
  for (const [index, fields, extra, message] of cases) {
    expect(() => parseHdfsFsImage(change(index, fields, extra))).toThrow(message);
  }
  const orphan = rewriteSection(image, 'INODE_DIR', data => rewriteRecord(data, 0, message => omitFields(message, [2])));
  expect(() => parseHdfsFsImage(orphan)).toThrow(/inode without a parent/);
});

it('validates stored ACL feature encodings', () => {
  const f = fixture(), image = serializeHdfsFsImage(f.entries, f.metadata);
  const feature = (...values) => {
    const packed = Buffer.alloc(values.length * 4);
    values.forEach((value, index) => packed.writeUInt32LE(value, index * 4));
    return new ProtobufWriter().writeMessage(8, new ProtobufWriter().writeBytes(2, packed)).toBuffer();
  };
  const cases = [
    [feature(0x40 | (2 << 3) | 7), /name for a nameless type/],
    [feature(4), /redundantly stores permission bits/],
    [feature((1 << 3) | 4, (1 << 3) | 4), /ACL feature is invalid/],
    [new ProtobufWriter().writeMessage(8, new ProtobufWriter().writeUInt32(2, 1)).toBuffer(), /invalid wire type/],
  ];
  for (const [field, message] of cases) {
    const changed = rewriteInodePayload(image, 16388n, 4, payload => Buffer.concat([payload, field]));
    expect(() => parseHdfsFsImage(changed)).toThrow(message);
  }
});

it('validates erasure coding references before writing an image', () => {
  const policy = HDFS_SYSTEM_ERASURE_CODING_POLICIES[0];
  const cases = [
    [f => { f.entries[3].erasureCodingPolicyId = 127; }, /unknown erasure coding policy ID/],
    [f => {
      f.entries[3].erasureCodingPolicyId = policy.id;
      f.entries[3].blocks = [{ blockId: 10n, generationStamp: 1n, numBytes: 1n, fileOffset: 0n, complete: true }];
      f.entries[3].length = 1n;
    }, /invalid block group ID/],
    [f => { f.entries[3].xAttrs = [{ namespace: XAttrNamespace.SYSTEM,
      name: HDFS_ERASURE_CODING_POLICY_XATTR_NAME, value: Buffer.from('unknown') }]; }, /invalid erasure coding policy XAttr/],
    [f => { f.entries[1].xAttrs = [{ namespace: XAttrNamespace.SYSTEM,
      name: HDFS_ERASURE_CODING_POLICY_XATTR_NAME, value: encodeHdfsErasureCodingPolicyXAttrValue('unknown') }]; },
    /unknown erasure coding policy/],
  ];
  for (const [change, message] of cases) {
    const f = fixture();
    change(f);
    expect(() => serializeHdfsFsImage(f.entries, f.metadata)).toThrow(message);
  }
});
