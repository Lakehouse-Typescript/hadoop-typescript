import { readFile, writeFile } from 'node:fs/promises';
import { expect, it } from 'vitest';
import { Configuration } from '../src/common/config/index.js';
import { GzipCodec, Text, WritableComparator } from '../src/common/io/index.js';
import { HashPartitioner } from '../src/mapreduce/classes.js';
import { LocalMapOutputSpiller, LocalRecordSpool, LocalShuffleWorkspace, compactSortedRuns,
  compressShuffleSegments, decompressShuffleSegments, disposeSegments, openMergedRecords,
  openRecordSegment } from '../src/mapreduce/local-shuffle.js';

it('compresses, merges and recovers sorted shuffle runs without losing records', async () => {
  const configuration = new Configuration();
  const classes = { configuration, keyClass: Text, valueClass: Text };
  const comparator = WritableComparator.get(Text, configuration);
  const workspace = new LocalShuffleWorkspace(configuration), originals = [];
  const read = source => {
    const rows = [];
    try {
      let record;
      while ((record = source.next()) !== undefined) rows.push([record.key.toString(), record.value.toString()]);
      expect(source.getProgress()).toBe(1);
      return rows;
    } finally { source.close(); }
  };
  try {
    for (let i = 4; i >= 0; i--) {
      const spiller = new LocalMapOutputSpiller(workspace, classes, new HashPartitioner(), 1, comparator);
      spiller.write(new Text('key-' + i), new Text('value-' + i));
      spiller.write(new Text('same'), new Text(String(i)));
      originals.push(...spiller.finish());
      expect(spiller.finish()).toHaveLength(1);
      expect(() => spiller.write(new Text('late'), new Text('late'))).toThrow(/finished/);
    }
    const codec = new GzipCodec(configuration);
    const compressed = await compressShuffleSegments(originals, workspace, codec);
    const restored = await decompressShuffleSegments(compressed, workspace, codec, { preserveInputs: true });
    expect(read(openRecordSegment(restored[0], classes))).toEqual([['key-4', 'value-4'], ['same', '4']]);
    const merged = compactSortedRuns(restored, 2, workspace, classes, comparator, { preserveInputs: true, mergeToSingle: true });
    expect(merged).toHaveLength(1);
    expect(read(openMergedRecords(merged, classes, comparator))).toEqual([
      ...[0, 1, 2, 3, 4].map(i => ['key-' + i, 'value-' + i]),
      ...[4, 3, 2, 1, 0].map(i => ['same', String(i)]),
    ]);
    expect(read(openRecordSegment(restored[0], classes))).toHaveLength(2);
    disposeSegments(merged); disposeSegments(restored); disposeSegments(compressed);
  } finally { workspace.cleanup(); }
});

it('detects damaged shuffle segments and cleans up failed attempts', async () => {
  const configuration = new Configuration(), classes = { configuration, keyClass: Text, valueClass: Text };
  const workspace = new LocalShuffleWorkspace(configuration), codec = new GzipCodec(configuration);
  try {
    const checkpoint = workspace.checkpoint();
    const spool = new LocalRecordSpool(workspace, classes, 'attempt');
    spool.write(new Text('key'), new Text('value'));
    const segment = spool.finish();
    expect(() => spool.write(new Text('late'), new Text('late'))).toThrow(/finished/);
    expect(() => spool.finish()).toThrow(/more than once/);
    const bytes = await readFile(segment.file.path);
    bytes[bytes.length - 1] ^= 1;
    await writeFile(segment.file.path, bytes);
    const reader = openRecordSegment(segment, classes);
    try { reader.next(); expect(() => reader.next()).toThrow(/checksum mismatch/); }
    finally { reader.close(); }
    await expect(compressShuffleSegments([segment], workspace, codec)).rejects.toThrow(/checksum mismatch/);
    workspace.cleanupSince(checkpoint);
    expect(() => workspace.cleanupSince(-1)).toThrow();
    workspace.cleanup();
    expect(() => workspace.createFile('late')).toThrow(/removed/);
  } finally { workspace.cleanup(); }
});

it('validates spill configuration, writable records and partition assignments', () => {
  const configuration = new Configuration(), classes = { configuration, keyClass: Text, valueClass: Text };
  const workspace = new LocalShuffleWorkspace(configuration), comparator = WritableComparator.get(Text, configuration);
  const make = (partitions = 1, partitioner = new HashPartitioner()) =>
    new LocalMapOutputSpiller(workspace, classes, partitioner, partitions, comparator);
  try {
    configuration.set('mapreduce.task.io.sort.mb', '0');
    expect(() => make()).toThrow(/sort.mb/);
    configuration.set('mapreduce.task.io.sort.mb', '1');
    configuration.set('mapreduce.map.sort.spill.percent', '1.1');
    expect(() => make()).toThrow(/spill.percent/);
    configuration.set('mapreduce.map.sort.spill.percent', '0.8');
    expect(() => make(0)).toThrow(/partitions/);
    const writer = make(1, { getPartition: () => 1 });
    expect(() => writer.write({}, new Text('value'))).toThrow(/implement Writable/);
    expect(() => writer.write(new Text('key'), new Text('value'))).toThrow(/Partitioner returned/);
    class OtherText extends Text {}
    expect(() => writer.write(new OtherText('key'), 'value')).toThrow(/implement Writable/);
    expect(() => new LocalMapOutputSpiller(workspace, { ...classes, keyClass: OtherText }, new HashPartitioner(), 1, comparator)
      .write(new Text('key'), new Text('value'))).toThrow(/instance of OtherText/);
    class PartialText extends Text { readFields() {} }
    expect(() => new LocalMapOutputSpiller(workspace, { ...classes, keyClass: PartialText }, new HashPartitioner(), 1, comparator)
      .write(new PartialText('key'), new Text('value'))).toThrow(/unread bytes/);
    expect(() => compactSortedRuns([], 1, workspace, classes, comparator)).toThrow(/sort.factor/);
  } finally { workspace.cleanup(); }
});

it('keeps original runs readable when merging or decompression fails', async () => {
  const configuration = new Configuration(), classes = { configuration, keyClass: Text, valueClass: Text };
  const workspace = new LocalShuffleWorkspace(configuration), comparator = WritableComparator.get(Text, configuration);
  try {
    const segments = ['a', 'b'].map(key => {
      const spool = new LocalRecordSpool(workspace, classes, 'run');
      spool.write(new Text(key), new Text(key));
      return spool.finish();
    });
    const failure = new Error('merge interrupted');
    expect(() => compactSortedRuns(segments, 2, workspace, classes, comparator, {
      preserveInputs: true, mergeToSingle: true, onMergedRecords() { throw failure; },
    })).toThrow(failure);
    const invalidComparator = { compare: () => NaN };
    const merged = openMergedRecords(segments, classes, invalidComparator);
    try { expect(() => merged.next()).toThrow(/non-finite/); } finally { merged.close(); }
    for (const segment of segments) {
      const reader = openRecordSegment(segment, classes);
      try { expect(reader.next().key.toString()).toBe(segment === segments[0] ? 'a' : 'b'); } finally { reader.close(); }
    }
    const codec = new GzipCodec(configuration);
    const [compressed] = await compressShuffleSegments([segments[0]], workspace, codec);
    const bytes = await readFile(compressed.file.path); bytes[0] = 0;
    await writeFile(compressed.file.path, bytes);
    await expect(decompressShuffleSegments([compressed], workspace, codec, { preserveInputs: true })).rejects.toThrow();
  } finally { workspace.cleanup(); }
});
