import { expect, it } from 'vitest';
import { DataOutputBuffer, WritableUtils } from '../src/common/io/index.js';
import { FileSplit } from '../src/mapreduce/input/file-split.js';
import { decodeJobSplitFiles, decodeJobSplitMetaInfo } from '../src/mapreduce/split/job-split-reader.js';
import { encodeJobSplitFiles } from '../src/mapreduce/split/job-split-writer.js';

function metadata(entries, version = 1, count = entries.length) {
  const output = new DataOutputBuffer();
  output.write(Buffer.from('META-SPL'));
  WritableUtils.writeVInt(output, version);
  WritableUtils.writeVInt(output, count);
  for (const { offset, length, locations = [] } of entries) {
    WritableUtils.writeVInt(output, locations.length);
    for (const location of locations) WritableUtils.writeString(output, location);
    WritableUtils.writeVLong(output, offset);
    WritableUtils.writeVLong(output, length);
  }
  return output.toBuffer();
}

it('validates split metadata versions, ranges and lengths', () => {
  const encoded = encodeJobSplitFiles([new FileSplit('/input', 0, 10, ['host']), new FileSplit('/input', 10, 20)]);
  const [first, second] = encoded.splits;
  expect(decodeJobSplitFiles(encoded.splitFile, encoded.metaInfoFile).map(item => item.split.getLength())).toEqual([10n, 20n]);
  const changedVersion = Buffer.from(encoded.splitFile);
  changedVersion.writeInt32BE(2, 3);
  expect(() => decodeJobSplitFiles(changedVersion, encoded.metaInfoFile)).toThrow(/job.split version/);
  expect(() => decodeJobSplitMetaInfo(metadata([], 2))).toThrow(/metainfo version/);
  expect(() => decodeJobSplitMetaInfo(metadata([], 1, 3))).toThrow(/exceeds/);
  expect(() => decodeJobSplitMetaInfo(metadata([{ offset: -1n, length: 0n }]))).toThrow(/Negative/);
  expect(() => decodeJobSplitMetaInfo(metadata([{ offset: 7n, length: -1n }]))).toThrow(/Negative/);
  expect(() => decodeJobSplitMetaInfo(metadata([{ offset: 7n, length: 1n }, { offset: 7n, length: 1n }]))).toThrow(/increasing/);
  expect(() => decodeJobSplitMetaInfo(Buffer.concat([encoded.metaInfoFile, Buffer.from([0])]))).toThrow(/trailing/);
  expect(() => decodeJobSplitFiles(encoded.splitFile, metadata([{ offset: first.startOffset + 1n, length: 10n }]))).toThrow(/noncontiguous/);
  expect(() => decodeJobSplitFiles(encoded.splitFile, metadata([
    { offset: first.startOffset, length: 10n }, { offset: BigInt(encoded.splitFile.length + 1), length: 20n },
  ]))).toThrow(/range/);
  expect(() => decodeJobSplitFiles(encoded.splitFile, metadata([
    { offset: first.startOffset, length: 11n }, { offset: second.startOffset, length: 20n },
  ]))).toThrow(/metadata records/);
  expect(() => decodeJobSplitFiles(encoded.splitFile, metadata([]))).toThrow(/trailing bytes/);
  expect(() => decodeJobSplitFiles(encoded.splitFile, encoded.metaInfoFile, {
    createSplit: () => { const split = new FileSplit(); split.getLength = () => -1; return split; },
  })).toThrow(/nonnegative/);
});
