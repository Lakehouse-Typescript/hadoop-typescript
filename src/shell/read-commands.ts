import { Readable, Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import avro, { type Type } from 'avsc';
import {
  GlobPattern, HadoopIOException, Path, type FileStatus, type FSDataInputStream,
} from '../common/fs/index.js';
import { CompressionCodecFactory } from '../common/io/compression-codec-factory.js';
import { GzipCodec, type CompressionCodec } from '../common/io/compression-codec.js';
import { SequenceFileReader } from '../common/io/sequence-file.js';
import { formatJavaDouble, formatJavaFloat } from '../common/java-number.js';
import { childPath, parseOptions, requireArgs, ShellUsageError } from './common.js';
import { displayPath, type CommandContext } from './command-context.js';
import type { ShellCommand } from './commands.js';

const readSize = 128 * 1024;
const maximumSequenceFileBytes = 1024 * 1024 * 1024;

type Expression = (path: Path, name: string) => Promise<boolean>;

const find: ShellCommand = {
  usage: '[path ...] [-name pattern | -iname pattern | -print | -print0 | -a] ...',
  description: 'Find files that match an expression.',
  async run(context, args) {
    const paths: string[] = [];
    let index = 0;
    while (index < args.length && !args[index]!.startsWith('-')) paths.push(args[index++]!);
    const expression = parseExpression(context, args.slice(index));
    await context.forPaths(paths.length === 0 ? ['.'] : paths, async ({ fs, path, status }, original) => {
      const visit = async (current: Path, info: FileStatus): Promise<void> => {
        await expression(current, displayPath(current, original));
        if (!info.isDirectory() || info.isSymlink()) return;
        for (const child of await fs.listStatus(current)) {
          const location = childPath(current, child.getPath().getName());
          await visit(location, await fs.getFileLinkStatus(location));
        }
      };
      await visit(path, status);
    });
  },
};

function parseExpression(context: CommandContext, args: readonly string[]): Expression {
  const steps: Expression[] = [];
  let hasAction = false;
  let expectsOperand = false;
  for (let index = 0; index < args.length; index += 1) {
    const arg = args[index]!;
    if (arg === '-a' || arg === '-and') {
      if (steps.length === 0 || expectsOperand) throw new ShellUsageError('Expected an expression before ' + arg);
      expectsOperand = true;
      continue;
    }
    expectsOperand = false;
    if (arg === '-name' || arg === '-iname') {
      const value = args[++index];
      if (value === undefined) throw new ShellUsageError('Missing value for ' + arg);
      const insensitive = arg === '-iname';
      const pattern = new GlobPattern(insensitive ? value.toLowerCase() : value);
      steps.push(async (path) => pattern.matches(insensitive ? path.getName().toLowerCase() : path.getName()));
    } else if (arg === '-print' || arg === '-print0') {
      hasAction = true;
      const terminator = arg === '-print' ? '\n' : '\0';
      steps.push(async (_path, name) => {
        await context.print(name + terminator);
        return true;
      });
    } else {
      throw new ShellUsageError('Unexpected argument: ' + arg);
    }
  }
  if (expectsOperand) throw new ShellUsageError('Expected an expression after ' + args.at(-1));
  if (!hasAction) {
    steps.push(async (_path, name) => {
      await context.print(name + '\n');
      return true;
    });
  }
  return async (path, name) => {
    for (const step of steps) if (!await step(path, name)) return false;
    return true;
  };
}

const text: ShellCommand = {
  usage: 'path ...',
  description: 'Write compressed files, SequenceFiles, and Avro files as text.',
  async run(context, args) {
    const { args: paths } = parseOptions(args, []);
    requireArgs(paths, 1);
    await context.forPaths(paths, async ({ fs, path }) => {
      const status = await fs.getFileStatus(path);
      if (status.isDirectory()) throw new HadoopIOException('Is a directory');
      const input = await fs.open(path);
      try {
        const header = await readHeader(input);
        input.seek(0n);
        if (header.toString('latin1') === 'SEQ') await printSequenceFile(context, input, status.getLen());
        else if (header.toString('latin1') === 'Obj') await printAvroFile(context, input);
        else {
          const factory = new CompressionCodecFactory(context.pool.configuration);
          const codec = header[0] === 0x1f && header[1] === 0x8b
            ? factory.getCodecByClassName(GzipCodec.JAVA_CLASS_NAME) : factory.getCodec(path);
          await printDecoded(context, input, codec);
        }
      } finally {
        await input.close();
      }
    });
  },
};

async function readHeader(input: FSDataInputStream): Promise<Buffer> {
  const header = Buffer.alloc(3);
  let length = 0;
  while (length < header.byteLength) {
    const count = await input.read(header, length, header.byteLength - length);
    if (count <= 0) break;
    length += count;
  }
  return header.subarray(0, length);
}

async function* readChunks(input: FSDataInputStream): AsyncGenerator<Buffer> {
  for (;;) {
    const buffer = Buffer.allocUnsafe(readSize);
    const count = await input.read(buffer);
    if (count < 0) return;
    if (count === 0) throw new HadoopIOException('Input stream made no progress');
    yield buffer.subarray(0, count);
  }
}

async function printDecoded(
  context: CommandContext, input: FSDataInputStream, codec: CompressionCodec | undefined,
): Promise<void> {
  if (codec === undefined) {
    for await (const chunk of readChunks(input)) await context.print(chunk);
    return;
  }
  await pipeline(Readable.from(readChunks(input)), codec.createDecompressor(), async (source) => {
    for await (const chunk of source) await context.print(chunk as Buffer);
  });
}

async function printSequenceFile(context: CommandContext, input: FSDataInputStream, length: bigint): Promise<void> {
  if (length > BigInt(maximumSequenceFileBytes)) {
    throw new HadoopIOException('SequenceFile exceeds the ' + maximumSequenceFileBytes + ' byte limit');
  }
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of readChunks(input)) {
    size += chunk.byteLength;
    if (size > maximumSequenceFileBytes) throw new HadoopIOException('SequenceFile grew while it was being read');
    chunks.push(chunk);
  }
  const reader = new SequenceFileReader(Buffer.concat(chunks), { configuration: context.pool.configuration });
  for (let entry = reader.next(); entry !== null; entry = reader.next()) {
    await context.print(String(entry.key) + '\t' + String(entry.value) + '\n');
  }
}

// Avro longs exceed the safe integer range, so read them as bigint values.
const avroLong = avro.types.LongType.__with({
  fromBuffer: (bytes: Buffer): bigint => bytes.readBigInt64LE(),
  toBuffer: (value: bigint): Buffer => {
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeBigInt64LE(value);
    return bytes;
  },
  fromJSON: (value: number | bigint): bigint => BigInt(value),
  toJSON: (value: bigint): string => value.toString(),
  isValid: (value: unknown): boolean => typeof value === 'bigint' && BigInt.asIntN(64, value) === value,
  compare: (left: bigint, right: bigint): number => left < right ? -1 : left > right ? 1 : 0,
});

async function printAvroFile(context: CommandContext, input: FSDataInputStream): Promise<void> {
  let type: Type | undefined;
  const decoder = new avro.streams.BlockDecoder({
    parseHook: (schema) => {
      type = avro.Type.forSchema(schema, { registry: { long: avroLong }, wrapUnions: true });
      return type;
    },
  });
  await pipeline(Readable.from(readChunks(input)), decoder as unknown as Transform, async (source) => {
    for await (const value of source) await context.print(formatAvroJson(type!, value) + '\n');
  });
}

/** Encodes a value as Java's Avro `JsonEncoder` does. */
function formatAvroJson(type: Type, value: unknown): string {
  if (type instanceof avro.types.RecordType) {
    const record = value as Readonly<Record<string, unknown>>;
    return `{${type.fields.map((field) => (
      formatJsonString(field.name) + ':' + formatAvroJson(field.type, record[field.name])
    )).join(',')}}`;
  }
  if (type instanceof avro.types.ArrayType) {
    return `[${(value as readonly unknown[]).map((item) => formatAvroJson(type.itemsType, item)).join(',')}]`;
  }
  if (type instanceof avro.types.MapType) {
    const valuesType = type.valuesType as Type;
    return `{${Object.entries(value as Readonly<Record<string, unknown>>).map(([key, item]) => (
      formatJsonString(key) + ':' + formatAvroJson(valuesType, item)
    )).join(',')}}`;
  }
  if (type instanceof avro.types.WrappedUnionType) {
    if (value === null) return 'null';
    const [branch, item] = Object.entries(value as Readonly<Record<string, unknown>>)[0]!;
    const branchType = type.types.find((candidate) => candidate.branchName === branch)!;
    return `{${formatJsonString(branch)}:${formatAvroJson(branchType, item)}}`;
  }
  switch (type.typeName) {
    case 'float':
    case 'double': {
      const text = type.typeName === 'float' ? formatJavaFloat(value as number) : formatJavaDouble(value as number);
      return Number.isFinite(value) ? text : `"${text}"`;
    }
    case 'bytes':
    case 'fixed':
      return formatJsonString(Buffer.from(value as Uint8Array).toString('latin1'));
    case 'string':
    case 'enum':
      return formatJsonString(value as string);
    default:
      return String(value);
  }
}

/** Java's encoder writes escapes in uppercase and escapes characters outside the basic plane. */
function formatJsonString(value: string): string {
  return JSON.stringify(value)
    .replace(/\\(?:u([0-9a-f]{4})|.)/g, (escape, digits?: string) => digits === undefined ? escape : '\\u' + digits.toUpperCase())
    .replace(/[\ud800-\udfff]/g, (unit) => '\\u' + unit.charCodeAt(0).toString(16).toUpperCase());
}

export const readCommands: ReadonlyArray<readonly [string, ShellCommand]> = [['-find', find], ['-text', text]];
