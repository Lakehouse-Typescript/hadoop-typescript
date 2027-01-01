import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import avro, { type Type } from 'avsc';
import { HadoopIOException } from '../../common/fs/errors.js';
import type { FileSystem } from '../../common/fs/file-system.js';
import { FsPermission } from '../../common/fs/fs-permission.js';
import { Path } from '../../common/fs/path.js';

const namespace = 'org.apache.hadoop.mapreduce.jobhistory';
const maximumRecordBytes = 64 * 1024 * 1024;
const maximumHeaderBytes = 1024 * 1024;
const long = avro.types.LongType.__with({
  fromBuffer: (bytes: Buffer): bigint => bytes.readBigInt64LE(),
  toBuffer: (value: bigint): Buffer => {
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeBigInt64LE(value);
    return bytes;
  },
  fromJSON: (value: number | bigint): bigint => BigInt(value),
  toJSON: (value: bigint): bigint => value,
  isValid: (value: unknown): boolean => typeof value === 'bigint' && BigInt.asIntN(64, value) === value,
  compare: (left: bigint, right: bigint): number => left < right ? -1 : left > right ? 1 : 0,
});

export type HadoopHistoryFormat = 'json' | 'binary';

export interface HadoopJobHistoryEvent {
  readonly type: string;
  readonly name: string;
  readonly datum: Readonly<Record<string, unknown>>;
}

interface SchemaObject {
  readonly type: string;
  readonly name?: string;
  readonly fields?: readonly { readonly name: string; readonly type: Schema; readonly [key: string]: unknown }[];
  readonly items?: Schema;
  readonly values?: Schema;
  readonly [key: string]: unknown;
}
type Schema = string | SchemaObject | readonly Schema[];

let compiled: { readonly schema: Schema; readonly type: Type } | undefined;

function historySchema(): { readonly schema: Schema; readonly type: Type } {
  if (compiled !== undefined) return compiled;
  const source = readFileSync(new URL('./Events.avpr', import.meta.url), 'utf8');
  const protocol = JSON.parse(source.slice(source.indexOf('{"namespace"'))) as {
    namespace: string; types: SchemaObject[];
  };
  const definitions = new Map(protocol.types.map((type) => [type.name!, type]));
  const defined = new Set<string>();
  const expand = (schema: Schema): Schema => {
    if (typeof schema === 'string') {
      const definition = definitions.get(schema);
      if (definition === undefined || defined.has(schema)) return schema;
      defined.add(schema);
      return expand(definition);
    }
    if (Array.isArray(schema)) return schema.map(expand);
    const object = schema as SchemaObject;
    return {
      ...object,
      ...(object.fields === undefined ? {} : {
        fields: object.fields.map((field) => ({ ...field, type: expand(field.type) })),
      }),
      ...(object.items === undefined ? {} : { items: expand(object.items) }),
      ...(object.values === undefined ? {} : { values: expand(object.values) }),
    };
  };
  const schema = { ...expand('Event') as SchemaObject, namespace: protocol.namespace };
  compiled = { schema, type: compileSchema(schema) };
  return compiled;
}

function compileSchema(schema: unknown): Type {
  return avro.Type.forSchema(schema as Parameters<typeof avro.Type.forSchema>[0], {
    wrapUnions: 'always',
    typeHook: (value: unknown) => value === 'long' ? long : undefined,
  });
}

export function historyUnion(name: string, datum: unknown): Record<string, unknown> {
  return { [name === 'string' ? name : namespace + '.' + name]: datum };
}

function eventRecord(event: HadoopJobHistoryEvent): Record<string, unknown> {
  return { type: event.type, event: historyUnion(event.name, event.datum) };
}

// Preserve all 64 bits of counters in Avro JSON.
function stringify(value: unknown): string {
  if (typeof value === 'bigint') return value.toString();
  if (Array.isArray(value)) return '[' + value.map(stringify).join(',') + ']';
  if (value !== null && typeof value === 'object') {
    return '{' + Object.entries(value).map(([key, item]) => JSON.stringify(key) + ':' + stringify(item)).join(',') + '}';
  }
  const encoded = JSON.stringify(value);
  if (encoded === undefined) throw new HadoopIOException('Invalid history value');
  return encoded;
}

/** Writes a Hadoop history stream and publishes it atomically at the destination. */
export async function writeHadoopJobHistory(
  fs: FileSystem, path: Path, events: AsyncIterable<HadoopJobHistoryEvent> | Iterable<HadoopJobHistoryEvent>,
  format: HadoopHistoryFormat = 'binary',
): Promise<void> {
  const { schema, type } = historySchema();
  const parent = path.getParent();
  if (parent === undefined) throw new HadoopIOException('History path must have a parent');
  const temporary = new Path(parent, '.' + path.getName() + '.' + randomUUID() + '.tmp');
  let published = false;
  try {
    const output = await fs.create(temporary, { overwrite: false, permission: new FsPermission(0o660) });
    try {
      await output.write((format === 'binary' ? 'Avro-Binary' : 'Avro-Json') + '\n' + JSON.stringify(schema) + '\n');
      for await (const event of events) {
        const record = eventRecord(event);
        if (!type.isValid(record)) throw new HadoopIOException('Invalid history event: ' + event.type);
        const bytes = format === 'binary' ? type.toBuffer(record) : Buffer.from(stringify(record) + '\n');
        if (bytes.length > maximumRecordBytes) throw new HadoopIOException('History event exceeds the size limit');
        await output.write(bytes);
      }
    } finally {
      await output.close();
    }
    if (await fs.exists(path) || !await fs.rename(temporary, path)) {
      throw new HadoopIOException('Could not publish job history: ' + path);
    }
    published = true;
  } finally {
    if (!published) await fs.delete(temporary).catch(() => false);
  }
}

function parseLossless(text: string): unknown {
  const parse = JSON.parse as (text: string, reviver: (
    key: string, value: unknown, context?: { source?: string },
  ) => unknown) => unknown;
  return parse(text, (_key, value, context) => {
    if (typeof value === 'number' && !Number.isSafeInteger(value) && context?.source !== undefined
      && /^-?\d+$/.test(context.source)) return BigInt(context.source);
    return value;
  });
}

function decodeEvent(value: unknown): HadoopJobHistoryEvent {
  if (value === null || typeof value !== 'object') throw new HadoopIOException('Invalid history event');
  const record = value as { type?: unknown; event?: unknown };
  if (typeof record.type !== 'string' || record.event === null || typeof record.event !== 'object') {
    throw new HadoopIOException('Invalid history event');
  }
  const entries = Object.entries(record.event);
  if (entries.length !== 1) throw new HadoopIOException('Invalid history event union');
  const [name, datum] = entries[0]!;
  if (datum === null || typeof datum !== 'object') throw new HadoopIOException('Invalid history event data');
  return { type: record.type, name: name.slice(name.lastIndexOf('.') + 1), datum: datum as Record<string, unknown> };
}

/** Reads JSON or binary Hadoop history without loading the entire file into memory. */
export async function* readHadoopJobHistory(fs: FileSystem, path: Path): AsyncGenerator<HadoopJobHistoryEvent> {
  const input = await fs.open(path);
  const chunkSize = 64 * 1024;
  let storage = Buffer.allocUnsafe(chunkSize);
  let start = 0;
  let end = 0;
  const pending = (): Buffer => storage.subarray(start, end);
  let eof = false;
  const fill = async (): Promise<void> => {
    if (end === storage.length || (start === end && storage.length > chunkSize)) {
      // A decoded event may still reference the old storage.
      const remaining = end - start;
      const capacity = Math.min(maximumRecordBytes + chunkSize, Math.max(chunkSize, remaining * 2));
      const next = Buffer.allocUnsafe(capacity);
      storage.copy(next, 0, start, end);
      storage = next;
      start = 0;
      end = remaining;
    }
    const count = await input.read(storage.subarray(end, end + chunkSize));
    if (count < 0) { eof = true; return; }
    if (count === 0) { throw new HadoopIOException('History stream made no progress'); }
    end += count;
  };
  const line = async (limit: number): Promise<Buffer | undefined> => {
    let scanned = 0;
    for (;;) {
      const newline = pending().indexOf(10, scanned);
      if (newline >= 0) {
        if (newline > limit) { throw new HadoopIOException('History line exceeds the size limit'); }
        const result = storage.subarray(start, start + newline);
        start += newline + 1;
        return result;
      }
      scanned = end - start;
      if (scanned > limit) { throw new HadoopIOException('History line exceeds the size limit'); }
      if (eof) {
        if (scanned === 0) { return undefined; }
        throw new HadoopIOException('Truncated history line');
      }
      await fill();
    }
  };
  try {
    const version = (await line(maximumHeaderBytes))?.toString('utf8');
    if (version !== 'Avro-Json' && version !== 'Avro-Binary') { throw new HadoopIOException('Unsupported history format'); }
    const header = await line(maximumHeaderBytes);
    if (header === undefined) { throw new HadoopIOException('Missing history schema'); }
    const type = compileSchema(JSON.parse(header.toString('utf8')));
    if (version === 'Avro-Json') {
      for (;;) {
        const bytes = await line(maximumRecordBytes);
        if (bytes === undefined) { break; }
        if (bytes.length === 0) { continue; }
        const value = type.clone(parseLossless(bytes.toString('utf8')), { qualifyNames: true });
        yield decodeEvent(value);
      }
    } else {
      for (;;) {
        if (start === end && !eof) { await fill(); }
        if (start === end && eof) { break; }
        const decoded = type.decode(pending(), 0);
        if (decoded.offset > maximumRecordBytes) {
          throw new HadoopIOException('History event exceeds the size limit');
        }
        if (decoded.offset > 0) {
          yield decodeEvent(decoded.value);
          start += decoded.offset;
          continue;
        }
        if (eof) { throw new HadoopIOException('Truncated binary history event'); }
        if (end - start > maximumRecordBytes) { throw new HadoopIOException('History event exceeds the size limit'); }
        await fill();
      }
    }
  } finally {
    await input.close();
  }
}
