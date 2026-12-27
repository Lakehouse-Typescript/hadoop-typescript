# Hadoop TypeScript — HDFS, YARN, and MapReduce

Access Hadoop filesystems and build MapReduce jobs in TypeScript with HDFS and YARN APIs. The implementation follows Apache Hadoop Common, the project documentation, and the Java reference code.

Node.js 22.15+ · [`npm install hadoop-typescript`][lh-pkg] ·
[Ecosystem][lh-hub]

[Quick start](#quick-start) · [Read a file](#read-a-local-file-from-typescript) · [Features](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/FEATURES.md) · [Guides](docs/index.md) · [Development](#development) · [License](LICENSE)

## Read a local file from TypeScript

After the [quick start](#quick-start), save this as `size.mjs` beside
`package.json` and run `node size.mjs`. The byte count matches the length
column in `hadoop-fs -ls`. Both commands read file metadata.

The length is a `bigint`. Keep it in that form for byte arithmetic and use
`.toString()` when sending the exact count to a log or JSON response.

Start with `hadoop-typescript/common/fs` for paths and filesystems. Use
`hadoop-typescript/hdfs` for `HdfsNameNodeClient` and its injectable
`HdfsNameNodeTransport`. A custom filesystem can implement `FileSystem` and
register its `FileSystemFactory` using `FileSystem.register(scheme, factory)`.

```ts
import { Path, RawLocalFileSystem } from 'hadoop-typescript/common/fs';

const fs = new RawLocalFileSystem();
try {
  const status = await fs.getFileStatus(new Path('package.json'));
  console.log(status.getLen().toString());
} finally {
  await fs.close();
}
```

### Use a file with a range reader

An open `FSDataInputStream` exposes `input.asRangeSource()` for readers that
use `size` and `readRange(offset, length, signal?)`. Each read fills its own
buffer and preserves the sequential cursor. Keep the stream open while the
reader runs and close it afterwards. Use `readFullyAt` with bigint offsets
for files larger than `Number.MAX_SAFE_INTEGER` bytes.

For a local example, replace the two lines inside `try` above with this
snippet. It reads the first byte of `package.json` and prints `0` for the
unchanged cursor position.

```js
const input = await fs.open(new Path('package.json'));
try {
  const source = input.asRangeSource();
  const first = await source.readRange(0, 1);
  console.log(String.fromCharCode(first[0]), input.getPos());
} finally {
  await input.close();
}
```

Pass this source to Arrow IPC, Avro or Parquet readers. For several known
ranges, use [`readVectored`](docs/guide.md#read-selected-byte-ranges) with an
optional `signal` to cancel the batch.

Use `isIOException(error)` from `hadoop-typescript` or
`hadoop-typescript/errors` to catch file and stream exceptions together.

## Quick start

Use Node.js 22.15 or newer in a new project directory. List a local file
with the Hadoop filesystem CLI.

```sh
npm init -y
npm install hadoop-typescript
npx hadoop-fs -ls package.json
```

The output shows the permissions, size, and path of `package.json`.
This example runs entirely on your local filesystem.

See the [command-line examples](docs/guide.md#submit-from-the-command-line) to
submit HDFS and YARN jobs.

## Guides

- [Read indexed rows from a Java MapFile](docs/guide.md#read-indexed-rows-from-a-java-mapfile)
- [Read selected byte ranges](docs/guide.md#read-selected-byte-ranges)
- [Current capabilities](docs/guide.md#current-capabilities)
- [Router mount administration](docs/guide.md#router-mount-administration)
- [HDFS centralized caching](docs/guide.md#hdfs-centralized-caching)
- [HDFS RPC retries](docs/guide.md#hdfs-rpc-retries)
- [Kerberos and delegation tokens](docs/guide.md#kerberos-and-delegation-tokens)
- [ResourceManager REST API](docs/guide.md#resourcemanager-rest-api)
- [Run MapReduce on YARN](docs/guide.md#run-mapreduce-on-yarn)
- [Compatibility reference](docs/guide.md#compatibility-reference)

The [full guide](docs/guide.md) includes command and API examples.

## Resource cleanup

Use `await using` with `FSDataInputStream`, `FSDataOutputStream` and `HadoopRpcServer`
to call `close()` on scope exit. Use `using` with `HadoopRpcClient` to call `close()` on
scope exit.

Declare an RPC server before its client. The client closes first, then the server drains
its connections.

## Development

```sh
npm install
npm run build
npm test
```

HDFS interoperability checks are described in the [development guide](docs/guide.md#development).

### Follow a cache directive

The HDFS tests trace block replicas through DataNode heartbeats, including
placement under a capacity limit and retries for pending cache commands.

```sh
npm run build
npx --no-install vitest run test/hdfs-cache.test.mjs
```

## License

Apache-2.0. See [LICENSE](LICENSE), [NOTICE](NOTICE), and
[third-party notices](THIRD_PARTY_NOTICES.md).

[lh-pkg]: https://www.npmjs.com/package/hadoop-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
