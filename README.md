# hadoop-typescript

A TypeScript implementation of Hadoop Common, HDFS, YARN, and MapReduce
foundations. Apache Hadoop documentation and Java source guide behavior and
compatibility.

[Quick start](#quick-start) · [Guides](docs/index.md) · [Development](#development) · [License](LICENSE)

## Quick start

Use Node.js 22.15 or newer from a checkout:

```sh
npm install
npm run build
```

See the [command-line examples](docs/guide.md#submit-from-the-command-line) to
submit HDFS and YARN jobs.

## Guides

- [Current capabilities](docs/guide.md#current-capabilities)
- [Router mount administration](docs/guide.md#router-mount-administration)
- [HDFS centralized caching](docs/guide.md#hdfs-centralized-caching)
- [HDFS RPC retries](docs/guide.md#hdfs-rpc-retries)
- [Kerberos and delegation tokens](docs/guide.md#kerberos-and-delegation-tokens)
- [ResourceManager REST API](docs/guide.md#resourcemanager-rest-api)
- [Run MapReduce on YARN](docs/guide.md#run-mapreduce-on-yarn)
- [Compatibility reference](docs/guide.md#compatibility-reference)

The [full guide](docs/guide.md) includes command and API examples.

## Development

```sh
npm install
npm run build
npm test
```

HDFS interoperability checks are described in the [development guide](docs/guide.md#development).

## License

Apache-2.0. See [LICENSE](LICENSE), [NOTICE](NOTICE), and
[third-party notices](THIRD_PARTY_NOTICES.md).
