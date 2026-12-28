# Hadoop TypeScript — HDFS, YARN and MapReduce for Node.js

List files, read byte ranges and submit MapReduce jobs from TypeScript. The Hadoop filesystem API works with local paths and HDFS, and the YARN client manages cluster jobs.

Node.js 22.15+ · [`hadoop-typescript` on npm](https://www.npmjs.com/package/hadoop-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

In a new directory, use the Hadoop filesystem CLI to inspect a local file.

```sh
npm init -y
npm install hadoop-typescript
npx hadoop-fs -ls package.json
```

The listing shows the permissions, byte size and path of `package.json`. [Read the size in TypeScript](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md#read-a-local-file-from-typescript) to compare the two results.

## Guides

[Read byte ranges](docs/guide.md#read-selected-byte-ranges) · [Run MapReduce on YARN](docs/guide.md#run-mapreduce-on-yarn) · [HDFS and CLI guide](docs/guide.md) · [Development](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md#development)
