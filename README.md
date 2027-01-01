# Hadoop TypeScript

List files and read byte ranges on disk or in HDFS with the same TypeScript API. From Node.js or the CLI, you can also submit MapReduce jobs to YARN and track their progress.

Node.js 22.15+ · [`hadoop-typescript` on npm](https://www.npmjs.com/package/hadoop-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Try the Hadoop filesystem CLI on a local file. Start in an empty directory so `npm init` creates a new `package.json`.

```sh
npm init -y
npm install hadoop-typescript
npx hadoop-fs -ls package.json
```

The listing shows the permissions, size in bytes and path of `package.json`. [Read the size in TypeScript](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md#read-a-local-file-from-typescript) to check it against the CLI result.

## Command line

Use `npx hadoop-fs --help` for options and `npx hadoop-fs --version` to check the installed version.

Compare the listing with `npx hadoop-fs -cat package.json` to see the file contents. Use `npx hadoop-mapreduce --help` for job submission and status commands.

## Install from source

From the repository root, install this checkout in a temporary project. The last command prints the version of the installed `hadoop-fs` CLI.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/hadoop-fs" --version
```

## Guides

[Read byte ranges](docs/guide.md#read-selected-byte-ranges) · [Run MapReduce on YARN](docs/guide.md#run-mapreduce-on-yarn) · [HDFS and CLI guide](docs/guide.md) · [Development](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md#development)
