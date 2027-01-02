# Hadoop TypeScript - Read HDFS files and run MapReduce jobs on YARN

List files and read byte ranges on disk or in HDFS with the same TypeScript API. From Node.js or the CLI, you can also submit MapReduce jobs to YARN and track their progress.

Node.js 22.15+ · [`hadoop-typescript` on npm](https://www.npmjs.com/package/hadoop-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

List the permissions, size and path of a local file with the Hadoop filesystem CLI. Start in an empty directory so `npm init` creates a new `package.json`.

```sh
npm init -y
npm install hadoop-typescript
npx hadoop-fs -ls package.json
```

The listing shows the permissions, size in bytes and path of `package.json`. [Read the size in TypeScript](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md#read-a-local-file-from-typescript) to check it against the CLI result.

## Command line

Run `npx hadoop-fs --help` to see available options. Run `npx hadoop-fs --version` to check the installed version.

Compare the listing with `npx hadoop-fs -cat package.json` to see the file contents. Use `npx hadoop-mapreduce --help` for job submission and status commands.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `hadoop-fs`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

Run `npm run` to list the other tools. For example, `npm run --silent cli:hadoop-ec -- --help` shows the options for `hadoop-ec`.

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `hadoop-fs` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/hadoop-fs" --version
```

## Guides

[Read byte ranges](docs/guide.md#read-selected-byte-ranges) · [Run MapReduce on YARN](docs/guide.md#run-mapreduce-on-yarn) · [HDFS and CLI guide](docs/guide.md) · [Development](https://github.com/Lakehouse-Typescript/hadoop-typescript/blob/main/GUIDE.md#development)
