# Firebolt TypeScript - SQL analytics with primary and aggregating indexes

Run Firebolt-style SQL in Node.js from TypeScript, the CLI, HTTP or a PostgreSQL client. Primary indexes narrow the scan. Aggregating indexes let the engine reuse totals it has already calculated.

Node.js 22.18+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/firebolt-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/firebolt-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

From the repository root, build the CLI and add two sales to the `west` region. The aggregating index stores the sum for each region.

```sh
npm ci
npm run build
node dist/cli.js --json -c "
  CREATE TABLE sales (region TEXT, amount INT);
  INSERT INTO sales VALUES ('west', 12), ('west', 8);
  CREATE AGGREGATING INDEX by_region ON sales (region, SUM(amount));
  SELECT region, SUM(amount) AS total FROM sales GROUP BY region;"
```

The CLI prints `[{"region":"west","total":20}]` for sales of 12 and 8. Add `--data-dir ./data` to keep the table between runs.

## Explore the engine

- [Run the sales example](examples/sales.ts) or [embed the library](GUIDE.md#use-the-library).
- [Choose an index](FEATURES.md#choosing-an-index) and check which one ran with `result.statistics.indexes`.
- [Connect over HTTP or PostgreSQL](GUIDE.md#connect-over-http-or-postgresql) to query a shared database.
- Run `npm test` for the local suite or `node dist/cli.js --help` for CLI options.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `firebolt-ts`.

Run `node dist/cli.js -c "SELECT 12 + 8 AS west" --json` to check the expected total of `20` independently of the index. Use the same output format to compare results in a script.

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/indexes.mjs). Compare the rows read before and after the index. Both reports total 49,950,000.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `firebolt-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `firebolt-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/firebolt-ts" --version
```
