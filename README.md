# Firebolt TypeScript — Embedded SQL analytics for Node.js

Run Firebolt-style analytical queries in TypeScript. Use primary indexes to narrow scans and aggregating indexes to reuse grouped results. Query the same engine through the library, CLI, HTTP or PostgreSQL wire protocol.

Node.js 22.18+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/firebolt-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/firebolt-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Build from this checkout and total two sales by region.

```sh
npm ci
npm run build
node dist/cli.js --json -c "
  CREATE TABLE sales (region TEXT, amount INT);
  INSERT INTO sales VALUES ('west', 12), ('west', 8);
  CREATE AGGREGATING INDEX by_region ON sales (region, SUM(amount));
  SELECT region, SUM(amount) AS total FROM sales GROUP BY region;"
```

The query returns `[{"region":"west","total":20}]`. Pass `--data-dir ./data` to keep tables between runs.

## Explore the engine

- [Run the sales example](examples/sales.ts) or [embed the library](GUIDE.md#use-the-library).
- [Choose an index](FEATURES.md#choosing-an-index) and check which one ran with `result.statistics.indexes`.
- [Connect over HTTP or PostgreSQL](GUIDE.md#connect-over-http-or-postgresql) to query a shared database.
- Run `npm test` for the local suite or `node dist/cli.js --help` for CLI options.
