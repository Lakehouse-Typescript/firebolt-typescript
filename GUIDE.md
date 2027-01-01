# Firebolt SQL queries and client connections

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Stream a query](#stream-a-query) · [Load local files](#load-local-files) · [Server connections](#connect-over-http-or-postgresql) · [Development](#development)

## Use the library

This independent implementation targets [local Firebolt SQL](https://docs.firebolt.io/overview/quickstart). See [features and scope](FEATURES.md) for SQL support, index matching, data types and persistence.

Run the [sales example](examples/sales.ts) with `node examples/sales.ts` after building. Three sales produce totals of `20.25` for Oslo and `9.00` for Kyoto. The result reports the `revenue` index.

```ts
import { Firebolt } from 'firebolt-typescript';

const db = await Firebolt.open();
try {
  await db.exec(`
    CREATE TABLE sales (region TEXT, amount INT) PRIMARY INDEX region;
    CREATE AGGREGATING INDEX totals ON sales (region, SUM(amount));
  `);
  await db.transaction(async (tx) => {
    await tx.sql`INSERT INTO sales VALUES (${'west'}, ${12}), (${'west'}, ${8})`;
  });

  const result = await db.query<{ region: string; total: number }>(
    'SELECT region, SUM(amount) AS total FROM sales WHERE region = $1 GROUP BY region',
    ['west'],
  );
  console.log(result.rows);               // [{ region: 'west', total: 20 }]
  console.log(result.statistics.indexes); // ['totals']
} finally {
  await db.close();
}
```

Use `query` for one statement, `exec` for a script and `sql` for a tagged template. Parameters accept positional `$1` or `?` values and named `:region` or `$region` values. Each result contains rows, column metadata, the command, affected row count and statistics. Errors expose a stable `FireboltError.code`.

Open a directory with `Firebolt.open({ directory: './data' })` to keep committed changes. Use `db.connect()` for a separate session with its own database selection and transaction state. A callback passed to `db.transaction` commits on success and rolls back on failure.

### Stream a query

Use `stream` for rows and `batches` for groups of rows with metadata. Both read a consistent snapshot. Breaking the loop releases the query. Pass `signal` for cancellation and `maxRows` to cap results.

```js
for await (const row of db.stream(
  'SELECT n FROM generate_series(1, 1000000) AS n',
  undefined,
  { maxRows: 3 },
)) {
  console.log(row.n);
}
```

### Load local files

Embedded sessions read local files by default. Pass `allowFiles: false` to restrict a session to database objects. The server applies this setting to each client.

```sql
CREATE TABLE orders (id INT, region TEXT, total NUMERIC(12,2)) PRIMARY INDEX id;
COPY INTO orders FROM 'orders.csv' WITH (TYPE = CSV, HEADER = TRUE);

SELECT region, SUM(total) AS sales
FROM READ_PARQUET(URL => 'archive/*.parquet')
GROUP BY region;
```

## Connect over HTTP or PostgreSQL

Start the loopback server with a shared data directory.

```sh
node dist/cli.js --server --data-dir ./data --port 3473 --pg-port 5433
```

Run either command from another terminal.

```sh
curl -fsS 'http://127.0.0.1:3473/?output_format=JSON_Compact' \
  --data-binary 'SELECT 42 AS answer'
psql 'postgresql://local@127.0.0.1:5433/firebolt?sslmode=disable' -c 'SELECT 42 AS answer'
```

The [server example](examples/server.mjs) opens an HTTP listener on an available port, runs a parameterized request and closes the listener. Use `startPostgresServer(db)` to connect a PostgreSQL client to the same database.

The [Firebolt HTTP interface](https://docs.firebolt.io/self-managed/connecting-over-http) accepts a single SQL statement per POST. Choose `TabSeparatedWithNamesAndTypes`, `JSON`, `JSON_Compact`, `JSON_CompactLimited` or streaming `JSONLines_Compact`. The official Node SDK handles session headers automatically.

```js
import { Firebolt, FireboltCore } from 'firebolt-sdk';

const connection = await Firebolt().connect({
  auth: FireboltCore(),
  database: 'firebolt',
  engineEndpoint: 'http://127.0.0.1:3473',
});
try {
  const statement = await connection.execute('SELECT ? AS answer', { parameters: [42] });
  console.log((await statement.fetchResult()).data);
} finally {
  await connection.destroy();
}
```

## Development

| Command | Purpose |
| --- | --- |
| `npm run typecheck` | Check strict TypeScript types |
| `npm test` | Build and exercise SQL, files, transactions, the shell and real clients |
| `npm run test:package` | Install a tarball in a fresh project, compile a TypeScript consumer and run both CLI names |
| `npm run test:reference` | Compare local result names and values against an installed Firebolt executable in a temporary directory |
| `npm run format:check` | Check formatting |

For the optional comparison, put `firebolt` on the executable path or set `FIREBOLT_BIN` to its location. The comparison targets Firebolt 5.0 preview. Run `npm pack` to create a local tarball, then install it in another project with `npm install /path/to/firebolt-typescript-0.1.0.tgz`.
