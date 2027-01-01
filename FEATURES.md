# Firebolt TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[SQL and storage](#sql-and-storage) · [Choosing an index](#choosing-an-index) · [SQL values and functions](#sql-values-and-functions) · [Runtime scope](#runtime-scope)

This package implements a local subset of Firebolt SQL for development, analytics and integration tests. DataFusion TypeScript provides SQL planning, vector operations and file codecs. The Firebolt layer manages the dialect, tables, indexes, transactions, persistence and client connections.

## SQL and storage

| Area | Supported behavior |
| --- | --- |
| Databases | `CREATE DATABASE`, `USE [DATABASE]`, `DROP DATABASE`, the `public` schema and qualified names in the selected database |
| Tables | `CREATE TABLE`, column defaults, nullability, `IF NOT EXISTS`, CTAS, `ALTER TABLE` for adding, dropping and renaming columns or renaming the table, `TRUNCATE`, `DROP` |
| Views | `CREATE [OR REPLACE] VIEW`, dependent views, cycle checks and `DROP VIEW` |
| Data | `INSERT INTO … VALUES`, `DEFAULT`, `INSERT … SELECT`, `UPDATE`, `DELETE` and local `COPY INTO` |
| Queries | CTEs, joins, subqueries, set operations, aggregates, windows, `QUALIFY`, `ORDER BY`, `LIMIT`, `OFFSET`, `EXPLAIN`, `GENERATE_SERIES` and `UNNEST` |
| Discovery | `SHOW TABLES`, `SHOW COLUMNS`, `DESCRIBE`, `SHOW INDEXES`, `SHOW VIEWS`, `SHOW CATALOGS`, `SHOW SCHEMAS`, `SHOW CREATE TABLE` and queryable `information_schema` views |
| File readers | `READ_CSV`, `READ_TSV`, `READ_JSON` for JSON Lines, `READ_PARQUET` and `READ_AVRO`. Supply a local path or file URL through the embedded API |
| Clients | Embedded TypeScript and JavaScript, a SQL shell, a Firebolt Core HTTP interface and PostgreSQL text results |

Use `CREATE TABLE` for fact tables. Legacy `CREATE FACT TABLE` and `CREATE DIMENSION TABLE` are also accepted. Both use local columnar storage. Primary indexes control sort order and pruning. The engine accepts `UNIQUE` as a hint. Repeated primary index keys are valid.

## Choosing an index

| Query pattern | Definition | Execution |
| --- | --- | --- |
| Range on sorted keys | `PRIMARY INDEX customer_id, event_time` | Sort rows inside partitions, then use block bounds for eligible scalar predicates |
| Day or month scans | `PARTITION BY TO_YYYYMM(event_date)` | Store each date group separately and sort by the primary keys within it |
| Repeated grouped totals | `CREATE AGGREGATING INDEX totals ON events (region, SUM(price))` | Materialize groups, include an implicit count and roll up compatible queries |
| Selective equality or membership | `CREATE INDEX codes ON events USING INVERTED_INDEX(code)` | Look up row positions within each block for equality and IN filters |
| Ranges on a secondary column | `CREATE INDEX bounds ON events USING SKIP_INDEX(sequence_id)` | Compare block minima and maxima against the filter |

The default block size is 8,192 rows. Use powers of two from 128 through 8,192 in `WITH (index_granularity=128)`. Bounds cover integer, floating-point, text, boolean and date keys. The SQL engine rechecks each filter on candidate rows.

Aggregating indexes support grouping expressions and `SUM`, `COUNT`, `AVG`, `MIN`, `MAX` and exact-group `COUNT(DISTINCT …)`. The planner uses stored groups for compatible single-table queries. A report grouped by every index dimension reads each stored total directly and applies `HAVING` to whole groups. A coarser report combines the stored totals. Both paths preserve the query’s fractional literal types, including through PostgreSQL. Joins, windows, finer-grained filters and overlapping distinct counts use the base table. Writes rebuild the affected table’s indexes before the new snapshot becomes visible. Drop secondary and aggregating indexes before dropping the table.

Inspect `result.statistics.indexes` for the selected indexes, `rowsRead` for rows visited in the local store or materialized groups, and `elapsed` for seconds. A plan from `EXPLAIN` identifies an aggregating index by its name prefixed with `@`.

Run the [index example](examples/indexes.mjs) with `node examples/indexes.mjs` after building. It generates 100,000 sales and checks that both reporting queries return the same 100 store totals.

| Query | Rows read | Rows returned |
| --- | ---: | ---: |
| Look up one sale by primary index | 128 | 1 |
| Group all sales by store | 100,000 | 100 |
| Repeat the report with an aggregating index | 100 | 100 |

The local `information_schema.columns.is_in_partition_expr` field identifies source columns in partition expressions, including dates inside `DATE_TRUNC`. The Firebolt 5.0 preview used for comparison reported `NO` for those dates.

## SQL values and functions

| SQL | Embedded value |
| --- | --- |
| Integer and BIGINT | Safe integers as numbers, larger integers as bigint |
| NUMERIC | Exact strings with scale. NUMERIC(38,0) uses the integer representation for widened sums of BIGINT and unsigned 64-bit imports |
| REAL and DOUBLE PRECISION | Number |
| DATE, TIMESTAMP and TIMESTAMPTZ | ISO date text or timestamp text with a space separator. The session uses UTC |
| BOOLEAN, TEXT and BYTEA | Boolean, string and Uint8Array |
| ARRAY and NULL | Nested arrays and null |
| STRUCT | Objects with named fields, including nested structs and arrays |

Parquet imports keep nested fields queryable. For example, a receipt with an order ID and a decimal price can be grouped directly.

```sql
CREATE TABLE events AS SELECT * FROM READ_PARQUET('receipts.parquet');
SELECT receipt."order ID" AS id, SUM(receipt.price) AS total FROM events GROUP BY 1;
```

Use `STRUCT(id BIGINT, price NUMERIC(12,3))` to declare a column explicitly. PostgreSQL clients receive structs as JSONB and arrays of structs as JSONB[]. HTTP JSON responses carry the same objects. Both interfaces encode integers outside JavaScript’s safe range as strings inside objects.

Repeated result names receive suffixes such as `id_2` and `id_3`. Explicit aliases make stable object keys.

The dialect includes date boundary counting and calendar arithmetic, date truncation, common time formats, JSON Pointer extraction, array lambdas, aggregate filters, approximate counts and vector distances. `COUNT_IF` and timestamp series are convenience extensions. Approximate functions use the local engine’s algorithms.

## Runtime scope

The deployment unit is one Node.js process. Keep the working set in memory and use a local directory for durability. Each durable commit writes a checksummed snapshot with Arrow IPC table data, flushes the file and replaces the prior snapshot by rename. Reopening restores schemas and views and regenerates indexes. Batching changes in a transaction reduces snapshot writes.

A directory has one writer. Close the database with `await db.close()` or a TypeScript `await using` declaration. After an abrupt process termination, confirm the writer has stopped before removing a leftover `writer.lock` from that directory. The stored PID identifies the owner.

Queries in an explicit transaction see the starting snapshot plus their own changes. Writers check the catalog version at commit. Retry the whole transaction on a `CONFLICT` error. Use `ROLLBACK` after a statement error. Each SQL statement outside a transaction commits independently.

Use trusted local clients with the HTTP listener and the default PostgreSQL listener. The programmatic PostgreSQL server also accepts authentication and TLS options. Network sessions query database objects. File reads run in embedded sessions with `allowFiles` enabled. Cloud accounts, distributed engines, external object stores and managed service administration belong to a Firebolt deployment.
