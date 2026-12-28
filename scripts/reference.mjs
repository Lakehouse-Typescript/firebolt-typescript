import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Firebolt } from '../dist/index.js';

const salesByRegion = `SELECT region, COUNT(*) AS orders, COUNT(amount) AS billed, SUM(amount) AS total,
  MIN(amount) AS low, MAX(amount) AS high, AVG(amount) AS mean FROM sales GROUP BY region ORDER BY region`;
const statements = [
  'SELECT current_database() AS database_name',
  'SELECT sum(x) AS total FROM (VALUES (6000000000000000000::bigint),(6000000000000000000::bigint)) t(x)',
  'SELECT v FROM generate_series(1,3) AS v',
  'SELECT generate_series(1,3)',
  'SELECT array_contains([1,2,3], 2) AS in_stock, array_slice([1,2,3,4], 2, 2) AS sliced',
  'SELECT 123456789012345678.1234567::numeric(30,7) AS exact_amount, 1.05::numeric(12,1) AS rounded',
  "CREATE TABLE readings (id INT, value BIGINT, note TEXT DEFAULT 'sample') PRIMARY INDEX id",
  'INSERT INTO readings VALUES (1, 6000000000000000000, DEFAULT), (2, 6000000000000000000, NULL)',
  'SELECT SUM(value) AS total, COUNT(note) AS known FROM readings',
  'CREATE AGGREGATING INDEX by_id ON readings (id, sum(value), count(note))',
  'SELECT SUM(value) AS total, COUNT(note) AS known FROM readings',
  'DROP INDEX by_id',
  'DROP TABLE readings',
  "CREATE TABLE daily (d DATE, region TEXT, n INT) PRIMARY INDEX region PARTITION BY date_trunc('month', d)",
  "INSERT INTO daily VALUES ('2024-01-31','east',1),('2024-02-01','west',2),('2024-02-29','west',3),(NULL,'south',4)",
  "SELECT region,n FROM daily WHERE d IN (DATE '2024-01-31',DATE '2023-12-31') ORDER BY n",
  "SELECT region,n FROM daily WHERE d >= DATE '2024-02-01' ORDER BY n",
  "SELECT region,n FROM daily WHERE region IN ('east','west') OR d IS NULL ORDER BY n",
  'DROP TABLE daily',
  "SELECT 'L''été' AS label, 9007199254740993::bigint AS id, 123.45::numeric(12,2) AS price",
  `SELECT DATE_DIFF('day', DATE '2024-02-28', DATE '2024-03-01') AS days,
    DATE_ADD('month', 1, DATE '2024-01-31') AS shifted,
    DATE_TRUNC('month', DATE '2024-02-29') AS month_start`,
  `SELECT ARRAY_COUNT_DISTINCT([1,1,2,NULL]) AS distinct_items, ARRAY_SORT([3,1,2]) AS sorted,
    ARRAY_TRANSFORM(x -> x*2, [1,2,3]) AS doubled`,
  `SELECT JSON_EXTRACT('{"items":[1,2]}', '/items/1', 'JSONPointer') AS item,
    JSON_POINTER_EXTRACT_TEXT('{"name":"tea"}', '/name') AS name`,
  'CREATE TABLE sales (id INT NOT NULL, region TEXT NOT NULL, amount INT, sold_on DATE) PRIMARY INDEX id',
  "INSERT INTO sales VALUES (1,'east',10,'2024-01-30'), (2,'east',20,'2024-02-29'), (2,'west',40,'2024-01-31'), (3,'west',NULL,'2024-03-02')",
  'SELECT id, region, amount FROM sales WHERE id = 2 ORDER BY region',
  `SELECT region, sold_on FROM sales WHERE sold_on >= DATE '2024-02-01' ORDER BY sold_on`,
  `SELECT column_name, is_nullable FROM information_schema.columns WHERE table_name='sales' ORDER BY ordinal_position`,
  salesByRegion,
  'CREATE AGGREGATING INDEX by_region ON sales (region, SUM(amount), COUNT(*), MIN(amount), MAX(amount))',
  "SELECT index_name, index_type FROM information_schema.indexes WHERE table_name='sales' ORDER BY index_name",
  salesByRegion,
  'SELECT SUM(amount) AS total, COUNT(*) AS orders FROM sales',
  "SELECT SUM(amount) AS total, COUNT(*) AS orders FROM sales WHERE region = 'missing'",
  "INSERT INTO sales VALUES (4, 'east', 30, '2024-04-01'), (5, 'south', NULL, '2024-05-01')",
  salesByRegion,
  'SELECT region, COUNT(DISTINCT id) AS buyers FROM sales GROUP BY region HAVING COUNT(*) > 1 ORDER BY region',
  'CREATE TABLE regions (region TEXT, label TEXT)',
  "INSERT INTO regions VALUES ('east', 'Boston'), ('west', 'Seattle')",
  `SELECT s.id, s.region, COALESCE(r.label, 'other') AS label
    FROM sales s LEFT JOIN regions r ON s.region = r.region ORDER BY s.id, s.region`,
  `WITH ranked AS (
    SELECT region, id, ROW_NUMBER() OVER (PARTITION BY region ORDER BY id DESC) AS position_in_group FROM sales
  ) SELECT region, id FROM ranked WHERE position_in_group=1 ORDER BY region`,
  `SELECT id, region, SUM(amount) OVER (ORDER BY id, region ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    AS running FROM sales ORDER BY id, region`,
  'BEGIN',
  "UPDATE sales SET amount=amount+1 WHERE region='east'",
  "DELETE FROM sales WHERE region='west'",
  salesByRegion,
  'ROLLBACK',
  salesByRegion,
  'BEGIN',
  'DELETE FROM sales WHERE id=5',
  'COMMIT',
  salesByRegion,
  'DROP INDEX by_region',
  salesByRegion,
  'CREATE VIEW paid AS SELECT id, region, amount FROM sales WHERE amount IS NOT NULL',
  'SELECT region, SUM(amount) AS total FROM paid GROUP BY region ORDER BY region',
  'DROP VIEW paid',
  'TRUNCATE TABLE sales',
  'SELECT COUNT(*) AS remaining FROM sales',
  'DROP TABLE sales',
  'DROP TABLE regions',
  'CREATE TABLE samples (id INT NOT NULL, bucket INT, reading INT) PRIMARY INDEX id WITH (index_granularity = 128)',
  `INSERT INTO samples SELECT x, x % 7, CASE WHEN x % 5 = 0 THEN NULL ELSE x END
   FROM generate_series(1, 1025) AS s(x)`,
  'SELECT id, reading FROM samples WHERE id BETWEEN 125 AND 132 ORDER BY id',
  'SELECT COUNT(*) AS n, SUM(reading) AS total FROM samples WHERE id > 1024',
  'CREATE AGGREGATING INDEX by_bucket ON samples (bucket, SUM(reading), COUNT(*), COUNT(reading))',
  `SELECT bucket, COUNT(*) AS n, COUNT(reading) AS collected, SUM(reading) AS total
   FROM samples GROUP BY bucket ORDER BY bucket`,
  'DELETE FROM samples WHERE id BETWEEN 129 AND 384',
  'SELECT bucket, COUNT(*) AS n, SUM(reading) AS total FROM samples GROUP BY bucket ORDER BY bucket',
  'DROP INDEX by_bucket',
  'DROP TABLE samples',
];

// Firebolt encodes BIGINT as a JSON string. Preserve every digit beyond the safe integer range.
function decode(value, type) {
  if (value === null || !/^(bigint|numeric\(38,\s*0\))( null)?$/i.test(type)) return value;
  const n = BigInt(value);
  return Number.isSafeInteger(Number(n)) ? Number(n) : n;
}

function reference(directory) {
  const executable = process.env.FIREBOLT_BIN || 'firebolt';
  const env = Object.fromEntries(
    Object.entries(process.env).filter(([name]) => !name.startsWith('FIREBOLT_')),
  );
  const run = spawnSync(
    executable,
    [
      '--quiet',
      '--profile',
      'embedded',
      '--data-dir',
      directory,
      '--fail-fast',
      '--output',
      'JSONLines_Compact',
      '--command',
      statements.join(';\n'),
    ],
    {
      encoding: 'utf8',
      timeout: 120_000,
      env: { ...env, HOME: directory, XDG_CONFIG_HOME: directory },
    },
  );
  if (run.error?.code === 'ENOENT') throw new Error('Set FIREBOLT_BIN to the local Firebolt executable.');
  if (run.error) throw run.error;
  const results = [];
  let current;
  for (const line of run.stdout.split('\n')) {
    if (!line.trim()) continue;
    const message = JSON.parse(line);
    switch (message.message_type) {
      case 'START':
        current = { columns: message.result_columns, rows: [] };
        break;
      case 'DATA':
        for (const row of message.data)
          current.rows.push(row.map((v, i) => decode(v, current.columns[i].type)));
        break;
      case 'FINISH_SUCCESSFULLY':
        assert.equal(current.rows.length, message.statistics.result_rows);
        results.push(current);
        current = undefined;
        break;
      case 'FINISH_WITH_ERRORS':
        throw new Error(
          statements[results.length] + '\n' + message.errors.map((e) => e.description).join('\n'),
        );
    }
  }
  assert.equal(run.status, 0, run.stderr);
  assert.equal(results.length, statements.length, 'Expected one complete reference response per statement');
  return results;
}

const directory = await mkdtemp(join(tmpdir(), 'firebolt-reference-'));
try {
  const expected = reference(directory);
  const db = await Firebolt.open();
  try {
    for (const [i, sql] of statements.entries()) {
      try {
        const actual = await db.query(sql);
        const names = expected[i].columns.map((c) => c.name);
        assert.deepEqual(
          actual.columns.map((c) => c.name),
          names,
        );
        assert.deepEqual(
          actual.rows.map((row) => names.map((name) => row[name])),
          expected[i].rows,
        );
      } catch (error) {
        console.error('Statement', i + 1, sql);
        throw error;
      }
    }
    console.log(
      `Matched all ${statements.length} statements against Firebolt, including ${expected.filter((r) => r.columns.length).length} result sets.`,
    );
  } finally {
    await db.close();
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
