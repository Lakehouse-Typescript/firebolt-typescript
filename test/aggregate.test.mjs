import assert from 'node:assert/strict';
import test from 'node:test';
import { Firebolt } from '../dist/index.js';

async function sales(t) {
  const db = await Firebolt.open();
  t.after(() => db.close());
  await db.exec(`
    CREATE TABLE sales (region TEXT, product TEXT, amount INT, buyer INT);
    INSERT INTO sales VALUES
      ('north', 'tea', 10, 1), ('north', 'tea', 20, 1),
      ('north', 'coffee', 90, 2), ('north', 'coffee', NULL, 3),
      ('south', 'tea', NULL, 1), (NULL, 'tea', 2, 4);
  `);
  return db;
}

const create = `CREATE AGGREGATING INDEX totals ON sales
  (region, product, SUM(amount), AVG(amount), MIN(amount), MAX(amount), COUNT(DISTINCT buyer))`;

test('a materialized index answers global, coarser and full groups including nulls and aliases', async (t) => {
  const db = await sales(t);
  const queries = [
    'SELECT COUNT(*) AS n, COUNT(amount) AS paid, SUM(amount) AS total, AVG(amount) AS mean FROM sales',
    'SELECT product, AVG(amount) AS mean, MIN(amount) AS lo, MAX(amount) AS hi FROM sales GROUP BY product ORDER BY product',
    `SELECT s.region AS market, SUM(s.amount) AS total, AVG(amount) AS mean, COUNT(*) AS n
     FROM sales AS s WHERE s.product IN ('tea', 'coffee') GROUP BY s.region ORDER BY market`,
    `SELECT region, product, COUNT(DISTINCT buyer) AS buyers, AVG(amount) AS mean FROM sales
     GROUP BY region, product HAVING COUNT(*) > 1 ORDER BY buyers DESC LIMIT 2`,
    "SELECT COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean FROM sales WHERE region = 'absent'",
    'SELECT region, sum(amount), count(*) FROM sales GROUP BY 1 ORDER BY 1',
  ];
  const baseline = [];
  for (const sql of queries) baseline.push((await db.query(sql)).rows);
  await db.exec(create);
  for (const [i, sql] of queries.entries()) {
    const result = await db.query(sql);
    assert.deepEqual(result.rows, baseline[i], sql);
    assert.deepEqual(result.statistics.indexes, ['totals'], sql);
  }
});

test('base scans handle missing inputs, overlapping distinct sets, joins and windows', async (t) => {
  const db = await sales(t);
  await db.exec(create);
  for (const sql of [
    'SELECT COUNT(*) AS n FROM sales WHERE buyer = 1',
    'SELECT SUM(buyer) AS n FROM sales',
    'SELECT COUNT(DISTINCT buyer) AS n FROM sales',
    'SELECT COUNT(*) AS n FROM sales a JOIN sales b ON a.buyer = b.buyer',
    'SELECT SUM(amount) OVER () AS n FROM sales',
    'SELECT region FROM sales',
  ]) {
    const result = await db.query(sql);
    assert.deepEqual(result.statistics.indexes, [], sql);
  }
});

test('weighted AVG handles large integers while empty groups and repeated function names stay distinct', async (t) => {
  const db = await Firebolt.open();
  t.after(() => db.close());
  await db.exec(`
    CREATE TABLE readings (sensor INT, reading BIGINT);
    CREATE AGGREGATING INDEX by_sensor ON readings (sensor, AVG(reading))
  `);
  const sql = 'SELECT COUNT(*), COUNT(reading), AVG(reading) FROM readings';
  assert.deepEqual((await db.query(sql)).rows, [{ count: 0, count_2: 0, avg: null }]);
  await db.exec(`
    INSERT INTO readings VALUES (1, 6000000000000000000), (1, 6000000000000000000), (2, NULL),
      (3, 6000000000000000000)
  `);
  const result = await db.query(sql);
  assert.deepEqual(result.statistics.indexes, ['by_sensor']);
  assert.deepEqual(result.rows, [{ count: 4, count_2: 3, avg: 6e18 }]);
  const empty = await db.query(sql + ' WHERE sensor > 3 GROUP BY sensor');
  assert.deepEqual(empty.rows, []);
  assert.deepEqual(empty.statistics.indexes, ['by_sensor']);
});

test('index changes follow inserts, updates, deletes, rollback, truncation and drop', async (t) => {
  const db = await sales(t);
  await db.exec(create);
  async function check(n, total, indexes = ['totals']) {
    const result = await db.query('SELECT COUNT(*) AS n, SUM(amount) AS total FROM sales');
    assert.deepEqual(result.rows, [{ n, total }]);
    assert.deepEqual(result.statistics.indexes, indexes);
  }
  await check(6, 122);
  await db.exec("INSERT INTO sales VALUES ('south', 'tea', 8, 4)");
  await check(7, 130);
  await db.exec('BEGIN; UPDATE sales SET amount = 5 WHERE buyer = 1; DELETE FROM sales WHERE buyer = 2');
  await check(6, 25);
  await db.exec('ROLLBACK');
  await check(7, 130);
  await db.exec('TRUNCATE TABLE sales');
  await check(0, null);
  await db.exec('DROP INDEX totals');
  await check(0, null, []);
});

test('index expressions are deterministic and implicit counts survive an empty initial table', async (t) => {
  const db = await Firebolt.open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t (city TEXT, amount INT)');
  for (const expr of ['city, sum(missing)', 'random(), sum(amount)', 'city, sum(amount) OVER ()']) {
    await assert.rejects(db.exec('CREATE AGGREGATING INDEX bad ON t (' + expr + ')'));
  }
  await db.exec(`
    CREATE AGGREGATING INDEX "By City" ON t (lower(city), sum(amount * 2));
    INSERT INTO t VALUES ('Paris', 1), ('PARIS', 2), ('Rome', NULL)
  `);
  const result = await db.query(`
    SELECT LOWER(city) AS city_name, SUM(amount * 2) AS doubled, COUNT(*) AS n
    FROM t GROUP BY LOWER(city) ORDER BY city_name
  `);
  assert.deepEqual(result.statistics.indexes, ['By City']);
  assert.deepEqual(result.rows, [
    { city_name: 'paris', doubled: 6, n: 2 },
    { city_name: 'rome', doubled: null, n: 1 },
  ]);
});

test('exact date groups read stored measures directly and filter whole groups', async (t) => {
  const db = await Firebolt.open();
  t.after(() => db.close());
  await db.exec(`
    CREATE TABLE due (ccy TEXT, day DATE, loan INT, amount BIGINT);
    INSERT INTO due VALUES
      ('USD', '2028-02-29', 1, 9007199254740993),
      ('USD', '2028-02-29', 1, 9223372036854775807),
      ('USD', '2028-03-31', 2, 20),
      ('JPY', '2028-02-29', 3, 0),
      (NULL, '2028-02-29', NULL, NULL)
  `);
  const queries = [
    `SELECT ccy, day, SUM(amount) AS total, COUNT(*) AS n, COUNT(DISTINCT loan) AS loans,
      COUNT(amount) AS billed, AVG(amount) AS mean, MIN(amount) AS lo, MAX(amount) AS hi
      FROM due GROUP BY day, ccy ORDER BY 1, 2`,
    `SELECT d.ccy, d.day, SUM(d.amount) AS total FROM due AS d
      WHERE d.ccy = 'USD' OR d.ccy = 'JPY'
      GROUP BY 1, 2 HAVING COUNT(*) > 1 OR SUM(d.amount) = 0
      ORDER BY total DESC LIMIT 1 OFFSET 1`,
    `SELECT COUNT(DISTINCT loan) AS loans FROM due GROUP BY ccy, day
      HAVING COUNT(amount) = 0 OR SUM(amount) = 20 ORDER BY day, ccy`,
    `SELECT SUM(amount) AS total FROM due WHERE ccy='XXX' GROUP BY day, ccy`,
  ];
  const reference = [];
  for (const sql of queries) reference.push(await db.query(sql));
  await db.exec(`CREATE AGGREGATING INDEX daily ON due
    (ccy, day, SUM(amount), COUNT(DISTINCT loan), AVG(amount), MIN(amount), MAX(amount))`);
  for (const [i, sql] of queries.entries()) {
    const actual = await db.query(sql);
    assert.deepEqual(actual.statistics.indexes, ['daily']);
    assert.deepEqual(actual.rows, reference[i].rows, sql);
    assert.deepEqual(actual.columns, reference[i].columns, sql);
    const plan = await db.query('EXPLAIN ' + sql);
    assert.doesNotMatch(plan.rows.find((r) => r.plan_type === 'physical_plan').plan, /AggregateExec/);
  }
  const coarser = await db.query('SELECT ccy, SUM(amount) AS total FROM due GROUP BY ccy');
  assert.equal(coarser.rows.find((r) => r.ccy === 'USD').total, 9232379236109516820n);
  assert.deepEqual(coarser.statistics.indexes, ['daily']);
});
