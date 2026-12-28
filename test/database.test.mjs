import assert from 'node:assert/strict';
import test from 'node:test';
import { Firebolt, FireboltError, open } from '../dist/index.js';

async function fixture(t) {
  const db = await open();
  t.after(() => db.close());
  return db;
}

test('scripts, tagged templates and parameters preserve values, delimiters and comments', async (t) => {
  const db = await fixture(t);
  const text = "L'été; 🌍 /* demo */ \\ ? $1 :city";
  const results = await db.exec(
    `/* outer /* inner ; */ end */
    CREATE TABLE "Order" (id BIGINT, "Label" TEXT, tags ARRAY(TEXT), bytes BYTEA);
    -- Insert ; 
    INSERT INTO "Order" VALUES ($1, $2, $3, $4);;
    SELECT * FROM "Order" WHERE id=$1;`,
    [9007199254740993n, text, ['a', 'b', null], Uint8Array.of(0, 255)],
  );
  assert.equal(results[1].affectedRows, 1);
  assert.deepEqual(results[2].rows, [
    { id: 9007199254740993n, Label: text, tags: ['a', 'b', null], bytes: Uint8Array.of(0, 255) },
  ]);
  assert.deepEqual((await db.sql`SELECT "Label" AS x FROM "Order" WHERE "Label"=${text}`).rows, [
    { x: text },
  ]);
  assert.deepEqual((await db.query("SELECT ? + ? AS n, '?' AS symbol", [2, 5])).rows, [
    { n: 7, symbol: '?' },
  ]);
  assert.deepEqual((await db.query('select :x as a,$x as b', { x: 17 })).rows, [{ a: 17, b: 17 }]);
  await assert.rejects(db.query('SELECT 1; DROP TABLE "Order"'), { code: 'SYNTAX' });
  await assert.rejects(db.query('SELECT $1'), { code: 'PARAMETER' });
  await assert.rejects(db.query('SELECT 1', [42]), { code: 'PARAMETER' });
  for (const v of [NaN, Number.MAX_SAFE_INTEGER + 1, undefined, {}, new Date(NaN)])
    await assert.rejects(db.query('SELECT ?', [v]), FireboltError);
  for (const q of ["select 'unfinished", 'select /* open', 'select (1]', 'select [1,2'])
    await assert.rejects(db.query(q), { code: 'SYNTAX' });
  assert.deepEqual((await db.query('select count(*) from "Order"')).rows, [{ count: 1 }]);
});

test('integer sums keep their width in comparisons, grouped filters and index rollups', async (t) => {
  const db = await fixture(t);
  await db.exec(`
    CREATE TABLE incidents (device INT, cost INT, units SMALLINT);
    INSERT INTO incidents VALUES (1,3,1),(1,4,1),(2,NULL,NULL),(3,6,2)`);
  const sql = `SELECT device, sum(cost) AS amount, sum(units) AS total
    FROM incidents GROUP BY device HAVING sum(cost) > 6 ORDER BY device`;
  for (const indexed of [false, true]) {
    if (indexed) await db.query('CREATE AGGREGATING INDEX totals ON incidents(device,sum(cost),sum(units))');
    const result = await db.query(sql);
    assert.deepEqual(result.rows, [{ device: 1, amount: 7, total: 2 }]);
    assert.deepEqual(
      result.columns.map((c) => c.type),
      ['int', 'bigint', 'bigint'],
    );
    assert.deepEqual(result.statistics.indexes, indexed ? ['totals'] : []);
    assert.deepEqual((await db.query('SELECT sum(cost) > 6 AS ok FROM incidents')).rows, [{ ok: true }]);
  }
});

test('integer sums widen before addition and preserve nulls as the window moves', async (t) => {
  const db = await fixture(t);
  await db.exec(`
    CREATE TABLE readings (id INT, n INT);
    INSERT INTO readings VALUES (1,2147483647),(2,2147483647),(3,NULL),(4,NULL),(5,-2)`);
  const result = await db.query(`SELECT sum(n) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
    AS amount FROM readings ORDER BY id`);
  assert.deepEqual(
    result.rows.map((row) => row.amount),
    [2147483647, 4294967294, 2147483647, null, -2],
  );
  assert.deepEqual((await db.query('SELECT sum(DISTINCT n) > 0 AS ok FROM readings')).rows, [{ ok: true }]);
});

test('wide integer sums and decimal casts stay exact before and after materialization', async (t) => {
  const db = await fixture(t);
  await db.exec(`
    CREATE TABLE readings (k INT, a BIGINT, p NUMERIC(30,7), note TEXT DEFAULT 'source');
    INSERT INTO readings VALUES (1, 6000000000000000000, 123456789012345678.1234567, DEFAULT),
      (2, 6000000000000000000, 1.0000001, NULL)`);
  const sql = 'select sum(a) as total, sum(p) as price, count(note) as notes from readings';
  const expected = [{ total: 12000000000000000000n, price: '123456789012345679.1234568', notes: 1 }];
  assert.deepEqual((await db.query(sql)).rows, expected);
  await db.query('CREATE AGGREGATING INDEX agg ON readings(k,sum(a),sum(p),count(note))');
  const after = await db.query(sql);
  assert.deepEqual(after.rows, expected);
  assert.deepEqual(after.statistics.indexes, ['agg']);
  assert.deepEqual((await db.query('select 123456789012345678.1234567::numeric(30,7) as n')).rows, [
    { n: '123456789012345678.1234567' },
  ]);
});

test('repeated labels retain each value including two sides of a join', async (t) => {
  const db = await fixture(t);
  const result = await db.query('select a.id,b.id from (values(1)) a(id) cross join (values(2)) b(id)');
  assert.deepEqual(result.rows, [{ id: 1, id_2: 2 }]);
  assert.deepEqual((await db.query('select 1,1,1 as v,2 as v')).rows, [
    { '?column?': 1, '?column?_2': 1, v: 1, v_2: 2 },
  ]);
  assert.deepEqual((await db.query('select 1 as a, 2 as "0", 3 as "0"')).rows, [{ a: 1, 0: 2, '0_2': 3 }]);
  assert.deepEqual((await db.query('select generate_series(2,3)')).rows, [
    { '?column?': 2 },
    { '?column?': 3 },
  ]);
});

test('column defaults, schema evolution and dependent views change atomically', async (t) => {
  const db = await fixture(t);
  await db.exec(`
    CREATE DATABASE shop;
    USE DATABASE shop;
    CREATE DIMENSION TABLE dept (id INTEGER NOT NULL DEFAULT 7, city TEXT DEFAULT 'Paris') PRIMARY INDEX id;
    INSERT INTO dept DEFAULT VALUES;
    INSERT INTO dept(city) VALUES (DEFAULT), ('Kyoto');
    ALTER TABLE dept ADD COLUMN visits INT NOT NULL DEFAULT 42;
    ALTER TABLE dept RENAME COLUMN visits TO orders;
    ALTER TABLE dept RENAME TO stores;
    CREATE VIEW stats AS SELECT city, sum(orders) AS total FROM stores GROUP BY city;
    CREATE VIEW report AS SELECT * FROM stats;`);
  await assert.rejects(db.query('insert into stores(city extra) values(default)'), { code: 'SYNTAX' });
  await assert.rejects(db.query('insert into stores(city, city) values(default, default)'), {
    code: 'SYNTAX',
  });
  assert.equal(db.database, 'shop');
  assert.equal(db.connect({ database: undefined }).database, 'shop');
  const expected = [
    { city: 'Kyoto', total: 42 },
    { city: 'Paris', total: 84 },
  ];
  assert.deepEqual((await db.query('SELECT * FROM report ORDER BY city')).rows, expected);
  await assert.rejects(db.query('ALTER TABLE stores DROP COLUMN orders'));
  await assert.rejects(db.query('DROP VIEW stats'));
  assert.deepEqual((await db.query('SELECT * FROM report ORDER BY city')).rows, expected);
  assert.deepEqual(
    (
      await db.query(
        "select column_name, is_nullable, is_in_primary_index, column_default from information_schema.columns where table_name='stores' order by ordinal_position limit 1",
      )
    ).rows,
    [{ column_name: 'id', is_nullable: 'NO', is_in_primary_index: 'YES', column_default: '7' }],
  );
  assert.equal((await db.query("SHOW TABLES LIKE 'sto%'")).rows[0].number_of_rows, 3);
  assert.equal((await db.query('SHOW COLUMNS stores')).rows.length, 3);
  await db.exec(
    'DROP VIEW report; DROP VIEW stats; ALTER TABLE stores DROP COLUMN orders; CREATE TABLE archived AS SELECT * FROM shop.public.stores',
  );
  assert.equal((await db.query('SELECT * FROM archived')).columns.length, 2);
  await db.exec('USE firebolt; DROP DATABASE shop');
  await assert.rejects(db.query('USE shop'), { code: 'CATALOG' });
});

test('views can be reordered on replacement and reject dependency cycles', async (t) => {
  const db = await fixture(t);
  await db.exec(
    'create view a as select 1 as x; create view b as select 2 as x; create or replace view a as select * from b',
  );
  await assert.rejects(db.query('create or replace view b as select * from a'));
  assert.deepEqual((await db.query('select * from a')).rows, [{ x: 2 }]);
});

test('transactions hold a stable snapshot and reject a stale writer', async (t) => {
  const db = await fixture(t);
  await db.exec('create table counter (id int not null); insert into counter values (1)');
  const a = db.connect(),
    b = db.connect();
  await a.query('BEGIN TRANSACTION');
  await b.query('UPDATE counter SET id=id+1');
  assert.deepEqual((await a.query('SELECT * FROM counter')).rows, [{ id: 1 }]);
  await a.query('INSERT INTO counter VALUES (3)');
  await assert.rejects(a.query('COMMIT TRANSACTION'), { code: 'CONFLICT' });
  assert.equal(a.inTransaction, false);
  assert.deepEqual((await a.query('select * from counter')).rows, [{ id: 2 }]);
  await b.exec('BEGIN; CREATE TABLE pending (id INT)');
  await assert.rejects(b.query('insert into counter values(4),(NULL)'));
  await assert.rejects(b.query('select 1'), { code: 'TRANSACTION' });
  await b.query('ROLLBACK TRANSACTION');
  await assert.rejects(b.query('select * from pending'));
  await Promise.all([a, b].map((c) => c.close()));
  await assert.rejects(a.query('select 1'), { code: 'CLOSED' });
});

test('transaction callbacks commit once, roll back faults and own their transaction boundaries', async (t) => {
  const db = await fixture(t);
  await db.query('create table t (v int not null)');
  assert.equal(
    await db.transaction(async (c) => {
      await c.query('insert into t values(4)');
      return 42;
    }),
    42,
  );
  await assert.rejects(
    db.transaction(async (c) => {
      await c.query('insert into t values(5)');
      throw Error('stop');
    }),
    /stop/,
  );
  await assert.rejects(
    db.transaction((c) => c.exec('insert into t values(6); COMMIT')),
    { code: 'TRANSACTION' },
  );
  await assert.rejects(
    db.transaction(async (c) => {
      await c.query('delete from t');
      await c.query('insert into t values(null)').catch(() => {});
    }),
    { code: 'TRANSACTION' },
  );
  assert.deepEqual((await db.query('select * from t')).rows, [{ v: 4 }]);
});

test('queued writes preserve ordering, canceled work leaves the database usable and close drains writes', async () => {
  const db = await Firebolt.open();
  await db.query('create table t (i integer)');
  await assert.rejects(db.query('insert into t values(9)', undefined, { signal: AbortSignal.abort() }), {
    code: 'CANCELLED',
  });
  await Promise.all(Array.from({ length: 12 }, (_, i) => db.query('insert into t values(?)', [i])));
  const query = db.query('select sum(i) as n from t');
  await Promise.all([db.close(), db.close()]);
  assert.deepEqual((await query).rows, [{ n: 66 }]);
  await assert.rejects(db.query('select 42'), { code: 'CLOSED' });
});

test('batch scans hold their starting snapshot and release early on stop or cancellation', async (t) => {
  const db = await fixture(t);
  await db.exec(
    'CREATE TABLE readings (v INT) PRIMARY INDEX v WITH (index_granularity=128); INSERT INTO readings SELECT i FROM generate_series(1,20000) i',
  );
  const it = db.batches('SELECT * FROM readings');
  let count = (await it.next()).value.rows.length;
  assert.ok(count > 0 && count < 20000);
  await db.query('TRUNCATE TABLE readings');
  for await (const b of it) count += b.rows.length;
  assert.equal(count, 20000);
  const empty = await Array.fromAsync(db.batches('SELECT v FROM readings'));
  assert.equal(empty.length, 1);
  assert.deepEqual(empty[0].rows, []);
  assert.equal(empty[0].columns[0].name, 'v');
  const range = 'SELECT n FROM generate_series(1,100000000) AS n';
  assert.deepEqual(await Array.fromAsync(db.stream(range, undefined, { maxRows: 2 })), [{ n: 1 }, { n: 2 }]);
  assert.deepEqual((await db.query(range, undefined, { maxRows: 0 })).rows, []);
  const explain = 'EXPLAIN SELECT v FROM readings';
  assert.equal((await db.query(explain, undefined, { maxRows: 1 })).rows.length, 1);
  const zero = await db.query(explain, undefined, { maxRows: 0 });
  assert.deepEqual(zero.rows, []);
  assert.deepEqual(
    zero.columns.map((c) => c.name),
    ['plan_type', 'plan'],
  );
  for await (const row of db.stream(range)) {
    assert.equal(row.n, 1);
    break;
  }
  const abort = new AbortController();
  const stream = db.stream(range, undefined, { signal: abort.signal });
  await stream.next();
  abort.abort();
  await assert.rejects(stream.next(), { code: 'CANCELLED' });
  await assert.rejects(db.batches('DELETE FROM readings').next(), { code: 'SYNTAX' });
  await assert.rejects(db.query(range, undefined, { maxRows: -1 }), { code: 'PARAMETER' });
  assert.deepEqual((await db.query('SELECT COUNT(*) FROM readings')).rows, [{ count: 0 }]);
});
