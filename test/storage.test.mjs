import assert from 'node:assert/strict';
import { mkdtemp, readFile, writeFile, rm, readdir, mkdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { SessionContext } from 'datafusion-typescript';
import { Firebolt } from '../dist/index.js';

async function directory(t) {
  const dir = await mkdtemp(join(tmpdir(), 'firebolt-store-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  return dir;
}

test('primary granules skip disjoint blocks and preserve duplicate keys, NULLs and edge values', async (t) => {
  const db = await Firebolt.open();
  t.after(() => db.close());
  await db.exec(`
    CREATE TABLE events (id INT, seq INT, label TEXT) PRIMARY INDEX id WITH (index_granularity=128);
    INSERT INTO events SELECT CASE WHEN i%17=0 THEN NULL ELSE (i*67)%513 END,i,
      CASE WHEN i%11=0 THEN NULL ELSE 'item_' || (i%9) END FROM generate_series(1,2049) s(i);
    CREATE TABLE baseline AS SELECT * FROM events;
    CREATE INDEX labels ON events USING INVERTED_INDEX(label)
  `);
  const scan = async (table, where) =>
    db.query('SELECT * FROM ' + table + ' WHERE ' + where + ' ORDER BY seq');
  for (const where of [
    'id=17',
    'id IS NULL',
    'id IS NOT NULL',
    'id<1',
    'id>=512',
    'id!=200',
    'id IN (0,190,512,513)',
    'id BETWEEN 110 AND 220',
    'id=512 OR id IS NULL',
    "label IN ('item_2','item_5','item_2')",
    "label='item_8' AND id>22",
    'label IS NULL',
    "label < 'item_2'",
    "label <> 'item_3'",
    'id NOT IN (23,45,100)',
  ]) {
    assert.deepEqual((await scan('events', where)).rows, (await scan('baseline', where)).rows, where);
  }
  const hit = await scan('events', 'id=17');
  assert.ok(hit.rows.length > 1);
  assert.deepEqual(hit.statistics.indexes, ['primary_events']);
  assert.ok(hit.statistics.rowsRead <= 256);
  assert.equal((await scan('events', 'id>900')).statistics.rowsRead, 0);
  const inverted = await scan('events', "label='item_2'");
  assert.deepEqual(inverted.statistics.indexes, ['labels']);
  assert.equal(inverted.statistics.rowsRead, inverted.rows.length);
  const list = await scan('events', "label IN ('item_2','item_5','item_2')");
  assert.equal(list.statistics.rowsRead, list.rows.length);
  assert.deepEqual(list.statistics.indexes, ['labels']);
  const mixed = "label='item_1' OR id=3";
  assert.deepEqual((await scan('events', mixed)).rows, (await scan('baseline', mixed)).rows);
  await db.exec("UPDATE events SET label='new' WHERE id=17; DELETE FROM events WHERE id>400");
  assert.deepEqual(
    (await scan('events', "label='new'")).rows,
    hit.rows.map((r) => ({ ...r, label: 'new' })),
  );
  await db.exec('DROP INDEX labels; CREATE INDEX by_seq ON events USING SKIP_INDEX(seq)');
  assert.equal((await scan('events', 'seq>9000')).statistics.rowsRead, 0);
  await assert.rejects(db.query('DROP TABLE events'), /indexes/);
  await db.exec('DROP INDEX by_seq; DROP TABLE events');
});

test('partitions and index DDL validate before changing data', async (t) => {
  const db = await Firebolt.open();
  t.after(() => db.close());
  for (const ddl of [
    'PRIMARY INDEX absent',
    'PRIMARY INDEX id,id',
    'WITH (index_granularity=129)',
    'WITH (index_granularity=64)',
    'PARTITION BY random()',
    'PARTITION BY nope',
  ]) {
    await assert.rejects(db.query('CREATE TABLE t (id INT) ' + ddl), undefined, ddl);
  }
  await db.exec(`CREATE TABLE t (id INT, day DATE, name TEXT) PRIMARY INDEX (id, name) PARTITION BY date_trunc('month',day);
    INSERT INTO t VALUES (1,'2024-01-31','a'),(1,'2024-02-01','a'),(2,'2024-02-02','b'),(4,NULL,NULL)`);
  assert.equal((await db.query('SHOW TABLES')).rows[0].number_of_tablets, 3);
  const columns = await db.query(
    "SELECT column_name FROM information_schema.columns WHERE table_name='t' AND is_in_partition_expr='YES'",
  );
  assert.deepEqual(columns.rows, [{ column_name: 'day' }]);
  for (const condition of [
    "day=DATE '2024-01-31'",
    "day IN (DATE '2024-01-31', DATE '2023-11-30')",
    "day<DATE '2024-02-01'",
  ]) {
    const scan = await db.query('SELECT name FROM t WHERE ' + condition);
    assert.deepEqual(scan.rows, [{ name: 'a' }]);
    assert.deepEqual(scan.statistics.indexes, ['partition_t']);
    assert.equal(scan.statistics.rowsRead, 1, condition);
  }
  assert.equal((await db.query('SELECT * FROM t WHERE id=1')).rows.length, 2);
  await db.query("UPDATE t SET day='2024-02-04' WHERE id=1");
  assert.equal((await db.query('SHOW TABLES')).rows[0].number_of_tablets, 2);
  await assert.rejects(db.query('CREATE INDEX bad ON t USING INVERTED_INDEX(missing)'));
  assert.deepEqual(
    (await db.query('SHOW INDEXES')).rows.map((r) => r.index_name),
    ['primary_t'],
  );
});

test('reopen restores empty tables, bytes, arrays, defaults, views, materialized and inverted indexes', async (t) => {
  const dir = await directory(t);
  const store = await Firebolt.open(dir);
  try {
    await assert.rejects(Firebolt.open(dir), { code: 'LOCKED' });
    await store.exec(`
      CREATE DATABASE analytics;USE analytics;
      CREATE TABLE empty (k INT DEFAULT 7);
      CREATE TABLE items(k BIGINT, city TEXT, amount NUMERIC(10,2) DEFAULT 5.20, tags ARRAY(TEXT), b BYTEA, ts TIMESTAMP)
        PRIMARY INDEX k PARTITION BY TO_YYYYMM(ts);
      INSERT INTO items VALUES (9007199254740993, 'Oslo', DEFAULT, ['tea',NULL],decode('ff0001','hex'),TIMESTAMP '2024-01-20 18:30:02.123456');
      CREATE INDEX by_city ON items USING INVERTED_INDEX(city);
      CREATE AGGREGATING INDEX totals ON items(city,sum(amount));
      CREATE VIEW known_tables AS SELECT table_name FROM information_schema.tables WHERE table_type='BASE TABLE';
      CREATE VIEW detail AS SELECT * FROM items WHERE city='Oslo';
      BEGIN; DELETE FROM items
    `);
  } finally {
    await store.close();
  }
  const db = await Firebolt.open({ directory: dir, database: 'analytics' });
  try {
    assert.deepEqual((await db.query('SELECT * FROM known_tables ORDER BY table_name')).rows, [
      { table_name: 'empty' },
      { table_name: 'items' },
    ]);
    const detail = await db.query('SELECT * FROM detail');
    assert.deepEqual(detail.rows, [
      {
        k: 9007199254740993n,
        city: 'Oslo',
        amount: '5.20',
        tags: ['tea', null],
        b: Uint8Array.of(255, 0, 1),
        ts: '2024-01-20 18:30:02.123456',
      },
    ]);
    assert.deepEqual(detail.statistics.indexes, ['by_city']);
    await db.exec("INSERT INTO items(k,city) VALUES (2,'Oslo'); INSERT INTO empty DEFAULT VALUES");
    assert.deepEqual((await db.query('select * from empty')).rows, [{ k: 7 }]);
    const rollup = await db.query('select city,sum(amount) as total from items group by city');
    assert.deepEqual(rollup.rows, [{ city: 'Oslo', total: '10.40' }]);
    assert.deepEqual(rollup.statistics.indexes, ['totals']);
  } finally {
    await db.close();
  }
  assert.deepEqual(await readdir(dir), ['catalog.fb']);
});

test('damaged snapshots are rejected and startup failures release the writer lock', async (t) => {
  const dir = await directory(t);
  const db = await Firebolt.open(dir);
  await db.query('create table t(x int)');
  await db.close();
  await assert.rejects(Firebolt.open({ directory: dir, database: 'absent' }), { code: 'CATALOG' });
  const file = join(dir, 'catalog.fb'),
    original = await readFile(file);
  const damaged = Buffer.from(original);
  damaged[damaged.length - 1] ^= 1;
  await writeFile(file, damaged);
  await assert.rejects(Firebolt.open(dir), { code: 'CORRUPT' });
  assert.deepEqual(await readFile(file), damaged);
  await writeFile(file, original);
  await (await Firebolt.open(dir)).close();
});

test('relative store paths stay anchored even when the host changes working directory', async (t) => {
  const dir = await directory(t);
  const previous = process.cwd();
  await mkdir(join(dir, 'elsewhere', 'data'), { recursive: true });
  try {
    process.chdir(dir);
    const db = await Firebolt.open('data');
    try {
      await db.query('create table t(x integer)');
      process.chdir(join(dir, 'elsewhere'));
      await db.query('insert into t values (4)');
    } finally {
      await db.close();
    }
    assert.deepEqual(await readdir('data'), []);
    const other = await Firebolt.open(join(dir, 'data'));
    try {
      assert.deepEqual((await other.query('select * from t')).rows, [{ x: 4 }]);
    } finally {
      await other.close();
    }
  } finally {
    process.chdir(previous);
  }
});

test('Parquet structs retain nested types through CTAS, COPY and reopening', async (t) => {
  const dir = await directory(t);
  const path = join(dir, 'receipts.parquet');
  const ctx = new SessionContext();
  try {
    const source = await ctx.sql(`
      SELECT named_struct('order ID', 9007199254740993, 'price', '18.120'::DECIMAL(12,3),
        'external', CAST('18446744073709551615' AS BIGINT UNSIGNED),
        'missing', NULL::VARCHAR, 'lines', [named_struct('qty', 2,
          'at', TIMESTAMP '2025-06-01 10:01:02.123456'), NULL]) AS receipt`);
    await source.writeParquet(path);
  } finally {
    await ctx.close();
  }
  const receipt = {
    'order ID': 9007199254740993n,
    price: '18.120',
    external: 18446744073709551615n,
    missing: null,
    lines: [{ qty: 2, at: '2025-06-01 10:01:02.123456' }, null],
  };
  const store = await Firebolt.open(dir);
  try {
    const direct = await store.query('SELECT * FROM READ_PARQUET(?)', [path]);
    assert.deepEqual(direct.rows, [{ receipt }]);
    assert.match(direct.columns[0].type, /^struct\("order ID" bigint,/);
    const raw = await store.query(
      'SELECT SUM(receipt.external) AS total FROM READ_PARQUET(?) CROSS JOIN generate_series(1,2) g(x)',
      [path],
    );
    assert.deepEqual(raw.rows, [{ total: 2n * receipt.external }]);
    await store.query('CREATE TABLE events AS SELECT * FROM READ_PARQUET(?)', [path]);
    await store.query('COPY INTO events FROM ? WITH (TYPE=PARQUET)', [path]);
  } finally {
    await store.close();
  }
  const db = await Firebolt.open(dir);
  t.after(() => db.close());
  assert.deepEqual((await db.query('SELECT * FROM events')).rows, [{ receipt }, { receipt }]);
  const key = await db.query('SELECT receipt.external AS id FROM events LIMIT 1');
  assert.equal(key.columns[0].type, 'numeric(38, 0)');
  assert.deepEqual(key.rows, [{ id: receipt.external }]);
  const grouped = await db.query(
    'SELECT receipt."order ID" AS id, SUM(receipt.price) AS total, SUM(receipt.external) AS wide FROM events GROUP BY 1',
  );
  assert.deepEqual(grouped.rows, [{ id: 9007199254740993n, total: '36.240', wide: 2n * receipt.external }]);
  const alias = await db.query('SELECT receipt AS "__proto__" FROM events LIMIT 1');
  assert.deepEqual(alias.rows, [{ ['__proto__']: receipt }]);
});

test('CSV, JSON Lines and Parquet support direct scans, CTAS and atomic COPY', async (t) => {
  const dir = await directory(t);
  const csv = join(dir, "sales'23.csv"),
    json = join(dir, 'orders.jsonl'),
    parquet = join(dir, 'prices.parquet'),
    bad = join(dir, 'bad.csv');
  await writeFile(csv, 'id,city\n1,"London, UK"\n2,Paris\n');
  await writeFile(json, '{"id":3,"city":"Lima"}\n{"id":4,"city":"Berlin"}\n');
  await writeFile(bad, 'id,city\n5,Oslo\ninvalid,Rome\n');
  const ctx = new SessionContext();
  try {
    await ctx
      .fromRows([
        { id: 1, price: 30 },
        { id: 2, price: 70 },
      ])
      .writeParquet(parquet);
  } finally {
    await ctx.close();
  }
  const db = await Firebolt.open();
  t.after(() => db.close());
  await db.query('create table orders(id int not null, city text) primary index id');
  const loaded = await db.query('COPY INTO orders FROM ? WITH (TYPE=CSV,HEADER=TRUE)', [csv]);
  assert.equal(loaded.affectedRows, 2);
  await db.query('INSERT INTO orders SELECT id,city FROM READ_JSON(URL => ?)', [pathToFileURL(json).href]);
  await db.query('CREATE TABLE prices AS SELECT * FROM READ_PARQUET(?)', [parquet]);
  assert.deepEqual(
    (await db.query('SELECT city,price FROM orders JOIN prices USING(id) ORDER BY price')).rows,
    [
      { city: 'London, UK', price: 30 },
      { city: 'Paris', price: 70 },
    ],
  );
  await assert.rejects(db.query('COPY INTO orders FROM ? WITH(TYPE=CSV)', [bad]));
  assert.deepEqual((await db.query('select count(*) as n from orders')).rows, [{ n: 4 }]);
  const secured = db.connect({ allowFiles: false });
  await assert.rejects(secured.query('select * from read_csv(?)', [csv]), { code: 'ACCESS' });
  await assert.rejects(secured.query('copy into orders from ?', [csv]), { code: 'ACCESS' });
  await secured.close();
});

test('Avro row containers can be queried directly or copied into typed tables', async (t) => {
  const { AvroWriter } = await import('datafusion-typescript/files');
  const path = join(await directory(t), 'metrics.avro');
  const ctx = new SessionContext();
  try {
    const frame = ctx.fromRows([
      { id: 1, sensor: 'A' },
      { id: 2, sensor: 'B' },
    ]);
    const writer = new AvroWriter(frame.schema);
    await writeFile(
      path,
      Buffer.concat([...(await frame.collect()).map((b) => writer.encode(b)), writer.finish()]),
    );
  } finally {
    await ctx.close();
  }
  const db = await Firebolt.open();
  t.after(() => db.close());
  await db.query('CREATE TABLE metrics (id INT, sensor TEXT)');
  assert.equal((await db.query('COPY INTO metrics FROM ? WITH (TYPE=AVRO)', [path])).affectedRows, 2);
  assert.deepEqual(
    (await db.query('SELECT * FROM READ_AVRO(URL => ?) ORDER BY id', [path])).rows,
    (await db.query('SELECT * FROM metrics ORDER BY id')).rows,
  );
});
