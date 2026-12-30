import assert from 'node:assert/strict';
import test from 'node:test';
import { Client } from 'pg';
import { Firebolt, startPostgresServer } from '../dist/index.js';

async function setup(t) {
  const db = await Firebolt.open();
  const server = await startPostgresServer(db);
  const clients = [];
  t.after(async () => {
    await Promise.all(clients.map((client) => client.end()));
    await server.close();
    await db.close();
  });
  async function connect(database = 'firebolt') {
    const client = new Client({ host: '127.0.0.1', port: server.port, user: 'local', database, ssl: false });
    clients.push(client);
    await client.connect();
    return client;
  }
  return { connect, db };
}

test('pg executes simple batches, binds parameters and reuses a named statement', async (t) => {
  const { connect } = await setup(t);
  const client = await connect();
  const batch = await client.query(
    "CREATE TABLE fruit (id INT, name TEXT, sold BOOLEAN) PRIMARY INDEX id; INSERT INTO fruit VALUES (1, 'apple', false)",
  );
  assert.equal(batch[1].rowCount, 1);
  const value = "L'été 🌍; 'quoted'";
  const insert = await client.query('INSERT INTO fruit VALUES ($1::int, $2, $3::boolean)', [2, value, true]);
  assert.equal(insert.command, 'INSERT');
  assert.equal(insert.rowCount, 1);
  const get = (id) =>
    client.query({
      name: 'by_id',
      text: 'SELECT id, name, sold FROM fruit WHERE id = $1::int',
      values: [id],
    });
  assert.deepEqual((await get(1)).rows, [{ id: 1, name: 'apple', sold: false }]);
  const second = await get(2);
  assert.deepEqual(second.rows, [{ id: 2, name: value, sold: true }]);
  assert.deepEqual(
    second.fields.map((f) => f.dataTypeID),
    [23, 25, 16],
  );
  const empty = await get(3);
  assert.equal(empty.rowCount, 0);
  assert.deepEqual(
    empty.fields.map((f) => f.name),
    ['id', 'name', 'sold'],
  );
});

test('pg receives typed scalars, exact numbers, arrays, binary inputs and NULL', async (t) => {
  const { connect } = await setup(t);
  const client = await connect();
  const bytes = Buffer.from([0, 1, 255]);
  const result = await client.query(
    "SELECT $1::bytea AS bytes, $2::bigint AS id, $3::text AS missing, 12.50::numeric(8,2) AS price, ['a,b','NULL',NULL] AS tags",
    [bytes, '9007199254740993', null],
  );
  assert.deepEqual(result.rows, [
    { bytes, id: '9007199254740993', missing: null, price: '12.50', tags: ['a,b', 'NULL', null] },
  ]);
});

test('pg reports unsigned 64-bit identifiers as exact NUMERIC values', async (t) => {
  const { connect } = await setup(t);
  const client = await connect();
  const result = await client.query("SELECT CAST('18446744073709551615' AS BIGINT UNSIGNED) AS id");
  assert.equal(result.fields[0].dataTypeID, 1700);
  assert.deepEqual(result.rows, [{ id: '18446744073709551615' }]);
});

test('pg receives structs and arrays of structs as JSONB with exact values', async (t) => {
  const { connect } = await setup(t);
  const client = await connect();
  await client.query(
    'CREATE TABLE orders (receipt STRUCT(id BIGINT, price NUMERIC(12,3), tags ARRAY(TEXT)))',
  );
  await client.query(`INSERT INTO orders VALUES
    (named_struct('id', 9007199254740993, 'price', '18.120'::NUMERIC(12,3), 'tags', ['a,"b"',NULL])), (NULL)`);
  const result = await client.query(
    'SELECT receipt, [receipt, NULL] AS receipts FROM orders ORDER BY receipt IS NULL',
  );
  const receipt = { id: '9007199254740993', price: '18.120', tags: ['a,"b"', null] };
  assert.deepEqual(
    result.fields.map((f) => f.dataTypeID),
    [3802, 3807],
  );
  assert.deepEqual(result.rows, [
    { receipt, receipts: [receipt, null] },
    { receipt: null, receipts: [null, null] },
  ]);
});

test('pg uses independent sessions and recovers from failed transactions', async (t) => {
  const { connect, db } = await setup(t);
  await db.exec('CREATE DATABASE shop');
  const first = await connect('shop');
  const other = await connect('shop');
  await first.query('CREATE TABLE stock (id INT)');
  await first.query('BEGIN');
  await first.query('INSERT INTO stock VALUES (1)');
  assert.deepEqual((await other.query('SELECT * FROM stock')).rows, []);
  await first.query('COMMIT');
  assert.deepEqual((await other.query('SELECT * FROM stock')).rows, [{ id: 1 }]);
  await first.query('BEGIN');
  await first.query('INSERT INTO stock VALUES (2)');
  await assert.rejects(first.query('SELECT * FROM missing'));
  await assert.rejects(first.query('SELECT 1'), { code: '25P02' });
  await first.query('ROLLBACK');
  assert.deepEqual((await first.query('SELECT * FROM stock')).rows, [{ id: 1 }]);
  await assert.rejects(first.query("SELECT * FROM READ_CSV('sample.csv')"), { code: '42501' });
  assert.deepEqual((await first.query('SELECT current_database() AS db')).rows, [{ db: 'shop' }]);
});

test('index casts preserve fractional literal types and values in exact groups and rollups', async (t) => {
  const { connect } = await setup(t);
  const client = await connect();
  await client.query(`
    CREATE TABLE due (ccy TEXT, day DATE, amount BIGINT);
    INSERT INTO due VALUES ('USD','2028-02-29',31),('USD','2028-03-31',70),('JPY','2028-02-29',0)`);
  const queries = [
    'SELECT ccy, SUM(amount) / 100.0 AS dollars FROM due GROUP BY ccy ORDER BY ccy',
    'SELECT ccy, SUM(amount) * 0.01 AS dollars FROM due GROUP BY ccy, day ORDER BY ccy, day',
    'SELECT SUM(amount) AS cents, SUM(amount) / 100.0 AS dollars FROM due',
  ];
  const reference = [];
  for (const sql of queries) reference.push(await client.query(sql));
  await client.query('CREATE AGGREGATING INDEX daily ON due (ccy, day, SUM(amount))');
  for (const [i, sql] of queries.entries()) {
    const actual = await client.query(sql);
    assert.equal(actual.fields.at(-1).dataTypeID, 701, sql);
    assert.deepEqual(
      actual.fields.map((f) => f.dataTypeID),
      reference[i].fields.map((f) => f.dataTypeID),
    );
    assert.deepEqual(actual.rows, reference[i].rows);
  }
  const cast = await client.query('SELECT SUM(amount) / 100.0::numeric(8,2) AS dollars FROM due');
  assert.equal(cast.fields[0].dataTypeID, 1700);
  assert.equal(Number(cast.rows[0].dollars), 1.01);
});
