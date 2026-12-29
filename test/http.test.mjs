import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Firebolt as client, FireboltCore } from 'firebolt-sdk';
import { Connection, Firebolt, startHttpServer } from '../dist/index.js';

async function fixture(t, options) {
  const db = await Firebolt.open();
  const server = await startHttpServer(db, options);
  t.after(async () => {
    await server.close();
    await db.close();
  });
  const post = (body, settings = {}, headers) =>
    fetch(server.url + '/?' + new URLSearchParams(settings), { method: 'POST', body, headers });
  const connect = () =>
    client().connect({ auth: FireboltCore(), database: 'firebolt', engineEndpoint: server.url });
  return { server, post, connect };
}

test('Core accepts raw SQL with curl defaults and returns typed tab-separated rows', async (t) => {
  const { post } = await fixture(t);
  const response = await post(
    "SELECT 42 AS id, 'hello\tworld' AS label, true AS ok, NULL::text AS missing",
    {},
    {
      'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
    },
  );
  assert.equal(response.status, 200);
  const [names, types, values] = (await response.text()).split('\n');
  assert.equal(names, 'id\tlabel\tok\tmissing');
  assert.match(types, /^int( null)?\ttext( null)?\tboolean( null)?\ttext null$/);
  assert.equal(values, '42\thello\\tworld\tt\t\\N');
});

test('HTTP parameters support repeated and reordered names, UTF-8 and exact bigint values', async (t) => {
  const { post } = await fixture(t);
  const response = await post("SELECT $2 AS city, $1 AS id, $2 AS again, '$1' AS literal", {
    output_format: 'JSON_Compact',
    query_label: 'daily',
    query_parameters: `[{"name":"$2","value":"L'été 🌍"},{"name":"$1","value":9007199254740993}]`,
  });
  assert.equal(response.status, 200);
  const { data, query, meta, rows, statistics } = await response.json();
  assert.equal(query.query_label, 'daily');
  assert.ok(query.query_id && query.request_id && query.query_id !== query.request_id);
  assert.equal(rows, 1);
  assert.deepEqual(data, [["L'été 🌍", '9007199254740993', "L'été 🌍", '$1']]);
  assert.match(meta[1].type, /^long( null)?$/);
  assert.ok(statistics.elapsed >= 0 && statistics.rows_read >= 0);
});

test('structs preserve field names, exact IDs and nulls in the SDK, streams and TSV', async (t) => {
  const { post, connect } = await fixture(t);
  const sql = `SELECT named_struct('bigint',9007199254740993,'price','18.120'::NUMERIC(12,3),
    'missing',NULL::TEXT,'lines',[named_struct('qty',2),NULL]) AS receipt`;
  const expected = { bigint: '9007199254740993', price: '18.120', missing: null, lines: [{ qty: 2 }, null] };
  const conn = await connect();
  t.after(() => conn.destroy());
  const { data } = await (await conn.execute(sql)).fetchResult();
  assert.deepEqual(JSON.parse(JSON.stringify(data)), [[expected]]);
  const response = await post(sql, { output_format: 'JSONLines_Compact' });
  const [start, batch, finish] = (await response.text())
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line));
  assert.match(start.result_columns[0].type, /^struct\(`bigint` bigint, `price` numeric\(12, 3\),/);
  assert.deepEqual(batch.data, [[expected]]);
  assert.equal(finish.message_type, 'FINISH_SUCCESSFULLY');
  const tsv = await (await post(sql)).text();
  assert.deepEqual(JSON.parse(tsv.split('\n')[2]), expected);
});

test('official SDK executes DDL, parameters, normalized results and a streamed query', async (t) => {
  const { connect } = await fixture(t);
  const conn = await connect();
  t.after(() => conn.destroy());
  await conn.testConnection();
  await conn.execute('CREATE TABLE sales (id INT NOT NULL, region TEXT, amount BIGINT) PRIMARY INDEX id');
  await conn.execute("INSERT INTO sales VALUES (1, ?, ?), (2, 'west', 11), (3, NULL, 7)", {
    parameters: ["L'été", 23],
  });
  const statement = await conn.execute(
    'SELECT id, region, amount FROM sales WHERE id >= :minimum ORDER BY id',
    {
      namedParameters: { minimum: 1 },
      settings: { max_result_rows: 1 },
      response: { normalizeData: true },
    },
  );
  const { data, meta, statistics } = await statement.fetchResult();
  assert.equal(data.length, 1);
  assert.equal(data[0].region, "L'été");
  assert.equal(data[0].amount.toString(), '23');
  assert.deepEqual(
    meta.map((m) => m.name),
    ['id', 'region', 'amount'],
  );
  assert.ok(statistics.duration >= 0);
  const stream = await conn.executeStream('SELECT id, region FROM sales ORDER BY id');
  const rows = [];
  for await (const row of (await stream.streamResult()).data) rows.push(row);
  assert.deepEqual(rows, [
    [1, "L'été"],
    [2, 'west'],
    [3, null],
  ]);
  await assert.rejects(
    conn.execute('SELECT * FROM absent_table'),
    (error) => error.status === 400 && error.raw.errors[0].description.length > 0,
  );
});

test('SDK replays database and transaction headers only on the requesting connection', async (t) => {
  const { connect } = await fixture(t);
  const first = await connect();
  const second = await connect();
  t.after(async () => {
    await first.destroy();
    await second.destroy();
  });
  const query = async (conn, sql) => (await (await conn.execute(sql)).fetchResult()).data;
  await first.execute('CREATE DATABASE shop');
  await first.execute('USE DATABASE shop');
  assert.deepEqual(await query(first, 'SELECT current_database() AS name'), [['shop']]);
  assert.deepEqual(await query(second, 'SELECT current_database() AS name'), [['firebolt']]);
  await first.begin();
  await first.execute('USE DATABASE firebolt');
  assert.deepEqual(await query(first, 'SELECT current_database() AS name'), [['firebolt']]);
  await first.rollback();
  assert.deepEqual(await query(first, 'SELECT current_database() AS name'), [['shop']]);
  await first.begin();
  await assert.rejects(first.executeStream("SELECT 'unfinished"), /Unterminated/);
  await assert.rejects(first.execute('SELECT 1'), /transaction/i);
  await first.rollback();
  await first.execute('CREATE TABLE items (id INT)');
  await second.execute('USE DATABASE shop');
  await first.begin();
  await first.execute('INSERT INTO items VALUES (1)');
  assert.deepEqual(await query(first, 'SELECT id FROM items'), [[1]]);
  assert.deepEqual(await query(second, 'SELECT id FROM items'), []);
  await first.rollback();
  assert.deepEqual(await query(first, 'SELECT id FROM items'), []);
  await first.begin();
  await first.execute('INSERT INTO items VALUES (2)');
  await first.commit();
  assert.deepEqual(await query(second, 'SELECT id FROM items'), [[2]]);
  assert.deepEqual(await query(first, 'SELECT id FROM items'), [[2]]);
});

test('the SDK can retry on the same connection after a commit conflict', async (t) => {
  const { connect } = await fixture(t);
  const a = await connect();
  const b = await connect();
  t.after(async () => {
    await a.destroy();
    await b.destroy();
  });
  await a.execute('CREATE TABLE writes (id INT)');
  await a.begin();
  await a.execute('INSERT INTO writes VALUES (1)');
  await b.execute('INSERT INTO writes VALUES (2)');
  await assert.rejects(a.commit(), /CONFLICT/);
  await a.begin();
  await a.execute('INSERT INTO writes VALUES (3)');
  await a.commit();
  assert.deepEqual((await (await a.execute('SELECT id FROM writes ORDER BY id')).fetchResult()).data, [
    [2],
    [3],
  ]);
});

test('validates requests before execution and reports structured failures', async (t) => {
  const { server, post } = await fixture(t, { maxBodyBytes: 64 });
  assert.equal((await fetch(server.url)).status, 405);
  assert.equal((await fetch(server.url + '/missing')).status, 404);
  assert.equal((await post('SELECT ' + '1'.repeat(64))).status, 413);
  assert.equal((await post('SELECT 1', {}, { 'Content-Type': 'image/png' })).status, 400);
  assert.equal((await post(new Uint8Array([255]))).status, 400);
  for (const settings of [
    { query_parameters: '{}' },
    { query_parameters: '[invalid' },
    { query_parameters: '[{"name":"$0","value":1}]' },
    { query_parameters: '[{"name":"$1","value":1},{"name":"$1","value":2}]' },
    { transaction_id: 'unknown' },
    { output_format: 'csv-invalid' },
    { statement_timeout: '-1' },
    { max_result_rows: '1.5' },
  ]) {
    const response = await post('CREATE TABLE marker (n INT)', settings);
    assert.equal(response.status, 400);
    const body = await response.json();
    assert.ok(body.code && body.message && body.errors[0].description);
  }
  assert.equal((await post('CREATE TABLE marker (n INT)')).status, 200);
  assert.equal((await post('SELECT 1; SELECT 2')).status, 400);
  assert.equal((await post(' ')).status, 400);
});

test('HTTP transaction IDs expire and server shutdown is idempotent', async (t) => {
  const { server, post } = await fixture(t, { transactionIdleTimeoutMs: 30 });
  const begin = await post('BEGIN TRANSACTION');
  const header = begin.headers.get('Firebolt-Update-Parameters');
  assert.match(header, /^transaction_id=.+/);
  await begin.text();
  await delay(90);
  const response = await post('SELECT 1', { transaction_id: header.split('=')[1] });
  assert.equal(response.status, 400);
  assert.equal((await response.json()).code, 'INVALID_TRANSACTION');
  assert.equal((await post('BEGIN')).status, 200);
  await Promise.all([server.close(), server.close()]);
});

test('chunked results preserve ordering, row limits and metadata across batch boundaries', async (t) => {
  const { post } = await fixture(t);
  const sql = 'SELECT x::INT AS id FROM generate_series(1, 1100) g(x) ORDER BY x';
  const response = await post(sql, { output_format: 'JSONLines_Compact', max_result_rows: 1027 });
  const messages = (await response.text())
    .trimEnd()
    .split('\n')
    .map((line) => JSON.parse(line));
  assert.equal(messages[0].message_type, 'START');
  assert.equal(messages[0].result_columns[0].name, 'id');
  assert.match(messages[0].result_columns[0].type, /^integer( null)?$/);
  const batches = messages.slice(1, -1);
  assert.ok(batches.length > 1 && batches.every((batch) => batch.message_type === 'DATA'));
  assert.deepEqual(
    batches.flatMap((batch) => batch.data),
    Array.from({ length: 1027 }, (_, i) => [i + 1]),
  );
  assert.equal(messages.at(-1).message_type, 'FINISH_SUCCESSFULLY');
  assert.equal(messages.at(-1).statistics.result_rows, 1027);
  const named = await post(sql, { output_format: 'JSON', max_result_rows: 2 });
  assert.deepEqual((await named.json()).data, [{ id: 1 }, { id: 2 }]);
  const compact = await post(sql.replace('1100', '10001'), { output_format: 'JSON_CompactLimited' });
  const result = await compact.json();
  assert.equal(result.rows, 10000);
  assert.deepEqual(result.data.at(-1), [10000]);
});

test('network connections keep file access disabled', async (t) => {
  const { post } = await fixture(t);
  for (const sql of [
    "SELECT * FROM READ_CSV(URL => 'input.csv')",
    "COPY INTO sales FROM 'input.csv' WITH (TYPE=CSV)",
  ]) {
    const response = await post(sql);
    assert.equal(response.status, 400);
    assert.equal((await response.json()).code, 'ACCESS');
  }
});

test('row caps apply at execution time to compact and streamed ranges', async (t) => {
  const { post } = await fixture(t);
  const sql = '/* range */ SELECT x::INT AS n FROM generate_series(1, 100000000) g(x)';
  const expected = Array.from({ length: 128 }, (_, i) => [i + 1]);
  const compact = await post(sql, { max_result_rows: 128, output_format: 'JSON_Compact' });
  assert.deepEqual((await compact.json()).data, expected);
  const streaming = await post(sql, { max_result_rows: 128, output_format: 'JSONLines_Compact' });
  const messages = (await streaming.text())
    .trimEnd()
    .split('\n')
    .map((line) => JSON.parse(line));
  assert.deepEqual(
    messages.slice(1, -1).flatMap((m) => m.data),
    expected,
  );
  assert.equal(messages.at(-1).statistics.result_rows, 128);
  const empty = await post('SELECT 1 AS n WHERE false', { output_format: 'JSONLines_Compact' });
  const headers = (await empty.text())
    .trimEnd()
    .split('\n')
    .map((line) => JSON.parse(line));
  assert.deepEqual(
    headers.map((m) => m.message_type),
    ['START', 'FINISH_SUCCESSFULLY'],
  );
  assert.equal(headers[0].result_columns[0].name, 'n');
  assert.equal(headers[1].statistics.result_rows, 0);
});

test('a late execution error ends the stream after the successful batches', async (t) => {
  const { post } = await fixture(t);
  const response = await post(
    `SELECT (CASE WHEN n=20000 THEN 'bad' ELSE '1' END)::int AS k
    FROM generate_series(1, 20000) AS g(n)`,
    { output_format: 'JSONLines_Compact' },
  );
  assert.equal(response.status, 200);
  const messages = (await response.text())
    .trimEnd()
    .split('\n')
    .map((line) => JSON.parse(line));
  const count = messages.slice(1, -1).reduce((n, batch) => n + batch.data.length, 0);
  assert.ok(count > 0 && count < 20000);
  const last = messages.at(-1);
  assert.equal(last.message_type, 'FINISH_WITH_ERRORS');
  assert.equal(last.query_id, messages[0].query_id);
  assert.match(last.errors[0].description, /cast/i);
  assert.equal(last.statistics.result_rows, count);
});

test(
  'closing the response cancels the running query and releases its iterator',
  { timeout: 30_000 },
  async (t) => {
    const { post } = await fixture(t);
    const stopped = Promise.withResolvers();
    const batches = Connection.prototype.batches;
    t.mock.method(Connection.prototype, 'batches', async function* (sql, params, options) {
      let rows = 0;
      try {
        for await (const result of batches.call(this, sql, params, options)) {
          rows += result.rows.length;
          yield result;
        }
      } finally {
        stopped.resolve({ rows, aborted: options.signal.aborted });
      }
    });
    const response = await post('SELECT n::INT AS n FROM generate_series(1, 1000000) s(n)', {
      output_format: 'JSONLines_Compact',
    });
    assert.equal(response.status, 200);
    await response.body.cancel();
    const { rows, aborted } = await stopped.promise;
    assert.ok(aborted);
    assert.ok(rows > 0 && rows < 1000000);
  },
);
