import assert from 'node:assert/strict';
import test from 'node:test';
import { Firebolt } from '../dist/index.js';

async function open(t) {
  const db = await Firebolt.open();
  t.after(() => db.close());
  return async (sql) => (await db.query(sql)).rows;
}

test('conditional aggregates, filters and extrema over generated and nullable rows', async (t) => {
  const query = await open(t);
  assert.deepEqual(
    await query(`
    SELECT count_if(n > 1) AS n, sum(n) FILTER (n > 1) AS s,
      approx_count_distinct(n) AS d, max_by(n, n) AS hi, min_by(n, n) AS lo
    FROM generate_series(1, 5) s(n)
  `),
    [{ n: 4, s: 14, d: 5, hi: 5, lo: 1 }],
  );
  assert.deepEqual(
    await query(`
    SELECT max_by(v,k) AS hi, min_by(v,k) AS lo
    FROM (VALUES (NULL::TEXT,3), ('mid',2), ('na',NULL::INT)) s(v,k)
  `),
    [{ hi: null, lo: 'mid' }],
  );
  assert.deepEqual(
    await query(`
    SELECT max_by(v,k) AS hi, min_by(v,k) AS lo
    FROM (VALUES ('na',NULL::INT)) s(v,k)
  `),
    [{ hi: null, lo: null }],
  );
});

test('calendar arithmetic counts crossed units and retains microseconds', async (t) => {
  const query = await open(t);
  assert.deepEqual(
    await query(`
    SELECT date_diff('day', TIMESTAMP '2024-01-01 23:59:59', TIMESTAMP '2024-01-02 00:00:01') AS d,
      date_diff('month', DATE '2024-02-01', DATE '2024-01-31') AS m,
      date_diff('week', DATE '2024-01-07', DATE '2024-01-08') AS w,
      date_diff('microsecond', TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMP '1970-01-01 00:00:00.000001') AS us,
      date_diff('hour', NULL, CURRENT_TIMESTAMP) AS missing
  `),
    [{ d: 1, m: -1, w: 1, us: 2, missing: null }],
  );
  assert.deepEqual(
    await query(`
    SELECT date_add('month', n, DATE '2024-01-31') AS d
    FROM generate_series(1,2) s(n) ORDER BY n
  `),
    [{ d: '2024-02-29 00:00:00' }, { d: '2024-03-31 00:00:00' }],
  );
  await assert.rejects(query("SELECT date_diff('fortnight', CURRENT_DATE, CURRENT_DATE)"), /date unit/);
});

test('date formatting, truncation and compact partition keys', async (t) => {
  const query = await open(t);
  assert.deepEqual(
    await query(`
    SELECT date_trunc('month', d) AS start_date, to_yyyymm(d) AS ym,
      to_yyyymmdd(d) AS ymd, to_char(date_add('hour', 14, d), 'YYYY-MM-DD HH24:MI:SS') AS stamp
    FROM (SELECT to_date('2024-01-31', 'YYYY-MM-DD') AS d) x
  `),
    [{ start_date: '2024-01-01', ym: 202401, ymd: 20240131, stamp: '2024-01-31 14:00:00' }],
  );
});

test('array casts, slices, sort order and nullable membership', async (t) => {
  const query = await open(t);
  assert.deepEqual(
    await query(`
    SELECT array_slice([1,2,3,4],2,2) AS middle, array_slice([1,2,3],2) AS tail,
      array_slice([1],1,0) AS empty, array_contains([1,NULL],NULL) AS found,
      array_contains(NULL::ARRAY(TEXT),'x') AS missing, array_reverse_sort([1,NULL,3]) AS sorted,
      cast([[1],[2]] as array(array(integer))) AS nested, index_of([2,3],5) AS absent
  `),
    [
      {
        middle: [2, 3],
        tail: [2, 3],
        empty: [],
        found: true,
        missing: null,
        sorted: [3, 1, null],
        nested: [[1], [2]],
        absent: null,
      },
    ],
  );
  await assert.rejects(query('SELECT array_slice([1,2],0,2)'), /offset must be positive/);
  await assert.rejects(query('SELECT array_slice([1,2],1,-1)'), /length must be non-negative/);
});

test('lambda-first arrays and boolean counts', async (t) => {
  const query = await open(t);
  assert.deepEqual(
    await query(`
    SELECT array_filter(x -> x > 2, array_transform(y -> y*2,[1,2,3])) AS vals,
      array_count(x -> x>1,[1,2,NULL,3]) AS n, array_count([TRUE,NULL,FALSE,TRUE]) AS truths,
      array_count_distinct([3,1,4,1,NULL]) AS distincts,
      array_any_match(x -> x > 5, [1,NULL,2]) AS any_match,
      array_all_match(x -> x > 0, [1,NULL,2]) AS all_match
  `),
    [{ vals: [4, 6], n: 2, truths: 2, distincts: 3, any_match: null, all_match: null }],
  );
});

test('JSON Pointer preserves precision and distinguishes JSON from scalar text', async (t) => {
  const query = await open(t);
  assert.deepEqual(
    await query(`
    SELECT JSON_EXTRACT(doc, '/a~1b/~0/0', path_syntax => 'JSONPointer') AS raw,
      JSON_VALUE(JSON_POINTER_EXTRACT(doc,'/a~1b/~0/0')) AS val,
      JSON_POINTER_EXTRACT(doc,'/big') AS big, JSON_POINTER_EXTRACT(doc,'/missing') AS missing,
      JSON_POINTER_EXTRACT_TEXT(doc,'/big') AS strict_text,
      JSON_POINTER_EXTRACT(doc, '/a~1b/~0/length') AS length_key,
      JSON_IS_VALID('bad JSON') AS valid, JSON_TYPEOF('3.140') AS kind
    FROM (SELECT '{"a/b":{"~":["one"]},"big":9223372036854775807}' AS doc) t
  `),
    [
      {
        raw: '"one"',
        val: 'one',
        big: '9223372036854775807',
        missing: null,
        strict_text: null,
        length_key: null,
        valid: false,
        kind: 'number',
      },
    ],
  );
  assert.deepEqual(
    await query(`
    SELECT JSON_EXTRACT_ARRAY('[1,null,"x"]','','JSONPointer') AS raw,
      JSON_VALUE_ARRAY('[1,null,"x"]') AS vals, JSON_VALUE_ARRAY('[{}]') AS non_scalar,
      JSON_POINTER_EXTRACT_KEYS('{"b":2,"a":1}','') AS keys,
      JSON_POINTER_EXTRACT_VALUES('{"b":2,"a":"x"}','') AS vals2
  `),
    [
      {
        raw: ['1', 'null', '"x"'],
        vals: ['1', null, 'x'],
        non_scalar: null,
        keys: ['b', 'a'],
        vals2: ['2', '"x"'],
      },
    ],
  );
  await assert.rejects(query("SELECT JSON_EXTRACT('{}', '$.x', 'JSONPath')"), /JSONPointer/);
});

test('quoted names, nested expressions, strings and numeric utilities', async (t) => {
  const query = await open(t);
  assert.deepEqual(
    await query(`
    SELECT IF(TRUE, IFNULL(NULL, 'date_add(x, y)'), 'no') AS "COUNT_IF",
      URL_DECODE(URL_ENCODE('München !?')) AS city, URL_ENCODE('a=/!') AS encoded,
      IS_FINITE('inf'::DOUBLE PRECISION) AS finite, IS_INFINITE('-inf'::DOUBLE PRECISION) AS infinite,
      TYPEOF(CAST(1 AS INTEGER)) AS kind, MOD(13,4) AS remainder
  `),
    [
      {
        COUNT_IF: 'date_add(x, y)',
        city: 'München !?',
        encoded: 'a%3D%2F%21',
        finite: false,
        infinite: true,
        kind: 'integer',
        remainder: 1,
      },
    ],
  );
});

test('vector arithmetic and distance functions', async (t) => {
  const query = await open(t);
  assert.deepEqual(
    await query(`
    SELECT vector_euclidean_distance([0,0],[3,4]) AS d, vector_squared_euclidean_distance([0,0],[3,4]) AS sq,
      vector_manhattan_distance([0,0],[3,4]) AS m, vector_inner_product([1,2],[3,4]) AS p,
      vector_cosine_similarity([1,0],[0,1]) AS c, vector_add([1,2],[3,4]) AS v
  `),
    [{ d: 5, sq: 25, m: 7, p: 11, c: 0, v: [4, 6] }],
  );
});

test('stored dates, arrays and JSON work across partitions, updates and aggregate indexes', async (t) => {
  const db = await Firebolt.open();
  t.after(() => db.close());
  await db.exec(`
    CREATE DATABASE shop;
    USE DATABASE shop;
    CREATE TABLE events (id INT, d DATE, tags ARRAY(TEXT), score NUMERIC(9,2), doc TEXT)
      PRIMARY INDEX id PARTITION BY TO_YYYYMM(d);
    INSERT INTO events VALUES
      (1, DATE '2024-02-29',['a','b'],25.91,'{"v":3}'),
      (2, DATE '2024-03-29',['x'],13.24,'{"v":8}');
    UPDATE events SET tags = array_transform(x -> upper(x), tags) WHERE id=1;
    CREATE AGGREGATING INDEX monthly ON events (date_trunc('month',d), sum(score),count(*));
  `);
  assert.deepEqual(
    (
      await db.query(`
    SELECT current_database() AS db, date_add('year',1,d) AS shifted, array_contains(tags,'A') AS found,
      json_value(json_pointer_extract(doc,'/v')) AS v
    FROM events ORDER BY id
  `)
    ).rows,
    [
      { db: 'shop', shifted: '2025-02-28 00:00:00', found: true, v: '3' },
      { db: 'shop', shifted: '2025-03-29 00:00:00', found: false, v: '8' },
    ],
  );
  const report = await db.query(
    "SELECT date_trunc('month',d) AS m,sum(score) AS total FROM events GROUP BY 1 ORDER BY m",
  );
  assert.deepEqual(report.rows, [
    { m: '2024-02-01', total: '25.91' },
    { m: '2024-03-01', total: '13.24' },
  ]);
  assert.deepEqual(report.statistics.indexes, ['monthly']);
  assert.deepEqual(
    (await db.query("SELECT typeof(1) AS i, typeof(2147483648) AS b, typeof('abc') AS s")).rows,
    [{ i: 'integer', b: 'bigint', s: 'unknown' }],
  );
});

test('series aliases name both the relation and its column', async (t) => {
  const query = await open(t);
  assert.deepEqual(await query('SELECT v FROM generate_series(1,3) AS v'), [{ v: 1 }, { v: 2 }, { v: 3 }]);
  assert.deepEqual(await query('SELECT "V"."V" FROM generate_series(4,1,-2) "V" ORDER BY 1'), [
    { V: 2 },
    { V: 4 },
  ]);
  assert.deepEqual(await query('SELECT x FROM generate_series(stop=>5,start=>1,step=>2) AS s(x) WHERE x>1'), [
    { x: 3 },
    { x: 5 },
  ]);
  assert.deepEqual(await query('SELECT * FROM generate_series(2,3) ORDER BY 1'), [
    { '?column?': 2 },
    { '?column?': 3 },
  ]);
  assert.deepEqual(
    await query('SELECT a,b FROM generate_series(1,2) a CROSS JOIN generate_series(3,3) b ORDER BY a'),
    [
      { a: 1, b: 3 },
      { a: 2, b: 3 },
    ],
  );
  assert.deepEqual(await query('SELECT * FROM generate_series(3,1) AS v'), []);
  await assert.rejects(query('SELECT * FROM generate_series(1,3,0) AS v'), /zero/i);
  await assert.rejects(query('SELECT * FROM generate_series(1) AS v'), /GENERATE_SERIES/);
});

test('select-list series expand in parallel and preserve integer widths', async (t) => {
  const db = await Firebolt.open();
  t.after(() => db.close());
  const r = await db.query('SELECT generate_series(1,3) AS x, generate_series(4::BIGINT,5) AS y');
  assert.deepEqual(r.rows, [
    { x: 1, y: 4 },
    { x: 2, y: 5 },
    { x: 3, y: null },
  ]);
  assert.deepEqual(
    r.columns.map((c) => c.type),
    ['int', 'bigint'],
  );
  const narrow = await db.query('SELECT n FROM generate_series(1::INT, CAST(2 AS INTEGER)) AS n');
  assert.deepEqual(narrow.rows, [{ n: 1 }, { n: 2 }]);
  assert.equal(narrow.columns[0].type, 'int');
});

test('array and timestamp row sources accept single-column aliases', async (t) => {
  const query = await open(t);
  assert.deepEqual(await query("SELECT tag FROM unnest(['a', NULL, 'b']) AS tag"), [
    { tag: 'a' },
    { tag: null },
    { tag: 'b' },
  ]);
  assert.deepEqual(
    await query(
      "SELECT d FROM generate_series(TIMESTAMP '2024-02-28', TIMESTAMP '2024-03-01', INTERVAL '1 day') d",
    ),
    [{ d: '2024-02-28 00:00:00' }, { d: '2024-02-29 00:00:00' }, { d: '2024-03-01 00:00:00' }],
  );
});
