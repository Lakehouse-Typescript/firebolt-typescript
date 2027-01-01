// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict';
import { Firebolt } from 'firebolt-typescript';

const db = await Firebolt.open();
try {
  await db.exec(`
    CREATE TABLE sales (id INT, store_id INT, amount INT)
      PRIMARY INDEX id WITH (index_granularity=128);
    INSERT INTO sales
      SELECT i, i % 100, i % 1000 FROM generate_series(1, 100000) AS s(i);
  `);
  const lookup = await db.query('SELECT id FROM sales WHERE id = 77777');
  assert.deepEqual(lookup.rows, [{ id: 77777 }]);
  const report = `
    SELECT store_id, SUM(amount) AS revenue, COUNT(*) AS orders
    FROM sales GROUP BY store_id ORDER BY store_id
  `;
  const before = await db.query(report);
  await db.query('CREATE AGGREGATING INDEX by_store ON sales (store_id, SUM(amount))');
  const after = await db.query(report);
  assert.deepEqual(after.rows, before.rows);
  assert.equal(after.rows.length, 100);
  assert.equal(
    after.rows.reduce((sum, row) => sum + row.revenue, 0),
    49950000,
  );
  assert.ok(after.statistics.rowsRead < before.statistics.rowsRead);

  console.table(
    Object.entries({ lookup, before, after }).map(([query, result]) => ({
      query,
      index: result.statistics.indexes.join(', ') || 'full scan',
      rowsRead: result.statistics.rowsRead,
      rowsReturned: result.rows.length,
    })),
  );
} finally {
  await db.close();
}
