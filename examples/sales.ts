import { Firebolt } from 'firebolt-typescript';

const db = await Firebolt.open();
try {
  await db.exec(`
    CREATE TABLE sales (
      id INT NOT NULL, region TEXT, price NUMERIC(12,2), sold_on DATE
    ) PRIMARY INDEX id PARTITION BY TO_YYYYMM(sold_on);
    CREATE AGGREGATING INDEX revenue ON sales (region, SUM(price));
  `);
  await db.transaction(async (tx) => {
    await tx.sql`INSERT INTO sales VALUES
      (1, ${'Oslo'}, 12.50, DATE '2026-01-17'),
      (2, ${'Kyoto'}, 9.00, DATE '2026-01-18'),
      (3, ${'Oslo'}, 7.75, DATE '2026-02-02')`;
  });
  type Sales = { region: string; orders: number; total: string };
  const report = await db.query<Sales>(`
    SELECT region, COUNT(*) AS orders, SUM(price) AS total
    FROM sales GROUP BY region ORDER BY total DESC
  `);
  console.log(report.rows);
  console.log('Indexes used', report.statistics.indexes);
} finally {
  await db.close();
}
