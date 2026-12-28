import { Firebolt, startHttpServer } from 'firebolt-typescript';

const db = await Firebolt.open();
try {
  await db.query('CREATE TABLE inventory (sku TEXT, units INT) PRIMARY INDEX sku');
  await db.query('INSERT INTO inventory VALUES (?, ?)', ['tea', 42]);
  const server = await startHttpServer(db);
  try {
    const url = new URL(server.url);
    url.searchParams.set('output_format', 'JSON_Compact');
    url.searchParams.set('query_parameters', JSON.stringify([{ name: '$1', value: 'tea' }]));
    const response = await fetch(url, {
      method: 'POST',
      body: 'SELECT sku, units FROM inventory WHERE sku=$1',
    });
    if (!response.ok) throw new Error(await response.text());
    console.log((await response.json()).data);
  } finally {
    await server.close();
  }
} finally {
  await db.close();
}
