import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { type SessionContext } from 'datafusion-typescript';
import { Cursor, quote, render, split, type Token } from './sql.js';
import { fail } from './types.js';

function options(ts: Token[]) {
  const values = new Map<string, string>();
  for (const entry of split(ts)) {
    const c = new Cursor(entry);
    const key = c.next().key;
    if (!c.eat('=>')) c.expect('=');
    const val = c.next().value;
    if (values.has(key)) fail('SYNTAX', 'Repeated option ' + key);
    values.set(key, val);
    c.end();
  }
  return values;
}

async function register(ctx: SessionContext, kind: string, path: string, args: Map<string, string>) {
  const name = 'fb_file_' + randomUUID().replaceAll('-', '');
  if (path.startsWith('file:')) path = fileURLToPath(path);
  if (!path || /^\w+:\/\//.test(path)) fail('IO', 'Expected a local file path');
  function option(key: string) {
    const v = args.get(key);
    args.delete(key);
    return v;
  }
  const header = option('HEADER') ?? option('HAS_HEADER') ?? 'true';
  if (!/^(true|false|0|1)$/i.test(header)) fail('SYNTAX', 'Invalid HEADER option');
  const delimiter = option('DELIMITER') ?? option('FIELD_DELIMITER') ?? (kind === 'TSV' ? '\t' : ',');
  if (delimiter.length !== 1) fail('SYNTAX', 'Expected a single-character delimiter');
  if (args.size) fail('UNSUPPORTED', 'Unknown file option ' + args.keys().next().value);
  switch (kind) {
    case 'CSV':
    case 'TSV':
      await ctx.registerCsv(name, path, {
        header: /^(true|1)$/i.test(header),
        delimiter,
        newlinesInValues: true,
      });
      break;
    case 'JSON':
    case 'JSONL':
    case 'JSON_LINES':
    case 'NDJSON':
      await ctx.registerJson(name, path);
      break;
    case 'PARQUET':
      await ctx.registerParquet(name, path);
      break;
    case 'AVRO':
      await ctx.registerAvro(name, path);
      break;
    default:
      fail('UNSUPPORTED', 'Unknown file type ' + kind);
  }
  return name;
}

export async function files(ctx: SessionContext, ts: Token[], allow: boolean): Promise<string> {
  const c = new Cursor(ts);
  let sql = '';
  while (!c.done) {
    const t = c.next();
    if (!/^READ_(CSV|TSV|JSON|PARQUET|AVRO)$/.test(t.key) || c.key !== '(') {
      sql += t.raw + ' ';
      continue;
    }
    if (!allow) fail('ACCESS', 'Local files are enabled only for embedded queries');
    const inner = new Cursor(c.group());
    let path: string | undefined;
    if (inner.rest[0]?.kind === 'string') {
      path = inner.next().value;
      if (!inner.done) inner.expect(',');
    }
    const args = inner.done ? new Map<string, string>() : options(inner.rest);
    path ??= args.get('URL');
    args.delete('URL');
    if (!path) fail('SYNTAX', 'Expected a file URL');
    sql += quote(await register(ctx, t.key.slice(5), path, args)) + ' ';
  }
  return sql.trim();
}

export async function copy(ctx: SessionContext, c: Cursor, database: string, allow: boolean) {
  if (!allow) fail('ACCESS', 'Local files are enabled only for embedded queries');
  c.expect('COPY', 'INTO');
  const table = c.table(database);
  const columns = c.key === '(' ? '(' + render(c.group()) + ')' : '';
  c.expect('FROM');
  const path = c.next();
  if (path.kind !== 'string') fail('SYNTAX', 'Expected a file path');
  const args = c.eat('WITH') ? options(c.group()) : new Map<string, string>();
  c.end();
  const kind = (args.get('TYPE') ?? path.value.split('.').at(-1)!).toUpperCase();
  args.delete('TYPE');
  const name = await register(ctx, kind, path.value, args);
  return { table, sql: 'INSERT INTO ' + quote(table) + columns + ' SELECT * FROM ' + quote(name) };
}
