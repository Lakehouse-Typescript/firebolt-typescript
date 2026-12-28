import { DataFrame, type SessionContext } from 'datafusion-typescript';
import { Engine, type MemTable } from 'datafusion-typescript/engine';
import { buildIndex } from './aggregate.js';
import {
  column,
  copyData,
  createData,
  defaultExpression,
  engineType,
  definition,
  exists,
  tableOf,
  type Catalog,
  type Database,
  type Definition,
  type Table,
} from './catalog.js';
import { dialect } from './dialect.js';
import { files, copy } from './files.js';
import { show } from './information.js';
import { context, populate, readFrame, requireViewQuery, selectBatches, validateViews } from './query.js';
import { Cursor, identifier, quote, render, split, tokenize, type Token } from './sql.js';
import { organize } from './storage.js';
import { fail, result, type QueryResult } from './types.js';

async function replace(ctx: SessionContext, db: Database, def: Definition, data: MemTable) {
  const table = await organize(ctx, def, data, db.secondary.values());
  db.tables.set(def.name, table);
  ctx.register(quote(def.name), table.data);
  for (const i of db.indexes.values()) {
    if (i.table === def.name) db.indexes.set(i.name, await buildIndex(ctx, i.name, i.table, i.expression));
  }
}

async function mutate(ctx: SessionContext, sql: string, signal: AbortSignal): Promise<number> {
  const engine = new Engine(ctx.state);
  const stmt = engine.parseOne(dialect(sql));
  if (!['insert', 'delete', 'update'].includes(stmt.k)) fail('SYNTAX', 'Expected a data change');
  const plan = await ctx.state.plan(stmt);
  if (plan.kind !== 'dml') fail('UNSUPPORTED', 'Expected INSERT, UPDATE or DELETE');
  const frame = new DataFrame({ engine, signal }, plan);
  const row = await frame.first({ signal });
  return Number(row?.count ?? 0);
}

function withDefaults(c: Cursor, table: Table) {
  const prefix = render(c.tokens.slice(0, c.pos));
  const cols =
    c.key === '('
      ? split(c.group()).map((col) => {
          if (col.length !== 1) fail('SYNTAX', 'Expected one column name per insert field');
          return identifier(col[0]);
        })
      : table.data.schema.names();
  if (new Set(cols).size !== cols.length) fail('SYNTAX', 'Duplicate insert column');
  const defaults = cols.map((name) => {
    const i = table.data.schema.indexOf(name);
    if (i < 0) fail('CATALOG', 'Unknown column ' + name);
    return defaultExpression(table, i) ?? 'NULL';
  });
  const rows: string[] = [];
  if (c.eat('DEFAULT', 'VALUES')) rows.push(defaults.join(', '));
  else {
    c.expect('VALUES');
    do {
      const fields = split(c.group());
      if (fields.length !== cols.length) fail('DATA', 'Value count does not match the insert columns');
      rows.push(
        fields.map((f, i) => (f.length === 1 && f[0].key === 'DEFAULT' ? defaults[i] : render(f))).join(', '),
      );
    } while (c.eat(','));
  }
  c.end();
  return prefix + ' (' + cols.map(quote).join(', ') + ') VALUES ' + rows.map((r) => '(' + r + ')').join(', ');
}

async function change(
  ctx: SessionContext,
  db: Database,
  database: string,
  c: Cursor,
  allowFiles: boolean,
  signal: AbortSignal,
) {
  const command = c.key;
  let table: string, sql: string;
  if (command === 'COPY') {
    ({ table, sql } = await copy(ctx, c, database, allowFiles));
  } else {
    c.next();
    if (command === 'INSERT') c.expect('INTO');
    if (command === 'DELETE') c.expect('FROM');
    table = c.table(database);
    sql =
      command === 'INSERT' && c.rest.some((t) => t.key === 'DEFAULT')
        ? withDefaults(c, tableOf(db, table))
        : await files(ctx, c.tokens, allowFiles);
  }
  const old = tableOf(db, table),
    data = copyData(old.data);
  if (data.schema.fields.some((f) => 'precision' in f.type))
    ctx.set('sql_parser.parse_float_as_decimal', true);
  ctx.register(quote(table), data);
  const count = await mutate(ctx, sql, signal);
  if (count) await replace(ctx, db, old, data);
  return result(command, count);
}

async function create(
  ctx: SessionContext,
  db: Database,
  database: string,
  c: Cursor,
  allowFiles: boolean,
  signal: AbortSignal,
) {
  const orReplace = c.eat('OR', 'REPLACE');
  const dimension = c.eat('DIMENSION'),
    fact = !dimension && c.eat('FACT'),
    agg = !dimension && !fact && c.eat('AGGREGATING');
  const kind = c.next().key;
  if (((dimension || fact) && kind !== 'TABLE') || (agg && kind !== 'INDEX'))
    fail('SYNTAX', 'Invalid CREATE command');
  if (!['TABLE', 'VIEW', 'INDEX'].includes(kind) || (orReplace && kind !== 'VIEW'))
    fail('UNSUPPORTED', 'Unsupported CREATE ' + kind);
  const skip = c.eat('IF', 'NOT', 'EXISTS');
  const name = c.table(database),
    out = result('CREATE ' + kind);
  if (exists(db, name) && !(orReplace && db.views.has(name))) {
    if (skip) return out;
    fail('CATALOG', 'Object ' + name + ' already exists');
  }
  if (kind === 'TABLE') {
    const def = definition(c, name, dimension ? 'DIMENSION' : 'FACT');
    let source: string | undefined;
    if (c.eat('AS')) {
      source = await files(ctx, c.rest, allowFiles);
      const frame = await readFrame(ctx, source, signal);
      if (!def.columns.length)
        def.columns = frame.schema.fields.map((f) => quote(f.name) + ' ' + engineType(f.type));
      source = dialect(source);
    } else c.end();
    const data = await createData(ctx, def);
    if (source)
      out.affectedRows = Number(
        (await ctx.sql('INSERT INTO ' + quote(name) + ' ' + source).first({ signal }))?.count ?? 0,
      );
    await replace(ctx, db, def, data);
  } else if (kind === 'VIEW') {
    c.expect('AS');
    const sql = requireViewQuery(c.rest);
    const f = await readFrame(ctx, sql, signal);
    db.views.set(name, { name, sql, schema: f.schema });
    await validateViews(ctx, db, signal);
  } else {
    c.expect('ON');
    const table = c.table(database);
    const base = tableOf(db, table);
    if (agg) {
      const expression = render(c.group());
      c.end();
      db.indexes.set(name, await buildIndex(ctx, name, table, expression));
    } else {
      c.expect('USING');
      const method = c.next().key;
      if (method !== 'INVERTED_INDEX' && method !== 'SKIP_INDEX')
        fail('UNSUPPORTED', 'Unsupported index method ' + method);
      const expr = new Cursor(c.group());
      const key = expr.id();
      expr.end();
      c.end();
      const field = base.data.schema.field(key) ?? fail('CATALOG', 'Unknown column ' + key);
      if (!/^(U?Int|Float|Utf8|LargeUtf8|Boolean|Date32)/.test(field.type.kind))
        fail('TYPE', 'Expected a scalar index key');
      if ([...db.secondary.values()].some((i) => i.table === table && i.column === key))
        fail('CATALOG', 'Column already indexed');
      db.secondary.set(name, { name, table, method, column: key });
      await replace(ctx, db, base, base.data);
    }
  }
  return out;
}

async function drop(ctx: SessionContext, db: Database, database: string, c: Cursor, signal: AbortSignal) {
  c.eat('AGGREGATING');
  const kind = c.next().key;
  const skip = c.eat('IF', 'EXISTS'),
    name = c.table(database);
  c.end();
  if (kind === 'INDEX') {
    const index = db.secondary.get(name);
    if (index) {
      db.secondary.delete(name);
      const base = tableOf(db, index.table);
      await replace(ctx, db, base, base.data);
    } else if (!db.indexes.delete(name) && !skip) fail('CATALOG', 'Unknown index ' + name);
  } else if (kind === 'TABLE' || kind === 'VIEW') {
    if (kind === 'TABLE' && [...db.indexes.values(), ...db.secondary.values()].some((i) => i.table === name))
      fail('CATALOG', 'Drop the indexes on ' + name + ' first');
    const map = kind === 'TABLE' ? db.tables : db.views;
    if (!map.delete(name)) {
      if (!skip) fail('CATALOG', 'Unknown ' + kind + ' ' + name);
      return result('DROP ' + kind);
    }
    ctx.deregister(quote(name));
    await validateViews(ctx, db, signal);
  } else fail('UNSUPPORTED', 'Unsupported DROP ' + kind);
  return result('DROP ' + kind);
}

async function alter(ctx: SessionContext, db: Database, database: string, c: Cursor, signal: AbortSignal) {
  c.expect('TABLE');
  const name = c.table(database),
    old = tableOf(db, name);
  const def = { ...old, columns: [...old.columns] };
  const source = old.data.schema.names(),
    target = [...source];
  const rename = c.eat('RENAME');
  if (rename && c.eat('TO')) {
    def.name = c.id();
    c.end();
    if (exists(db, def.name)) fail('CATALOG', 'Object already exists ' + def.name);
    db.tables.delete(name);
    for (const m of [db.indexes, db.secondary] as const) {
      for (const i of m.values())
        if (i.table === name) {
          if ('expression' in i) db.indexes.set(i.name, { ...i, table: def.name });
          else db.secondary.set(i.name, { ...i, table: def.name });
        }
    }
    ctx.deregister(quote(name));
    await replace(ctx, db, def, old.data);
  } else {
    if (c.eat('ADD')) {
      c.eat('COLUMN');
      def.columns.push(column(c.rest));
    } else {
      if (!rename) c.expect('DROP');
      c.eat('COLUMN');
      const col = c.id(),
        idx = source.indexOf(col);
      if (idx < 0) fail('CATALOG', 'Unknown column ' + col);
      if (
        old.primary.includes(col) ||
        [...db.secondary.values()].some((i) => i.table === name && i.column === col)
      )
        fail('CATALOG', 'Column is indexed');
      if (rename) {
        c.expect('TO');
        target[idx] = c.id();
        def.columns[idx] = quote(target[idx]) + def.columns[idx].slice(quote(col).length);
      } else {
        def.columns.splice(idx, 1);
        source.splice(idx, 1);
        target.splice(idx, 1);
      }
      c.end();
    }
    let tmp = '__old';
    while (exists(db, tmp)) tmp += '_';
    ctx.deregister(quote(name));
    ctx.register(quote(tmp), old.data);
    const data = await createData(ctx, def);
    if (old.count)
      await mutate(
        ctx,
        'INSERT INTO ' +
          quote(name) +
          ' (' +
          target.map(quote).join(',') +
          ') SELECT ' +
          source.map(quote).join(',') +
          ' FROM ' +
          quote(tmp),
        signal,
      );
    ctx.deregister(quote(tmp));
    await replace(ctx, db, def, data);
  }
  await validateViews(ctx, db, signal);
  return result('ALTER TABLE');
}

export const reads = new Set(['SELECT', 'WITH', 'VALUES', 'EXPLAIN', 'SHOW', 'DESC', 'DESCRIBE', 'TABLE']);
export async function* readBatches(
  catalog: Catalog,
  database: string,
  ts: Token[],
  allowFiles: boolean,
  signal: AbortSignal,
  maxRows?: number,
): AsyncGenerator<QueryResult> {
  const c = new Cursor(ts),
    db = catalog.get(database) ?? fail('CATALOG', 'Unknown database ' + database);
  await using ctx = context(database);
  const stats = result('').statistics;
  await populate(ctx, catalog, database, stats, signal);
  if (['SHOW', 'DESC', 'DESCRIBE'].includes(c.key)) {
    const sql = show(c, database);
    yield* selectBatches(ctx, db, tokenize(sql), signal, false, stats, 'SHOW', maxRows);
  } else
    yield* selectBatches(
      ctx,
      db,
      ts,
      signal,
      allowFiles,
      stats,
      c.key === 'EXPLAIN' ? 'EXPLAIN' : 'SELECT',
      maxRows,
    );
}

export async function execute(
  catalog: Catalog,
  database: string,
  ts: Token[],
  allowFiles: boolean,
  signal: AbortSignal,
  maxRows?: number,
): Promise<QueryResult> {
  const c = new Cursor(ts);
  if (reads.has(c.key)) {
    let combined: QueryResult | undefined;
    for await (const batch of readBatches(catalog, database, ts, allowFiles, signal, maxRows)) {
      if (!combined) combined = batch;
      else {
        for (const row of batch.rows) combined.rows.push(row);
        combined.statistics = batch.statistics;
      }
    }
    return combined!;
  }
  const db = catalog.get(database) ?? fail('CATALOG', 'Unknown database ' + database);
  await using ctx = context(database);
  await populate(ctx, catalog, database, result('').statistics, signal);
  if (c.eat('CREATE')) return await create(ctx, db, database, c, allowFiles, signal);
  if (c.eat('DROP')) return await drop(ctx, db, database, c, signal);
  if (c.eat('ALTER')) return await alter(ctx, db, database, c, signal);
  if (c.eat('TRUNCATE')) {
    c.eat('TABLE');
    const old = tableOf(db, c.table(database));
    c.end();
    await replace(ctx, db, old, copyData(old.data, []));
    return result('TRUNCATE', old.count);
  }
  if (['INSERT', 'UPDATE', 'DELETE', 'COPY'].includes(c.key))
    return await change(ctx, db, database, c, allowFiles, signal);
  fail('UNSUPPORTED', 'Unsupported SQL command ' + c.key);
}
