import { DataFrame, DataType, SessionContext, type Row } from 'datafusion-typescript';
import { castVector, vectorValues } from 'datafusion-typescript/arrow';
import { Engine, ViewTable, signature } from 'datafusion-typescript/engine';
import { type Catalog, type Database, typeName } from './catalog.js';
import { registerFunctions, dialect } from './dialect.js';
import { information } from './information.js';
import { provider } from './storage.js';
import { rewrite } from './aggregate.js';
import { files } from './files.js';
import { fail, result, safeValue, type QueryStatistics, type QueryResult } from './types.js';
import { identifier, matching, quote, render, split, tokenize, type Token } from './sql.js';

export function context(database: string) {
  const ctx = new SessionContext({
    settings: {
      'catalog.default_catalog': database,
      'catalog.default_schema': 'public',
      'catalog.information_schema': false,
      'execution.time_zone': '+00:00',
    },
  });
  registerFunctions(ctx, database);
  // Planning can coerce an expression more than once. Keep INT distinguishable
  // from BIGINT until execution so only BIGINT sums widen to NUMERIC(38,0).
  const aggregate = ctx.state.functions.aggregate;
  const sum = aggregate.get('sum')!;
  const narrow = (types: readonly DataType[]) =>
    types.length === 1 && ['Int8', 'Int16', 'Int32'].includes(types[0].kind);
  aggregate.add({
    ...sum,
    signature: signature.signature(signature.sig.userDefined),
    coerceTypes(types) {
      if (narrow(types)) return [types[0]];
      if (types.length === 1 && types[0].kind === 'Int64') return [DataType.Decimal128(28, 0)];
      return signature.coerceArguments(sum, types);
    },
    returnType: (types) => (narrow(types) ? DataType.Int64 : sum.returnType(types)),
    create(args) {
      const acc = sum.create(args);
      if (!narrow(args.argTypes)) return acc;
      // Partial states are already BIGINT. Only incoming and outgoing rows need widening.
      const update = acc.update.bind(acc);
      const retract = acc.retract?.bind(acc);
      acc.update = ([v], groups, n) => update([castVector(v, DataType.Int64)], groups, n);
      if (retract) acc.retract = ([v], groups, n) => retract([castVector(v, DataType.Int64)], groups, n);
      return acc;
    },
  });

  return ctx;
}

export async function readFrame(
  ctx: SessionContext,
  sql: string,
  signal: AbortSignal,
  renamed?: Map<string, string | number>,
) {
  const decimal = ctx.get('sql_parser.parse_float_as_decimal');
  if (tokenize(sql).some((t) => t.key === 'NUMERIC' || t.key === 'DECIMAL'))
    ctx.set('sql_parser.parse_float_as_decimal', true);
  try {
    const engine = new Engine(ctx.state);
    const statement = engine.parseOne(dialect(sql));
    if (statement.k !== 'query' && !(statement.k === 'explain' && statement.statement.k === 'query'))
      fail('SYNTAX', 'Expected a query');
    let plan;
    try {
      plan = await ctx.state.plan(statement);
    } catch (e) {
      if (
        !renamed ||
        statement.k !== 'query' ||
        statement.query.body.k !== 'select' ||
        !(e instanceof Error) ||
        !e.message.includes('unique expression names')
      )
        throw e;
      // Give repeated projections private slots. Restore their names in result order.
      const items = statement.query.body.items;
      const used = new Map<string, number>();
      for (const [i, item] of items.entries()) {
        if (item.k !== 'expr') continue;
        const alias = item.alias
          ? item.alias.quote
            ? item.alias.value
            : item.alias.value.toLowerCase()
          : undefined;
        const key =
          alias ??
          (item.expr.k === 'ident'
            ? item.expr.id.quote
              ? item.expr.id.value
              : item.expr.id.value.toLowerCase()
            : JSON.stringify(item.expr, (_key, v) => (v?.k === 'cast' ? v.expr : v)));
        if (used.has(key)) {
          let name = '__fb_repeat_' + i;
          while (items.some((it) => it.k === 'expr' && it.alias?.value === name)) name += '_';
          renamed.set(name, alias ?? used.get(key)!);
          Object.assign(item, { alias: { value: name, quote: '"' } });
        } else used.set(key, i);
      }
      if (!renamed.size) throw e;
      plan = await ctx.state.plan(statement);
    }
    if (['ddl', 'dml', 'copy', 'statement'].includes(plan.kind))
      fail('UNSUPPORTED', 'Expected a read-only plan');
    return new DataFrame<Row>({ engine, signal }, plan);
  } finally {
    ctx.set('sql_parser.parse_float_as_decimal', decimal ?? 'false');
  }
}

export async function populate(
  ctx: SessionContext,
  catalog: Catalog,
  database: string,
  stats: QueryStatistics,
  signal: AbortSignal,
) {
  const db = catalog.get(database) ?? fail('CATALOG', 'Unknown database ' + database);
  ctx.state.catalog(database).registerSchema!('information_schema', information(catalog, database));
  for (const t of db.tables.values()) ctx.register(quote(t.name), provider(t, stats));
  for (const view of db.views.values()) {
    const f = await readFrame(ctx, view.sql, signal);
    ctx.register(quote(view.name), new ViewTable(f.plan, view.sql));
  }
}

function items(ts: Token[]) {
  if (ts[0]?.key !== 'SELECT') return [];
  let end = 1;
  for (; end < ts.length; end++) {
    if (
      ['FROM', 'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT', 'OFFSET', 'UNION', 'QUALIFY'].includes(
        ts[end].key,
      )
    )
      break;
    if (['(', '['].includes(ts[end].key)) end = matching(ts, end);
  }
  return split(ts.slice(['DISTINCT', 'ALL'].includes(ts[1]?.key) ? 2 : 1, end));
}

function label(tokens: Token[], name: string): string {
  if (!tokens.length || tokens.at(-2)?.key === 'AS') return name;
  if (['CAST', 'GENERATE_SERIES'].includes(tokens[0]?.key) && tokens.at(-1)?.key === ')') return '?column?';
  if (tokens.length === 1 && tokens[0].key === 'NULL') return '?column?';
  if (tokens[1]?.key === '(' && tokens[0].kind === 'word' && tokens.at(-1)?.key === ')')
    return identifier(tokens[0]);
  if (tokens.length === 1 && ['string', 'number'].includes(tokens[0].kind)) return '?column?';
  if (tokens[0]?.key === '[' && tokens.at(-1)?.key === ']') return 'array';
  if (/^((U?Int|Float)\d+|Boolean|Utf8|Date32|Timestamp\w*|Decimal\d+)\(/.test(name)) return '?column?';
  return name;
}

export async function* selectBatches(
  ctx: SessionContext,
  db: Database,
  ts: Token[],
  signal: AbortSignal,
  allowFiles: boolean,
  stats: QueryStatistics,
  command = 'SELECT',
  maxRows?: number,
): AsyncGenerator<QueryResult> {
  const out = result(command);
  out.statistics = stats;
  let sql = await files(ctx, ts, allowFiles);
  if (db.indexes.size) {
    const explain = ts[0]?.key === 'EXPLAIN';
    const match = rewrite(explain ? render(ts.slice(1)) : sql, db.indexes.values());
    if (match) {
      const index = db.indexes.get(match.index)!;
      const name = '@' + index.name;
      if (!db.tables.has(name) && !db.views.has(name)) {
        ctx.register(quote(name), index.data);
        sql = (explain ? 'EXPLAIN ' : '') + match.sql;
        stats.indexes.push(index.name);
        if (!explain) stats.rowsRead = index.data.partitions.flat().reduce((n, b) => n + b.numRows, 0);
      }
    }
  }
  const renamed = new Map<string, string | number>();
  const frame = await readFrame(ctx, sql, signal, renamed);
  const expressions = items(ts);
  const names = new Set<string>();
  out.columns = frame.schema.fields.map((f, i) => {
    const tokens = expressions.length === frame.schema.fields.length ? expressions[i] : [];
    const prior = renamed.get(f.name);
    const original = typeof prior === 'number' ? frame.schema.fields[prior].name : (prior ?? f.name);
    const base = label(tokens, original);
    let name = base,
      seq = 2;
    while (names.has(name)) name = base + '_' + seq++;
    names.add(name);
    let type = typeName(f.type);
    if (
      type === 'bigint' &&
      tokens[0]?.kind === 'number' &&
      Number(tokens[0].raw) <= 2147483647 &&
      (tokens.length === 1 || tokens.length === 2 || tokens[1].key === 'AS') &&
      tokens[1]?.key !== '::'
    )
      type = 'int';
    return { name, type, nullable: f.nullable };
  });
  let emitted = false;
  // EXPLAIN must stay at the root of the logical plan. Apply its limit while reading.
  const limited = maxRows === undefined || command === 'EXPLAIN' ? frame : frame.limit(maxRows);
  let remaining = maxRows ?? Infinity;
  for await (const batch of limited.batches({ signal })) {
    if (!remaining) break;
    if (!batch.numRows) continue;
    const rows: Row[] = [];
    emitted = true;
    const values = batch.columns.map((v) => vectorValues(v, { integers: 'bigint', dates: 'string' }));
    for (let i = 0; i < Math.min(batch.numRows, remaining); i++) {
      rows.push(
        Object.fromEntries(
          out.columns.map(({ name, type }, j) => {
            const raw = values[j][i];
            const v = type === 'numeric(38, 0)' && typeof raw === 'string' ? BigInt(raw) : raw;
            return [
              name,
              typeof v === 'string' && type.startsWith('timestamp')
                ? v.replace('T', ' ').replace(/Z$/, '+00')
                : safeValue(v),
            ];
          }),
        ),
      );
    }
    remaining -= rows.length;
    yield { ...out, rows, statistics: { ...stats, indexes: [...stats.indexes] } };
  }
  if (!emitted) yield out;
}

export function requireViewQuery(ts: Token[]) {
  if (ts.some((t) => /^READ_/.test(t.key)))
    fail('UNSUPPORTED', 'Use COPY INTO a local table before creating a view over files');
  return render(ts);
}

export async function validateViews(ctx: SessionContext, db: Database, signal: AbortSignal) {
  for (const name of db.views.keys()) ctx.deregister(quote(name));
  // A replacement can refer to a view created later. Save a dependency order for subsequent queries.
  const waiting = new Map(db.views);
  db.views.clear();
  while (waiting.size) {
    const before = waiting.size;
    let missing: unknown;
    for (const [name, view] of waiting) {
      try {
        const f = await readFrame(ctx, view.sql, signal);
        ctx.register(quote(name), new ViewTable(f.plan, view.sql));
        db.views.set(name, { ...view, schema: f.schema });
        waiting.delete(name);
      } catch (e) {
        if (!(e instanceof Error) || !e.message.includes('not found')) throw e;
        missing = e;
      }
    }
    if (waiting.size === before) throw missing;
  }
}
