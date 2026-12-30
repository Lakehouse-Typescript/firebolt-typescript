import type { SessionContext } from 'datafusion-typescript';
import { MemTable, Parser, type Statement } from 'datafusion-typescript/engine';
import { dialect } from './dialect.js';
import { literal, quote, render, split, tokenize } from './sql.js';
import { FireboltError } from './types.js';

type Expr = ReturnType<Parser['singleExpr']>['expr'];
type Ident = Extract<Expr, { k: 'ident' }>['id'];
type Query = Extract<Statement, { k: 'query' }>['query'];

export interface AggregateIndex {
  name: string;
  table: string;
  expression: string;
  data: MemTable;
  dimensions: Map<string, string>;
  measures: Map<string, string>;
}

const id = (name: Ident) => (name.quote ? name.value : name.value.toLowerCase());
const aggregates = new Set(['sum', 'count', 'avg', 'min', 'max']);
const scalars = new Set([
  'lower',
  'upper',
  'trim',
  'length',
  'substring',
  'concat',
  'coalesce',
  'nullif',
  'abs',
  'ceil',
  'floor',
  'round',
  'date_trunc',
  'to_yyyymm',
  'to_yyyymmdd',
]);

function unsupported(): never {
  throw new FireboltError('INDEX', 'Unsupported expression in aggregating index');
}

// Canonical SQL doubles as the expression identity. Only deterministic expressions
// can be evaluated at write time and reused for a later query.
function print(expr: Expr, table: string, child = (e: Expr): string => print(e, table)): string {
  switch (expr.k) {
    case 'ident':
      return quote(id(expr.id));
    case 'compound':
      if (expr.parts.length !== 2 || id(expr.parts[0]) !== table) return unsupported();
      return quote(id(expr.parts[1]));
    case 'nested':
      return child(expr.expr);
    case 'value': {
      const v = expr.value;
      if (v.k === 'number' && !v.long) return v.text;
      if (v.k === 'string') return literal(v.text);
      if (v.k === 'bool') return String(v.value);
      if (v.k === 'null') return 'NULL';
      return unsupported();
    }
    case 'typed':
      if (
        expr.type.k !== 'plain' ||
        expr.type.tz !== 'none' ||
        expr.type.args.length ||
        expr.value.k !== 'string'
      )
        return unsupported();
      return expr.type.name + ' ' + literal(expr.value.text);
    case 'function': {
      if (
        expr.name.length !== 1 ||
        expr.bare ||
        expr.over ||
        expr.filter ||
        expr.orderBy.length ||
        expr.parameters ||
        expr.subquery ||
        expr.withinGroup.length ||
        expr.limit ||
        expr.separator ||
        expr.clauses.length ||
        expr.nullTreatment
      )
        return unsupported();
      const fn = id(expr.name[0]);
      if (!aggregates.has(fn) && !scalars.has(fn)) return unsupported();
      if (expr.distinct && fn !== 'count') return unsupported();
      if (aggregates.has(fn) && expr.args.length !== 1) return unsupported();
      const args = expr.args.map((arg) => {
        if (arg.name || arg.alias || arg.value.k === 'qualifiedWildcard') return unsupported();
        if (arg.value.k === 'wildcard') return fn === 'count' && !expr.distinct ? '*' : unsupported();
        return child(arg.value);
      });
      return fn + '(' + (expr.distinct ? 'DISTINCT ' : '') + args.join(',') + ')';
    }
    case 'unary':
      return '(' + expr.op + ' ' + child(expr.expr) + ')';
    case 'binary':
      return '(' + child(expr.left) + ' ' + expr.op + ' ' + child(expr.right) + ')';
    case 'is':
      return '(' + child(expr.expr) + (expr.negated ? ' IS NOT ' : ' IS ') + expr.what + ')';
    case 'between':
      return (
        '(' +
        child(expr.expr) +
        (expr.negated ? ' NOT' : '') +
        ' BETWEEN ' +
        child(expr.low) +
        ' AND ' +
        child(expr.high) +
        ')'
      );
    case 'inList':
      return (
        '(' +
        child(expr.expr) +
        (expr.negated ? ' NOT' : '') +
        ' IN (' +
        expr.list.map(child).join(',') +
        '))'
      );
    case 'like':
      if (expr.escape || expr.any) return unsupported();
      return (
        '(' + child(expr.expr) + (expr.negated ? ' NOT ' : ' ') + expr.kind + ' ' + child(expr.pattern) + ')'
      );
    default:
      return unsupported();
  }
}

function aggregate(expr: Expr) {
  if (expr.k === 'function' && aggregates.has(id(expr.name[0]))) return id(expr.name[0]);
  return undefined;
}

export async function buildIndex(
  ctx: SessionContext,
  name: string,
  table: string,
  expression: string,
): Promise<AggregateIndex> {
  const dimensions = new Map<string, string>();
  const measures = new Map<string, string>();
  const entries: string[] = [];
  function add(fields: Map<string, string>, sql: string) {
    if (!fields.has(sql)) fields.set(sql, (fields === dimensions ? 'd' : 'm') + fields.size);
  }
  for (const part of split(tokenize(expression))) {
    if (!part.length) unsupported();
    const { expr, alias } = new Parser(render(part)).singleExpr();
    if (alias) unsupported();
    const sql = print(expr, table);
    entries.push(sql);
    const fn = aggregate(expr);
    add(fn ? measures : dimensions, sql);
    if (fn === 'avg') {
      const argument = sql.slice(4, -1);
      // Averages of unequal-sized groups must be weighted by non-null inputs.
      add(measures, 'count(' + argument + ')');
    }
  }
  if (!measures.has('count(*)')) entries.push('count(*)');
  add(measures, 'count(*)');
  const fields = [...dimensions, ...measures].map(([sql, field]) => sql + ' AS ' + field);
  const group = dimensions.size ? ' GROUP BY ' + [...dimensions.keys()].join(',') : '';
  const frame = await ctx.sql(dialect('SELECT ' + fields.join(',') + ' FROM ' + quote(table) + group));
  const data = new MemTable(frame.schema, [await frame.collect()]);
  return { name, table, expression: entries.join(','), data, dimensions, measures };
}

function merge(index: AggregateIndex, expr: Expr, sql: string, exact: boolean): string {
  const field = index.measures.get(sql);
  if (!field || expr.k !== 'function') return unsupported();
  // An exact group has one stored row, including its final type and nulls.
  if (exact) return field;
  // Counts of distinct values in different groups can overlap.
  if (expr.distinct) return unsupported();
  const fn = aggregate(expr);
  const type = index.data.schema.field(field)!.type;
  if (fn === 'count') return 'CAST(coalesce(sum(' + field + '),0) AS BIGINT)';
  if (fn === 'avg') {
    if (type.kind !== 'Float64') return unsupported();
    const arg = sql.slice(4, -1);
    const count = index.measures.get('count(' + arg + ')');
    // Multiply in the AVG result type. Summing BIGINT first can overflow
    // even when every input and the final average are representable.
    return 'sum(' + field + ' * ' + count + ') / nullif(sum(' + count + '),0)';
  }
  const value = fn + '(' + field + ')';
  if (fn === 'sum' && type.kind === 'Int64') return 'CAST(' + value + ' AS BIGINT)';
  if (fn === 'sum' && 'precision' in type)
    return 'CAST(' + value + ' AS DECIMAL(' + type.precision + ',' + type.scale + '))';
  return value;
}

function rollup(query: Query, index: AggregateIndex): string | undefined {
  const body = query.body;
  if (
    body.k !== 'select' ||
    body.from.length !== 1 ||
    body.from[0].joins.length ||
    body.distinct !== 'none' ||
    body.top ||
    body.into ||
    body.windows.length ||
    body.qualify ||
    body.groupBy === 'all' ||
    body.groupByModifiers.length ||
    body.distributeBy.length ||
    body.unsupported.length ||
    query.unsupported.length ||
    query.ctes.length ||
    query.pipes.length ||
    query.limitBy.length ||
    query.fetch ||
    (query.orderBy && 'all' in query.orderBy)
  )
    return;
  const source = body.from[0].relation;
  if (
    source.k !== 'table' ||
    source.args ||
    source.alias?.columns.length ||
    source.ordinality ||
    source.sample ||
    source.partitioned ||
    source.name.length > 2 ||
    (source.name.length === 2 && id(source.name[0]) !== 'public') ||
    id(source.name.at(-1)!) !== index.table
  )
    return;
  const qualifier = source.alias ? id(source.alias.name) : index.table;
  const groups = body.groupBy.map((expr) => {
    if (expr.k === 'value' && expr.value.k === 'number') {
      const item = body.items[Number(expr.value.text) - 1];
      if (item?.k !== 'expr') return unsupported();
      expr = item.expr;
    }
    return index.dimensions.get(print(expr, qualifier)) ?? unsupported();
  });
  const exact = groups.length > 0 && new Set(groups).size === index.dimensions.size;
  let usedMeasure = false;
  const translate = (expr: Expr, measures: boolean): string => {
    const sql = print(expr, qualifier);
    const field = index.dimensions.get(sql);
    if (field) return field;
    if (aggregate(expr)) {
      if (!measures) return unsupported();
      usedMeasure = true;
      return merge(index, expr, sql, exact);
    }
    if (expr.k === 'ident' || expr.k === 'compound') return unsupported();
    return print(expr, qualifier, (child) => translate(child, measures));
  };
  const aliases = new Set<string>();
  const projection = body.items.map((item) => {
    if (item.k !== 'expr' || item.aliases) return unsupported();
    const e = item.expr;
    const label = item.alias
      ? id(item.alias)
      : e.k === 'ident'
        ? id(e.id)
        : e.k === 'compound'
          ? id(e.parts.at(-1)!)
          : print(e, qualifier);
    if (aliases.has(label)) return unsupported();
    aliases.add(label);
    return translate(e, true) + ' AS ' + quote(label);
  });
  if (!usedMeasure && !groups.length) return;
  let sql = 'SELECT ' + projection.join(',') + ' FROM ' + quote('@' + index.name);
  if (body.where) sql += ' WHERE ' + translate(body.where, false);
  if (exact) {
    // Each stored row already represents a complete group. HAVING filters those
    // rows directly, even when the projection omits a grouping key.
    if (body.having) sql += (body.where ? ' AND ' : ' WHERE ') + translate(body.having, true);
  } else {
    if (groups.length) sql += ' GROUP BY ' + groups.join(',');
    if (body.having) sql += ' HAVING ' + translate(body.having, true);
  }
  if (query.orderBy) {
    const order = query.orderBy.map(({ expr, asc, nullsFirst, fill }) => {
      if (fill) return unsupported();
      const value =
        expr.k === 'ident' && aliases.has(id(expr.id)) ? quote(id(expr.id)) : translate(expr, true);
      return (
        value +
        (asc === null ? '' : asc ? ' ASC' : ' DESC') +
        (nullsFirst === null ? '' : nullsFirst ? ' NULLS FIRST' : ' NULLS LAST')
      );
    });
    sql += ' ORDER BY ' + order.join(',');
  }
  if (query.limit) sql += ' LIMIT ' + translate(query.limit, false);
  if (query.offset) sql += ' OFFSET ' + translate(query.offset, false);
  return sql;
}

export function rewrite(
  sql: string,
  indexes: Iterable<AggregateIndex>,
): { sql: string; index: string } | undefined {
  let statements: Statement[];
  try {
    statements = new Parser(sql).statements();
  } catch {
    // Dialect translation and SQL diagnostics belong to the ordinary query path.
    return;
  }
  if (statements.length !== 1 || statements[0].k !== 'query') return;
  for (const index of indexes) {
    try {
      const result = rollup(statements[0].query, index);
      if (result) return { sql: result, index: index.name };
    } catch (error) {
      if (!(error instanceof FireboltError)) throw error;
    }
  }
  return;
}
