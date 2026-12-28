import {
  defineTable,
  type Condition,
  type RecordBatch,
  type SessionContext,
  type TableProvider,
  type Vector,
} from 'datafusion-typescript';
import { concatBatches, sortIndices, isString, isInteger, isFloat } from 'datafusion-typescript/arrow';
import { exprs, type LogicalExpr, type MemTable } from 'datafusion-typescript/engine';
import { copyData, type Definition, type Secondary, type Table } from './catalog.js';
import { fail, type QueryStatistics } from './types.js';
import { quote } from './sql.js';
import { dialect } from './dialect.js';

type Key = number | bigint | string | boolean;
interface Bounds {
  name: string;
  low?: Key;
  high?: Key;
  nulls: number;
  postings?: Map<Key, number[]>;
}
export interface Granule {
  batch: RecordBatch;
  bounds: Map<string, Bounds>;
}

function compare(a: Key, b: Key): number {
  if (typeof a === 'string' && typeof b === 'string') return Buffer.compare(Buffer.from(a), Buffer.from(b));
  return a < b ? -1 : a > b ? 1 : 0;
}

function comparable(a: Key, b: unknown): b is Key {
  return (
    (typeof a === typeof b ||
      (typeof a === 'bigint' && typeof b === 'number') ||
      (typeof a === 'number' && typeof b === 'bigint')) &&
    !Number.isNaN(b)
  );
}

function bounds(v: Vector, name: string, inverted: boolean): Bounds | undefined {
  if (
    !isString(v.type) &&
    !isInteger(v.type) &&
    !isFloat(v.type) &&
    v.type.kind !== 'Boolean' &&
    v.type.kind !== 'Date32'
  )
    return;
  const b: Bounds = { name, nulls: v.nullCount, postings: inverted ? new Map() : undefined };
  for (let i = 0; i < v.length; i++) {
    const value = v.get(i) as Key | null;
    if (value === null) continue;
    if (Number.isNaN(value)) return;
    if (b.low === undefined || compare(value, b.low) < 0) b.low = value;
    if (b.high === undefined || compare(value, b.high) > 0) b.high = value;
    if (b.postings) {
      const key = normalized(value);
      const list = b.postings.get(key);
      if (list) list.push(i);
      else b.postings.set(key, [i]);
    }
  }
  return b;
}

function dateKey(value: unknown) {
  return value instanceof Date ? value.getTime() / 86400000 : value;
}

function normalized(x: Key) {
  return typeof x === 'bigint' && Number.isSafeInteger(Number(x)) ? Number(x) : x;
}
function possible(b: Bounds, n: number, c: Condition): boolean {
  if (c.op === 'is null') return b.nulls > 0;
  if (c.op === 'is not null') return b.nulls < n;
  const { low, high } = b;
  if (low === undefined || high === undefined) return false;
  const contains = (x: unknown) => !comparable(low, x) || (compare(low, x) <= 0 && compare(high, x) >= 0);
  if (c.op === 'in') return c.values.some(contains);
  if (!('value' in c) || !comparable(low, c.value)) return true;
  const x = c.value;
  switch (c.op) {
    case '=':
      return contains(x);
    case '!=':
      return compare(low, x) !== 0 || compare(high, x) !== 0;
    case '<':
      return compare(low, x) < 0;
    case '<=':
      return compare(low, x) <= 0;
    case '>':
      return compare(high, x) > 0;
    case '>=':
      return compare(high, x) >= 0;
  }
}

// Short IN lists can reach the table as a disjunction. Only combine literal
// equalities on one column. The planner rechecks the original predicate.
function scanFilter(filter: LogicalExpr): LogicalExpr {
  if (filter.kind !== 'binary' || filter.op !== 'OR') return filter;
  let column: exprs.ColumnExpr | undefined;
  const values: LogicalExpr[] = [];
  const stack: LogicalExpr[] = [filter];
  while (stack.length) {
    const e = stack.pop()!;
    if (e.kind !== 'binary') return filter;
    if (e.op === 'OR') {
      stack.push(e.right, e.left);
      continue;
    }
    if (e.op !== '=' || e.left.kind !== 'column' || e.right.kind !== 'literal') return filter;
    if (column && !exprs.sameColumn(column, e.left)) return filter;
    column = e.left;
    values.push(e.right);
  }
  return column ? new exprs.InListExpr(column, values, false) : filter;
}

export function provider(t: Table, stats: QueryStatistics): TableProvider {
  const table = defineTable({
    schema: t.data.schema,
    *scan({ where, limit, signal }) {
      const conditions = where.map((c) =>
        'value' in c
          ? { ...c, value: dateKey(c.value) }
          : 'values' in c
            ? { ...c, values: c.values.map(dateKey) }
            : c,
      );
      let left = limit ?? Infinity;
      blocks: for (const { batch, bounds } of t.granules) {
        signal.throwIfAborted();
        if (left === 0) break;
        let selected: RecordBatch = batch;
        for (const condition of conditions) {
          const b = bounds.get(condition.column);
          if (!b) continue;
          if (!stats.indexes.includes(b.name)) stats.indexes.push(b.name);
          if (!possible(b, batch.numRows, condition)) continue blocks;
          if (
            b.postings &&
            b.low !== undefined &&
            selected === batch &&
            (condition.op === '=' || condition.op === 'in')
          ) {
            const xs = 'value' in condition ? [condition.value] : condition.values;
            const sample = b.low;
            if (xs.every((x) => comparable(sample, x))) {
              const keys = new Set((xs as Key[]).map(normalized));
              const hits = Array.from(keys).flatMap((x) => b.postings!.get(x) ?? []);
              if (!hits.length) continue blocks;
              selected = batch.take(Int32Array.from(hits).sort());
            }
          }
        }
        const count = Math.min(left, selected.numRows);
        stats.rowsRead += count;
        left -= count;
        yield count === selected.numRows ? selected : selected.slice(0, count);
      }
    },
  });
  return {
    schema: table.schema,
    supportsFilters: (filters) => table.supportsFilters!(filters.map(scanFilter)),
    scan: (session, request) => table.scan(session, { ...request, filters: request.filters.map(scanFilter) }),
  };
}

export async function organize(
  ctx: SessionContext,
  def: Definition,
  data: MemTable,
  secondary: Iterable<Secondary>,
): Promise<Table> {
  const sources = data.partitions.flat().filter((b) => b.numRows);
  const count = sources.reduce((n, b) => n + b.numRows, 0);
  const keys = new Map<string, { name: string; inverted: boolean }>();
  for (const col of def.primary) keys.set(col, { name: 'primary_' + def.name, inverted: false });
  const parts = def.partition;
  const partitionColumns = new Set<string>();
  for (const i of secondary)
    if (i.table === def.name) keys.set(i.column, { name: i.name, inverted: i.method === 'INVERTED_INDEX' });
  const granules: Granule[] = [];
  function add(group: RecordBatch) {
    for (let pos = 0; pos < group.numRows; pos += def.granularity) {
      const batch = group.slice(pos, Math.min(group.numRows - pos, def.granularity));
      const ranges = new Map<string, Bounds>();
      for (const [col, spec] of keys) {
        const v = batch.column(col) ?? fail('CATALOG', 'Unknown index column ' + col);
        const b = bounds(v, spec.name, spec.inverted);
        if (b) ranges.set(col, b);
      }
      granules.push({ batch, bounds: ranges });
    }
  }
  if (parts.length || def.primary.length) {
    const all = concatBatches(data.schema, sources);
    let partitions: readonly Vector[] = [];
    if (parts.length) {
      // Evaluate partition expressions once per row, before sorting by the primary key.
      ctx.register(quote(def.name), data);
      const expressions = parts.map((p, i) => p + ' AS p' + i).join(', ');
      const f = await ctx.sql(dialect('SELECT ' + expressions + ' FROM ' + quote(def.name)));
      if (f.plan.kind !== 'projection' || f.plan.input.kind !== 'tableScan')
        fail('SYNTAX', 'Partition keys must be scalar expressions');
      // Store bounds on the source columns so plain date filters can skip derived partitions.
      for (const { name } of exprs.columnsOf(f.plan.exprs)) {
        partitionColumns.add(name);
        if (!keys.has(name)) keys.set(name, { name: 'partition_' + def.name, inverted: false });
      }
      const projected = concatBatches(f.schema, await f.collect());
      if (projected.numRows !== count) fail('SYNTAX', 'Expected one partition key per row');
      partitions = projected.columns;
    }
    const values = [
      ...partitions,
      ...def.primary.map((k) => all.column(k) ?? fail('CATALOG', 'Unknown primary index column ' + k)),
    ];
    const order = sortIndices(
      values.map((v) => ({ values: v, descending: false, nullsFirst: false })),
      count,
    );
    const sorted = all.take(order);
    let first = 0;
    for (let i = 1; i <= count; i++) {
      if (i === count || partitions.some((v) => !Object.is(v.get(order[i - 1]), v.get(order[i])))) {
        add(sorted.slice(first, i - first));
        first = i;
      }
    }
    data = copyData(
      data,
      granules.map((g) => g.batch),
    );
  } else for (const b of sources) add(b);
  return {
    ...def,
    data,
    granules,
    partitionColumns,
    count,
    bytes: granules.reduce((n, g) => n + g.batch.byteSize(), 0),
  };
}
