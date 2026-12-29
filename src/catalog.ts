import { type DataType, type Schema, type RecordBatch, type SessionContext } from 'datafusion-typescript';
import { MemTable } from 'datafusion-typescript/engine';
import { type AggregateIndex } from './aggregate.js';
import { type Granule } from './storage.js';
import { fail } from './types.js';
import { Cursor, identifier, matching, quote, render, split, tokenize, type Token } from './sql.js';

export interface Definition {
  name: string;
  kind: 'FACT' | 'DIMENSION';
  columns: string[];
  primary: string[];
  partition: string[];
  granularity: number;
}

export interface Table extends Definition {
  data: MemTable;
  granules: Granule[];
  partitionColumns: Set<string>;
  count: number;
  bytes: number;
}

export interface View {
  name: string;
  sql: string;
  schema: Schema;
}
export interface Secondary {
  name: string;
  table: string;
  method: 'INVERTED_INDEX' | 'SKIP_INDEX';
  column: string;
}
export interface Database {
  tables: Map<string, Table>;
  views: Map<string, View>;
  indexes: Map<string, AggregateIndex>;
  secondary: Map<string, Secondary>;
}

export type Catalog = Map<string, Database>;

export function emptyDatabase(): Database {
  return { tables: new Map(), views: new Map(), indexes: new Map(), secondary: new Map() };
}

export function draft(db: Database): Database {
  return {
    tables: new Map(db.tables),
    views: new Map(db.views),
    indexes: new Map(db.indexes),
    secondary: new Map(db.secondary),
  };
}

export function tableOf(db: Database, name: string) {
  return db.tables.get(name) ?? fail('CATALOG', 'Unknown table ' + name);
}
export function exists(db: Database, name: string) {
  return db.tables.has(name) || db.views.has(name) || db.indexes.has(name) || db.secondary.has(name);
}

export function typeName(t: DataType): string {
  switch (t.kind) {
    case 'Struct':
      return 'struct(' + t.fields.map((f) => quote(f.name) + ' ' + typeName(f.type)).join(', ') + ')';
    case 'List':
    case 'FixedSizeList':
    case 'LargeList':
    case 'ListView':
    case 'LargeListView':
      return 'array(' + typeName(t.item.type) + ')';
    case 'Int8':
    case 'Int16':
    case 'Int32':
    case 'UInt8':
    case 'UInt16':
      return 'int';
    case 'Int64':
    case 'UInt32':
      return 'bigint';
    case 'UInt64':
      // Match widened integer sums so the full unsigned range survives a signed SQL schema.
      return 'numeric(38, 0)';
    case 'Date32':
    case 'Date64':
      return 'date';
    case 'Timestamp':
      return t.tz ? 'timestamptz' : 'timestamp';
    case 'Float16':
    case 'Float32':
      return 'real';
    case 'Float64':
      return 'double precision';
    case 'Decimal32':
    case 'Decimal64':
    case 'Decimal128':
    case 'Decimal256':
      return 'numeric(' + t.precision + ', ' + t.scale + ')';
    case 'Boolean':
      return 'boolean';
    case 'Binary':
    case 'BinaryView':
    case 'FixedSizeBinary':
    case 'LargeBinary':
      return 'bytea';
    case 'Dictionary':
      return typeName(t.value);
    case 'Interval':
      return 'interval';
    default:
      return 'text';
  }
}

export function ddlType(t: DataType): string {
  if (t.kind === 'Struct')
    return 'STRUCT(' + t.fields.map((f) => quote(f.name) + ' ' + ddlType(f.type)).join(', ') + ')';
  if ('item' in t) return 'ARRAY(' + ddlType(t.item.type) + ')';
  return typeName(t)
    .toUpperCase()
    .replace(/\bINT\b/g, 'INTEGER');
}

function columnType(c: Cursor): string {
  let type = baseType(c);
  while (c.eat('[', ']')) type += '[]';
  return type;
}

function baseType(c: Cursor): string {
  const k = c.next().key;
  if (k === 'STRUCT') {
    const fields = split(c.group()).map((field) => {
      const inner = new Cursor(field);
      const name = inner.id();
      const type = columnType(inner);
      inner.end();
      return quote(name) + ' ' + type;
    });
    return 'STRUCT(' + fields.join(', ') + ')';
  }
  if (k === 'ARRAY') {
    const inner = new Cursor(c.group());
    const type = columnType(inner);
    inner.end();
    return type + '[]';
  }
  if (k === 'DECIMAL' || k === 'NUMERIC') {
    if (c.key !== '(') return 'NUMERIC(38,9)';
    const spec = render(c.group()).replaceAll(' ', '');
    const [p, s = 0] = spec.split(',').map(Number);
    if (!/^\d+(,\d+)?$/.test(spec) || p < 1 || p > 38 || s > p)
      fail('TYPE', 'Expected NUMERIC precision 1 to 38 and scale 0 to precision');
    return 'NUMERIC(' + p + ',' + s + ')';
  }
  if (k === 'DOUBLE') {
    c.eat('PRECISION');
    return 'DOUBLE PRECISION';
  }
  if (k === 'TIMESTAMP') {
    if (c.eat('WITH', 'TIME', 'ZONE')) return 'TIMESTAMPTZ';
    c.eat('WITHOUT', 'TIME', 'ZONE');
    return k;
  }
  if (k === 'VARCHAR' || k === 'CHARACTER') {
    c.eat('VARYING');
    if (c.key === '(') {
      const spec = render(c.group());
      if (!/^\d+$/.test(spec)) fail('TYPE', 'Invalid character size');
    }
    return 'TEXT';
  }
  if (k === 'STRING') return 'TEXT';
  if (k === 'LONG' || k === 'INT8') return 'BIGINT';
  if (k === 'INT4') return 'INT';
  if (k === 'FLOAT8') return 'DOUBLE PRECISION';
  if (k === 'FLOAT4') return 'REAL';
  if (k === 'BOOL') return 'BOOLEAN';
  if (
    [
      'INT',
      'INTEGER',
      'SMALLINT',
      'BIGINT',
      'BOOLEAN',
      'TEXT',
      'REAL',
      'FLOAT',
      'TIMESTAMPTZ',
      'DATE',
      'BYTEA',
    ].includes(k)
  )
    return k;
  fail('TYPE', 'Unknown column type ' + k);
}

export function column(ts: Token[]): string {
  const c = new Cursor(ts),
    name = c.id();
  const type = columnType(c);
  const suffix: Token[] = [];
  while (!c.done) {
    if (c.eat('UNIQUE')) continue;
    if (c.key === 'SELECT' || c.key === ';' || c.key === 'REFERENCES')
      fail('UNSUPPORTED', 'Expected a column default or nullability constraint');
    suffix.push(c.next());
  }
  return [quote(name), type, render(suffix)].filter(Boolean).join(' ');
}

export function definition(c: Cursor, name: string, kind: Definition['kind']): Definition {
  const columns = c.key === '(' ? split(c.group()).map(column) : [];
  const def: Definition = { name, kind, columns, primary: [], partition: [], granularity: 8192 };
  while (!c.done && c.key !== 'AS') {
    if (c.eat('WITH')) {
      for (const entry of split(c.group())) {
        const option = new Cursor(entry),
          key = option.id();
        option.expect('=');
        const value = option.next().value;
        option.end();
        if (key === 'index_granularity') {
          const n = Number(value);
          if (!Number.isInteger(Math.log2(n)) || n < 128 || n > 8192)
            fail('SYNTAX', 'Index granularity must be a power of two from 128 to 8192');
          def.granularity = n;
        } else fail('UNSUPPORTED', 'Unknown table option ' + key);
      }
      continue;
    }
    const primary = c.eat('PRIMARY', 'INDEX');
    if (!primary) c.expect('PARTITION', 'BY');
    const start = c.pos;
    while (!c.done && !['PRIMARY', 'PARTITION', 'WITH', 'AS'].includes(c.key)) {
      if (c.key === '(') c.pos = matching(c.tokens, c.pos);
      c.pos++;
    }
    let keys = c.tokens.slice(start, c.pos);
    if (keys[0]?.key === '(' && matching(keys, 0) === keys.length - 1) keys = keys.slice(1, -1);
    const list = split(keys);
    if (primary) {
      if (def.primary.length) fail('SYNTAX', 'Repeated primary index');
      def.primary = list.map((k) =>
        k.length === 1 ? identifier(k[0]) : fail('SYNTAX', 'Expected primary index columns'),
      );
      if (new Set(def.primary).size !== def.primary.length) fail('SYNTAX', 'Duplicate primary index column');
    } else {
      if (def.partition.length || list.some((k) => !k.length))
        fail('SYNTAX', 'Expected a partition expression');
      for (const key of list) {
        if (key.length === 1) {
          identifier(key[0]);
          continue;
        }
        if (
          !['TO_YYYYMM', 'TO_YYYYMMDD', 'DATE_TRUNC', 'EXTRACT'].includes(key[0].key) ||
          key[1]?.key !== '(' ||
          matching(key, 1) !== key.length - 1 ||
          key.slice(2).some((t) => t.key === '(')
        )
          fail('UNSUPPORTED', 'Expected a column or deterministic date partition expression');
      }
      def.partition = list.map(render);
    }
  }
  return def;
}

export function ddl(def: Definition) {
  return (
    'CREATE ' +
    (def.kind === 'DIMENSION' ? 'DIMENSION ' : '') +
    'TABLE ' +
    quote(def.name) +
    ' (' +
    def.columns.join(', ') +
    ')' +
    (def.primary.length ? ' PRIMARY INDEX ' + def.primary.map(quote).join(', ') : '') +
    (def.partition.length ? ' PARTITION BY ' + def.partition.join(', ') : '') +
    (def.granularity !== 8192 ? ' WITH (index_granularity = ' + def.granularity + ')' : '')
  );
}

export function defaultExpression(def: Definition, i: number) {
  const ts = tokenize(def.columns[i]);
  const start = ts.findIndex((t) => t.key === 'DEFAULT');
  if (start === -1) return null;
  const end = ts.at(-1)?.key === 'NULL' && ts.at(-2)?.key === 'NOT' ? ts.length - 2 : ts.length;
  return render(ts.slice(start + 1, end));
}

export function engineType(t: DataType): string {
  // Keep the field names from Parquet and spell nested arrays in the engine's dialect.
  if (t.kind === 'Struct')
    return 'STRUCT(' + t.fields.map((f) => quote(f.name) + ' ' + engineType(f.type)).join(', ') + ')';
  return 'item' in t ? engineType(t.item.type) + '[]' : ddlType(t);
}

export async function createData(ctx: SessionContext, def: Definition): Promise<MemTable> {
  if (!def.columns.length) fail('SYNTAX', 'A table needs column definitions or AS SELECT');
  const name = quote(def.name);
  if (def.columns.some((c) => /\b(?:numeric|decimal)\b/i.test(c)))
    ctx.set('sql_parser.parse_float_as_decimal', true);
  await ctx.sql('CREATE TABLE ' + name + ' (' + def.columns.join(', ') + ')');
  const t = await ctx.state.catalog(ctx.get('catalog.default_catalog')!).schema('public')!.table(def.name);
  if (!(t instanceof MemTable)) fail('CATALOG', 'Unable to create ' + name);
  for (const key of def.primary)
    if (!t.schema.field(key)) fail('CATALOG', 'Unknown primary index column ' + key);
  return t;
}

export function copyData(data: MemTable, batches: readonly RecordBatch[] = data.partitions.flat()) {
  const defaults = Object.fromEntries(
    data.schema.names().flatMap((n) => {
      const value = data.columnDefault(n);
      return value ? [[n, value]] : [];
    }),
  );
  return new MemTable(data.schema, [batches], {
    constraints: data.constraints,
    defaults,
    definition: data.definition,
  });
}
