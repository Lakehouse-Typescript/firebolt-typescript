import { DataType as D, defineTable, type Row, type DataType } from 'datafusion-typescript';
import { MemorySchema } from 'datafusion-typescript/engine';
import { ddl, ddlType, defaultExpression, type Catalog } from './catalog.js';
import { Cursor, literal, quote } from './sql.js';
import { fail } from './types.js';

export function information(catalog: Catalog, database: string) {
  const schema = new MemorySchema(),
    db = catalog.get(database)!;
  const text = D.Utf8,
    num = D.Int64;
  function register(name: string, columns: Record<string, DataType>, rows: Row[]) {
    schema.register(
      name,
      defineTable({
        schema: columns,
        *scan() {
          yield rows;
        },
      }),
    );
  }
  const tables: Row[] = [],
    columns: Row[] = [],
    indexes: Row[] = [],
    views: Row[] = [];
  const base = { table_catalog: database, table_schema: 'public' };
  for (const obj of [...db.tables.values(), ...db.views.values()]) {
    const t = 'data' in obj ? obj : undefined;
    const table_name = obj.name,
      fields = 'data' in obj ? obj.data.schema.fields : obj.schema.fields;
    const common = { ...base, table_name };
    const definition = 'sql' in obj ? 'CREATE VIEW ' + quote(table_name) + ' AS ' + obj.sql : ddl(obj);
    tables.push({
      ...common,
      table_type: t ? 'BASE TABLE' : 'VIEW',
      table_owner: 'firebolt',
      column_count: fields.length,
      primary_index: t?.primary.join(', ') || null,
      number_of_rows: t?.count ?? null,
      uncompressed_bytes: t?.bytes ?? null,
      number_of_tablets: t?.granules.length ?? null,
      type: t?.kind ?? 'VIEW',
      ddl: definition,
      is_insertable_into: t ? 'YES' : 'NO',
    });
    if ('sql' in obj) views.push({ ...common, view_definition: obj.sql });
    if (t?.primary.length)
      indexes.push({
        ...common,
        index_name: 'primary_' + table_name,
        index_type: 'primary',
        index_definition: '[' + t.primary.join(', ') + ']',
        created_by: null,
      });
    fields.forEach((f, i) =>
      columns.push({
        ...common,
        column_name: f.name,
        ordinal_position: i + 1,
        data_type: ddlType(f.type),
        is_nullable: f.nullable ? 'YES' : 'NO',
        column_default: t ? defaultExpression(t, i) : null,
        is_in_primary_index: t?.primary.includes(f.name) ? 'YES' : 'NO',
        is_in_partition_expr: t?.partitionColumns.has(f.name) ? 'YES' : 'NO',
      }),
    );
  }
  for (const i of db.indexes.values())
    indexes.push({
      ...base,
      table_name: i.table,
      index_name: i.name,
      index_type: 'aggregating',
      index_definition: '[' + i.expression + ']',
      created_by: 'USER',
    });
  for (const i of db.secondary.values())
    indexes.push({
      ...base,
      table_name: i.table,
      index_name: i.name,
      index_type: i.method.toLowerCase(),
      index_definition: i.column,
      created_by: 'USER',
    });
  const common = { table_catalog: text, table_schema: text, table_name: text };
  register(
    'tables',
    {
      ...common,
      table_type: text,
      table_owner: text,
      column_count: num,
      primary_index: text,
      number_of_rows: num,
      uncompressed_bytes: num,
      number_of_tablets: num,
      type: text,
      ddl: text,
      is_insertable_into: text,
    },
    tables,
  );
  register(
    'columns',
    {
      ...common,
      column_name: text,
      ordinal_position: num,
      data_type: text,
      is_nullable: text,
      column_default: text,
      is_in_primary_index: text,
      is_in_partition_expr: text,
    },
    columns,
  );
  register(
    'indexes',
    { ...common, index_name: text, index_type: text, index_definition: text, created_by: text },
    indexes,
  );
  register('views', { ...common, view_definition: text }, views);
  register(
    'catalogs',
    { catalog_name: text, catalog_owner: text, ddl: text },
    Array.from(catalog.keys(), (n) => ({
      catalog_name: n,
      catalog_owner: 'firebolt',
      ddl: 'CREATE DATABASE ' + quote(n),
    })),
  );
  register(
    'schemata',
    { catalog_name: text, schema_name: text },
    ['public', 'information_schema'].map((schema_name) => ({ catalog_name: database, schema_name })),
  );
  return schema;
}

export function show(c: Cursor, database: string): string {
  let sql: string,
    sort: string,
    field = 'table_name';
  if (c.eat('DESCRIBE') || c.eat('DESC')) {
    c.eat('TABLE');
    sql = columns;
    sort = 'column_name';
  } else {
    c.expect('SHOW');
    if (c.eat('TABLES')) {
      sql =
        'SELECT table_name,table_type,column_count,primary_index,ddl AS schema,number_of_rows,uncompressed_bytes,number_of_tablets FROM information_schema.tables';
      sort = 'table_name';
    } else if (c.eat('COLUMNS')) {
      sql = columns;
      sort = 'table_name, column_name';
    } else if (c.eat('INDEXES')) {
      sql =
        'SELECT index_name,table_name,index_type AS type,created_by,index_definition AS expression FROM information_schema.indexes';
      sort = 'index_name';
    } else if (c.eat('DATABASES') || c.eat('CATALOGS')) {
      sql = 'SELECT * FROM information_schema.catalogs';
      field = sort = 'catalog_name';
    } else if (c.eat('SCHEMAS')) {
      sql = 'SELECT * FROM information_schema.schemata';
      field = sort = 'schema_name';
    } else if (c.eat('VIEWS')) {
      sql = 'SELECT * FROM information_schema.views';
      sort = 'table_name';
    } else if (c.eat('CREATE', 'TABLE')) {
      sql = 'SELECT ddl FROM information_schema.tables';
      sort = 'table_name';
    } else fail('UNSUPPORTED', 'Unknown SHOW command ' + c.key);
  }
  if (c.eat('LIKE')) {
    const pattern = c.next();
    if (pattern.kind !== 'string') fail('SYNTAX', 'Expected a pattern');
    sql += ' WHERE ' + field + ' LIKE ' + pattern.raw;
  } else if (!c.done) {
    if (!c.eat('FROM')) c.eat('IN');
    sql += ' WHERE ' + field + ' = ' + literal(c.table(database));
  }
  c.end();
  return sql + ' ORDER BY ' + sort;
}
const columns =
  "SELECT table_name,column_name,data_type,is_nullable = 'YES' AS nullable FROM information_schema.columns";
