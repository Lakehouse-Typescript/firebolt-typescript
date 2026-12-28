import { mkdir, open, readFile, realpath, rename, rm } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { rmSync } from 'node:fs';
import { information } from './information.js';
import { deserialize, serialize } from 'node:v8';
import { createHash, randomUUID } from 'node:crypto';
import { IpcWriter } from 'datafusion-typescript/arrow';
import { buildIndex } from './aggregate.js';
import {
  copyData,
  createData,
  emptyDatabase,
  type Catalog,
  type Definition,
  type Table,
  type Secondary,
} from './catalog.js';
import { context, readFrame } from './query.js';
import { organize } from './storage.js';
import { FireboltError, fail } from './types.js';
import { quote } from './sql.js';

interface Snapshot {
  tables: { def: Definition; bytes: Uint8Array }[];
  secondary: Secondary[];
  indexes: { name: string; table: string; expression: string }[];
  views: { name: string; sql: string }[];
}
const magic = Buffer.from('FBTS01\n');
const checksum = (data: Uint8Array) => createHash('sha256').update(data).digest();

function encode(catalog: Catalog) {
  const snapshots = new Map<string, Snapshot>();
  for (const [name, db] of catalog) {
    const tables = Array.from(db.tables.values(), (t: Table) => {
      const { name, kind, columns, primary, partition, granularity } = t;
      const writer = new IpcWriter(t.data.schema, { format: 'stream' });
      const bytes = Buffer.concat([
        ...t.data.partitions.flat().map((b) => writer.encode(b)),
        writer.finish(),
      ]);
      return { def: { name, kind, columns, primary, partition, granularity }, bytes };
    });
    const indexes = Array.from(db.indexes.values(), ({ name, table, expression }) => ({
      name,
      table,
      expression,
    }));
    const views = Array.from(db.views.values(), ({ name, sql }) => ({ name, sql }));
    snapshots.set(name, { tables, indexes, views, secondary: [...db.secondary.values()] });
  }
  const payload = serialize(snapshots);
  return Buffer.concat([magic, checksum(payload), payload]);
}

async function decode(bytes: Buffer): Promise<Catalog> {
  const payload = bytes.subarray(magic.length + 32);
  if (
    !bytes.subarray(0, magic.length).equals(magic) ||
    !checksum(payload).equals(bytes.subarray(magic.length, magic.length + 32))
  )
    fail('CORRUPT', 'Invalid database snapshot or checksum');
  const snapshots: Map<string, Snapshot> = deserialize(payload);
  const catalog: Catalog = new Map(Array.from(snapshots.keys(), (name) => [name, emptyDatabase()]));
  for (const [name, s] of snapshots) {
    await using ctx = context(name);
    const db = catalog.get(name)!;
    for (const i of s.secondary) db.secondary.set(i.name, i);
    for (const { def, bytes } of s.tables) {
      const empty = await createData(ctx, def);
      const frame = await ctx.fromArrow(bytes);
      const data = copyData(
        empty,
        (await frame.collect()).map((b) => b.withSchema(empty.schema).checked()),
      );
      const table = await organize(ctx, def, data, db.secondary.values());
      db.tables.set(def.name, table);
      ctx.register(quote(def.name), table.data);
    }
    for (const i of s.indexes) db.indexes.set(i.name, await buildIndex(ctx, i.name, i.table, i.expression));
    ctx.state.catalog(name).registerSchema!('information_schema', information(catalog, name));
    for (const view of s.views) {
      const frame = await readFrame(ctx, view.sql, new AbortController().signal);
      ctx.register(quote(view.name), frame);
      db.views.set(view.name, { ...view, schema: frame.schema });
    }
  }
  return catalog;
}

export class Store {
  private constructor(private directory: string) {}
  private readonly release = () => {
    try {
      rmSync(this.file('writer.lock'), { force: true });
    } catch {
      /* Process exit is already underway. */
    }
  };
  private file(name: string) {
    return join(this.directory, name);
  }
  static async open(directory: string) {
    const absolute = resolve(directory);
    await mkdir(absolute, { recursive: true });
    const store = new Store(await realpath(absolute));
    const lock = await open(store.file('writer.lock'), 'wx', 0o600).catch((error: NodeJS.ErrnoException) => {
      if (error.code === 'EEXIST') fail('LOCKED', 'The database directory already has a writer lock');
      throw error;
    });
    try {
      await lock.writeFile(String(process.pid));
    } catch (e) {
      await store.close();
      throw e;
    } finally {
      await lock.close();
    }
    process.once('exit', store.release);
    return store;
  }
  async load() {
    let bytes: Buffer;
    try {
      bytes = await readFile(this.file('catalog.fb'));
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === 'ENOENT') return;
      throw e;
    }
    try {
      return await decode(bytes);
    } catch (e) {
      throw new FireboltError('CORRUPT', 'Unable to read the database snapshot', { cause: e });
    }
  }
  async save(catalog: Catalog) {
    const tmp = this.file(randomUUID() + '.tmp');
    try {
      const f = await open(tmp, 'wx', 0o600);
      try {
        await f.writeFile(encode(catalog));
        await f.sync();
      } finally {
        await f.close();
      }
      await rename(tmp, this.file('catalog.fb'));
    } catch (e) {
      await rm(tmp, { force: true });
      throw new FireboltError('IO', 'Failed to save database snapshot', { cause: e });
    }
  }
  async close() {
    process.off('exit', this.release);
    await rm(this.file('writer.lock'), { force: true });
  }
}
