import { type Catalog, draft, emptyDatabase } from './catalog.js';
import { execute, reads, readBatches } from './execute.js';
import { Store } from './persistence.js';
import { bind, Cursor, type Token } from './sql.js';
import { fail, FireboltError, result, type Parameters, type QueryResult, type Row } from './types.js';

export interface QueryOptions {
  signal?: AbortSignal;
  /** Limit returned rows for each read statement. */
  maxRows?: number;
}

function checkOptions({ maxRows }: QueryOptions) {
  if (maxRows !== undefined && (!Number.isSafeInteger(maxRows) || maxRows < 0))
    fail('PARAMETER', 'Expected a non-negative integer for maxRows');
}

function queryError(e: unknown, signal: AbortSignal): never {
  if (signal.aborted) throw new FireboltError('CANCELLED', 'Query canceled', { cause: e });
  if (e instanceof FireboltError) throw e;
  const message = e instanceof Error ? e.message : String(e);
  const code = /parser|syntax|Expected:/i.test(message)
    ? 'SYNTAX'
    : /not found|No field|does not exist/i.test(message)
      ? 'CATALOG'
      : 'DATA';
  throw new FireboltError(code, message, { cause: e });
}
export interface ConnectionOptions {
  database?: string;
  allowFiles?: boolean;
}
export interface FireboltOptions extends ConnectionOptions {
  directory?: string;
}
interface Snapshot {
  base: Catalog;
  current: Catalog;
  database: string;
  failed: boolean;
}

class State {
  private pending = Promise.resolve();
  closed = false;
  readonly streams = new AbortController();
  constructor(
    public catalog: Catalog,
    readonly store?: Store,
  ) {}
  enqueue<T>(job: () => Promise<T>): Promise<T> {
    if (this.closed) return Promise.reject(new FireboltError('CLOSED', 'Database is closed'));
    const work = this.pending.then(job);
    this.pending = work.then(
      () => {},
      () => {},
    );
    return work;
  }
  async commit(catalog: Catalog) {
    if (this.store) await this.store.save(catalog);
    this.catalog = catalog;
  }
  async close() {
    if (this.closed) return this.pending;
    this.closed = true;
    this.streams.abort();
    this.pending = this.pending.then(() => this.store?.close());
    await this.pending;
  }
}

export class Connection implements AsyncDisposable {
  private tx?: Snapshot;
  private closed = false;
  private readonly streams = new AbortController();
  private managed = false;
  private selected: string;
  protected readonly allowFiles: boolean;
  /** @internal */
  constructor(
    protected readonly state: State,
    options: ConnectionOptions = {},
  ) {
    this.selected = options.database ?? 'firebolt';
    this.allowFiles = options.allowFiles ?? true;
    if (state.closed) fail('CLOSED', 'Database is closed');
    if (!state.catalog.has(this.selected)) fail('CATALOG', 'Unknown database ' + this.selected);
  }
  get database() {
    return this.selected;
  }
  get inTransaction() {
    return !!this.tx;
  }
  private async run(tokens: Token[], signal: AbortSignal, maxRows?: number) {
    signal.throwIfAborted();
    const c = new Cursor(tokens);
    if (this.managed && ['BEGIN', 'START', 'ROLLBACK', 'COMMIT'].includes(c.key))
      fail('TRANSACTION', 'The transaction callback manages BEGIN, COMMIT and ROLLBACK');
    if (c.eat('ROLLBACK') || c.eat('COMMIT')) {
      const command = tokens[0].key;
      if (!c.eat('WORK')) c.eat('TRANSACTION');
      c.end();
      const tx = this.tx ?? fail('TRANSACTION', 'Expected an open transaction');
      this.tx = undefined;
      if (command === 'ROLLBACK' || tx.failed) {
        this.selected = tx.database;
        return result('ROLLBACK');
      }
      if (tx.current !== tx.base) {
        if (tx.base !== this.state.catalog) {
          this.selected = tx.database;
          fail('CONFLICT', 'Concurrent commit detected. Retry the transaction');
        }
        try {
          await this.state.commit(tx.current);
        } catch (e) {
          this.selected = tx.database;
          throw e;
        }
      }
      return result('COMMIT');
    }
    if (this.tx?.failed) fail('TRANSACTION', 'Roll back the failed transaction before continuing');
    const current = this.tx?.current ?? this.state.catalog;
    if (c.eat('BEGIN') || c.eat('START', 'TRANSACTION')) {
      c.eat('TRANSACTION');
      c.end();
      if (this.tx) fail('TRANSACTION', 'Transaction already open');
      this.tx = { base: current, current, database: this.selected, failed: false };
      return result('BEGIN');
    }
    if (c.eat('USE')) {
      c.eat('DATABASE');
      const name = c.id();
      c.end();
      if (!current.has(name)) fail('CATALOG', 'Unknown database ' + name);
      this.selected = name;
      return result('USE DATABASE');
    }
    if (reads.has(c.key)) return execute(current, this.selected, tokens, this.allowFiles, signal, maxRows);
    const next = new Map(current);
    let answer: QueryResult;
    if (c.eat('CREATE', 'DATABASE')) {
      const skip = c.eat('IF', 'NOT', 'EXISTS'),
        name = c.id();
      c.end();
      if (next.has(name)) {
        if (skip) return result('CREATE DATABASE');
        fail('CATALOG', 'Database already exists ' + name);
      }
      next.set(name, emptyDatabase());
      answer = result('CREATE DATABASE');
    } else if (c.eat('DROP', 'DATABASE')) {
      const skip = c.eat('IF', 'EXISTS'),
        name = c.id();
      c.end();
      if (name === this.selected || name === 'firebolt')
        fail('CATALOG', 'Select a different database and keep the default firebolt database');
      if (!next.delete(name) && !skip) fail('CATALOG', 'Unknown database ' + name);
      answer = result('DROP DATABASE');
    } else {
      const db = current.get(this.selected) ?? fail('CATALOG', 'Unknown database ' + this.selected);
      next.set(this.selected, draft(db));
      answer = await execute(next, this.selected, tokens, this.allowFiles, signal);
    }
    signal.throwIfAborted();
    if (this.tx) this.tx.current = next;
    else await this.state.commit(next);
    return answer;
  }

  private submit(sql: string, params: Parameters | undefined, options: QueryOptions, one: boolean) {
    return this.state.enqueue(async () => {
      if (this.closed) fail('CLOSED', 'Connection is closed');
      const signal = options.signal ?? new AbortController().signal;
      try {
        checkOptions(options);
        const statements = bind(sql, params);
        if (one && statements.length !== 1) fail('SYNTAX', 'Expected one SQL statement');
        const results: QueryResult[] = [];
        for (const tokens of statements) {
          const start = performance.now();
          const answer = await this.run(tokens, signal, options.maxRows);
          answer.statistics.elapsed = (performance.now() - start) / 1000;
          results.push(answer);
        }
        return results;
      } catch (e) {
        if (this.tx) this.tx.failed = true;
        queryError(e, signal);
      }
    });
  }

  /** Read one immutable snapshot. Breaking the loop releases the query. */
  async *batches<T extends object = Row>(
    sql: string,
    params?: Parameters,
    options: QueryOptions = {},
  ): AsyncGenerator<QueryResult<T>> {
    const signal = AbortSignal.any([
      this.state.streams.signal,
      this.streams.signal,
      ...(options.signal ? [options.signal] : []),
    ]);
    const { tx, current, database } = await this.state.enqueue(async () => {
      if (this.closed) fail('CLOSED', 'Connection is closed');
      if (this.tx?.failed) fail('TRANSACTION', 'Roll back the failed transaction before continuing');
      return { tx: this.tx, current: this.tx?.current ?? this.state.catalog, database: this.selected };
    });
    try {
      signal.throwIfAborted();
      checkOptions(options);
      const statements = bind(sql, params);
      if (statements.length !== 1 || !reads.has(statements[0][0].key))
        fail('SYNTAX', 'Expected a single read query');
      const start = performance.now();
      for await (const batch of readBatches(
        current,
        database,
        statements[0],
        this.allowFiles,
        signal,
        options.maxRows,
      )) {
        batch.statistics.elapsed = (performance.now() - start) / 1000;
        yield batch as QueryResult<T>;
        signal.throwIfAborted();
      }
    } catch (e) {
      if (tx && tx === this.tx) tx.failed = true;
      queryError(e, signal);
    }
  }
  async *stream<T extends object = Row>(
    sql: string,
    params?: Parameters,
    options: QueryOptions = {},
  ): AsyncGenerator<T> {
    for await (const batch of this.batches<T>(sql, params, options)) {
      for (const row of batch.rows) {
        if (options.signal?.aborted || this.streams.signal.aborted || this.state.streams.signal.aborted)
          fail('CANCELLED', 'Query canceled');
        yield row;
      }
    }
  }
  async query<T extends object = Row>(
    sql: string,
    params?: Parameters,
    options: QueryOptions = {},
  ): Promise<QueryResult<T>> {
    return (await this.submit(sql, params, options, true))[0] as QueryResult<T>;
  }
  exec(sql: string, params?: Parameters, options: QueryOptions = {}): Promise<QueryResult[]> {
    return this.submit(sql, params, options, false);
  }
  sql<T extends object = Row>(parts: TemplateStringsArray, ...values: unknown[]) {
    return this.query<T>(
      parts.reduce((sql, part, i) => sql + '$' + i + part),
      values,
    );
  }
  /** @internal */
  protected static async managedTransaction<T>(
    connection: Connection,
    fn: (connection: Connection) => Promise<T>,
  ): Promise<T> {
    await connection.query('BEGIN');
    connection.managed = true;
    let value: T;
    try {
      value = await fn(connection);
    } finally {
      connection.managed = false;
    }
    if ((await connection.query('COMMIT')).command !== 'COMMIT')
      fail('TRANSACTION', 'Transaction rolled back');
    return value;
  }
  async close() {
    if (this.closed || this.state.closed) return;
    await this.state.enqueue(async () => {
      this.tx = undefined;
      this.closed = true;
      this.streams.abort();
    });
  }
  async [Symbol.asyncDispose]() {
    await this.close();
  }
}

export class Firebolt extends Connection {
  private constructor(state: State, options: FireboltOptions) {
    super(state, options);
  }
  static async open(options: FireboltOptions | string = {}): Promise<Firebolt> {
    if (typeof options === 'string') options = { directory: options };
    const store =
      options.directory && options.directory !== ':memory:' ? await Store.open(options.directory) : undefined;
    try {
      const catalog = (await store?.load()) ?? new Map([['firebolt', emptyDatabase()]]);
      return new Firebolt(new State(catalog, store), options);
    } catch (e) {
      await store?.close();
      throw e;
    }
  }
  connect(options: ConnectionOptions = {}): Connection {
    return new Connection(this.state, {
      ...options,
      database: options.database ?? this.database,
      allowFiles: this.allowFiles && (options.allowFiles ?? true),
    });
  }
  async transaction<T>(fn: (connection: Connection) => Promise<T>): Promise<T> {
    await using connection = this.connect();
    return await Firebolt.managedTransaction(connection, fn);
  }
  override async close() {
    await this.state.close();
  }
}
export const open = Firebolt.open;
