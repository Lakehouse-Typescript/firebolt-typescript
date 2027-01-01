import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { Connection, Firebolt } from './database.js';
import { reads } from './execute.js';
import { tokenize } from './sql.js';
import { FireboltError, type Parameters, type QueryResult } from './types.js';

export interface HttpOptions {
  host?: string;
  port?: number;
  maxBodyBytes?: number;
  transactionIdleTimeoutMs?: number;
}

interface Transaction {
  connection: Connection;
  timer?: NodeJS.Timeout;
}

type QueryInfo = { query_id: string; request_id: string; query_label: string | null };

function invalid(message: string): never {
  throw new FireboltError('INVALID_REQUEST', message);
}

async function readSql(req: IncomingMessage, limit: number): Promise<string> {
  const media = req.headers['content-type']?.split(';')[0].trim().toLowerCase();
  // The released Node SDK sends SQL text under application/json.
  if (media && !['text/plain', 'application/x-www-form-urlencoded', 'application/json'].includes(media)) {
    invalid('Expected a plain SQL request body');
  }
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    length += chunk.length;
    if (length > limit)
      throw new FireboltError('REQUEST_TOO_LARGE', 'SQL request body exceeds the byte limit');
    chunks.push(chunk);
  }
  let sql: string;
  try {
    sql = new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(chunks, length));
  } catch {
    invalid('SQL text must use UTF-8');
  }
  if (!sql.trim()) invalid('Expected one SQL statement');
  return sql;
}

function parameters(raw: string | null): Parameters | undefined {
  if (raw === null) return;
  let input: unknown;
  try {
    // Node 22 exposes the source token before conversion to an unsafe JS integer.
    input = JSON.parse(raw, (_key, value, context?: { source?: string }) =>
      typeof value === 'number' &&
      !Number.isSafeInteger(value) &&
      context?.source &&
      /^-?\d+$/.test(context.source)
        ? BigInt(context.source)
        : value,
    );
  } catch {
    invalid('Expected valid JSON in query_parameters');
  }
  if (!Array.isArray(input)) invalid('Expected an array in query_parameters');
  const values: Record<string, unknown> = {};
  for (const entry of input) {
    if (
      typeof entry?.name !== 'string' ||
      !/^\$[1-9]\d*$/.test(entry.name) ||
      !Object.hasOwn(entry, 'value')
    ) {
      invalid('Each query parameter needs a name such as $1 and a value');
    }
    if (Object.hasOwn(values, entry.name)) invalid('Duplicate query parameter ' + entry.name);
    values[entry.name] = entry.value;
  }
  return values;
}

function integer(settings: URLSearchParams, key: string): number {
  const value = settings.get(key) ?? '0';
  if (!/^-?\d+$/.test(value) || !Number.isSafeInteger(Number(value)))
    invalid('Expected an integer for ' + key);
  return Number(value);
}

function isRead(sql: string): boolean {
  try {
    return reads.has(tokenize(sql).find((token) => token.key !== ';')?.key ?? '');
  } catch {
    // Let the connection report syntax errors and mark the transaction as failed.
    return false;
  }
}

function wireType(type: string, streaming: boolean): string {
  // The SDK quotes struct field names with backticks. Translate just type tokens.
  const names: Record<string, string> = streaming
    ? { int: 'integer' }
    : { bigint: 'long', real: 'float', 'double precision': 'double', numeric: 'Decimal' };
  return type.replace(/"(?:""|[^"])*"|\b(?:int|bigint|real|double precision|numeric)\b/g, (token) =>
    token.startsWith('"')
      ? '`' + token.slice(1, -1).replaceAll('""', '"').replaceAll('`', '``') + '`'
      : (names[token] ?? token),
  );
}

function wireValue(value: unknown, type: string): unknown {
  if (value == null) return null;
  if (Array.isArray(value)) return value.map((item) => wireValue(item, type.slice(6, -1)));
  if (value instanceof Uint8Array) return '\\x' + Buffer.from(value).toString('hex');
  if (typeof value === 'object')
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, wireValue(v, '')]));
  if (typeof value === 'bigint' || type === 'bigint' || type.startsWith('numeric')) return String(value);
  if (typeof value === 'number' && !Number.isFinite(value))
    return Number.isNaN(value) ? 'nan' : value < 0 ? '-inf' : 'inf';
  return value;
}

function field(value: unknown): string {
  if (value == null) return '\\N';
  if (typeof value === 'boolean') return value ? 't' : 'f';
  if (Array.isArray(value)) {
    const items = value.map((item) => {
      if (item == null) return 'NULL';
      if (typeof item === 'object' && !Array.isArray(item)) item = JSON.stringify(item);
      if (typeof item === 'string' && (/^(null)?$/i.test(item) || /[,{}"\\\s]/.test(item))) {
        return JSON.stringify(item);
      }
      return field(item);
    });
    return '{' + items.join(',') + '}';
  }
  return (typeof value === 'object' ? JSON.stringify(value) : String(value))
    .replaceAll('\\', '\\\\')
    .replaceAll('\t', '\\t')
    .replaceAll('\n', '\\n')
    .replaceAll('\r', '\\r');
}

function metadata(result: QueryResult, streaming: boolean) {
  return result.columns.map(({ name, type, nullable }) => ({
    name,
    type: wireType(type, streaming) + (nullable ? ' null' : ''),
  }));
}

function rowValues(result: QueryResult, row: Record<string, unknown>) {
  return result.columns.map(({ name, type }) => wireValue(row[name], type));
}

function statistics(stats: QueryResult['statistics']) {
  return {
    elapsed: stats.elapsed,
    rows_read: stats.rowsRead,
    bytes_read: 0,
    scanned_bytes_cache: 0,
    scanned_bytes_storage: 0,
  };
}

function failure(error: unknown, query: QueryInfo, streaming: boolean) {
  const { code, message } =
    error instanceof FireboltError ? error : new FireboltError('INTERNAL_ERROR', 'Query execution failed');
  return {
    ...(streaming ? { message_type: 'FINISH_WITH_ERRORS', ...query } : { query }),
    code,
    message,
    errors: [{ code, description: message, severity: 'ERROR' }],
  };
}

async function write(res: ServerResponse, line: string, signal: AbortSignal) {
  signal.throwIfAborted();
  if (!res.write(line + '\n')) await once(res, 'drain', { signal });
}

async function stream(
  res: ServerResponse,
  batches: AsyncIterable<QueryResult> | QueryResult[],
  query: QueryInfo,
  signal: AbortSignal,
) {
  let rows = 0;
  let stats: QueryResult['statistics'] | undefined;
  try {
    for await (const result of batches) {
      if (!stats) {
        await write(
          res,
          JSON.stringify({ message_type: 'START', ...query, result_columns: metadata(result, true) }),
          signal,
        );
      }
      stats = result.statistics;
      for (let i = 0; i < result.rows.length; i += 512) {
        const data = result.rows.slice(i, i + 512).map((row) => rowValues(result, row));
        await write(res, JSON.stringify({ message_type: 'DATA', data }), signal);
        rows += data.length;
      }
    }
    if (!stats) throw new FireboltError('INTERNAL_ERROR', 'Missing query metadata');
    signal.throwIfAborted();
    res.end(
      JSON.stringify({
        message_type: 'FINISH_SUCCESSFULLY',
        statistics: { ...statistics(stats), result_rows: rows },
      }) + '\n',
    );
  } catch (error) {
    if (res.destroyed) return;
    if (!res.headersSent) throw error;
    const reason = signal.aborted ? new FireboltError('CANCELLED', 'Query canceled') : error;
    res.end(JSON.stringify({ ...failure(reason, query, true), statistics: { result_rows: rows } }) + '\n');
  }
}

async function respond(
  res: ServerResponse,
  result: QueryResult,
  query: QueryInfo,
  format: string,
  signal: AbortSignal,
) {
  const meta = metadata(result, false);
  if (format === 'tabseparatedwithnamesandtypes') {
    res.setHeader('Content-Type', 'text/tab-separated-values; charset=utf-8');
    if (meta.length) {
      await write(res, meta.map((column) => field(column.name)).join('\t'), signal);
      await write(res, meta.map((column) => column.type).join('\t'), signal);
      for (const row of result.rows) await write(res, rowValues(result, row).map(field).join('\t'), signal);
    }
    res.end();
  } else {
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    const data = result.rows.map((record) => {
      const values = rowValues(result, record);
      return format === 'json' ? Object.fromEntries(meta.map(({ name }, i) => [name, values[i]])) : values;
    });
    // The CLI consumes complete lines even in single-document mode.
    res.end(
      JSON.stringify({ query, meta, data, rows: data.length, statistics: statistics(result.statistics) }) +
        '\n',
    );
  }
}

export async function startHttpServer(db: Firebolt, options: HttpOptions = {}) {
  const {
    host = '127.0.0.1',
    port = 0,
    maxBodyBytes = 8 * 1024 * 1024,
    transactionIdleTimeoutMs = 900_000,
  } = options;
  if (!Number.isSafeInteger(maxBodyBytes) || maxBodyBytes < 1)
    invalid('maxBodyBytes must be a positive integer');
  if (
    !Number.isInteger(transactionIdleTimeoutMs) ||
    transactionIdleTimeoutMs < 1 ||
    transactionIdleTimeoutMs > 2_147_483_647
  )
    invalid('Invalid transactionIdleTimeoutMs');
  const transactions = new Map<string, Transaction>();

  async function run(req: IncomingMessage, res: ServerResponse, query: QueryInfo) {
    const { pathname, searchParams: settings } = new URL(req.url ?? '/', 'http://localhost');
    if (pathname !== '/' && pathname !== '/query') {
      res.statusCode = 404;
      invalid('Unknown endpoint');
    }
    if (req.method !== 'POST') {
      res.statusCode = 405;
      res.setHeader('Allow', 'POST');
      invalid('Send SQL with POST');
    }
    const format = (settings.get('output_format') ?? 'TabSeparatedWithNamesAndTypes')
      .toLowerCase()
      .replaceAll('_', '');
    if (
      ![
        'tabseparatedwithnamesandtypes',
        'jsoncompact',
        'jsoncompactlimited',
        'jsonlinescompact',
        'json',
      ].includes(format)
    )
      invalid('Unsupported output_format');
    const streaming = format === 'jsonlinescompact';
    if (streaming) res.setHeader('Content-Type', 'application/x-ndjson; charset=utf-8');
    const limit = integer(settings, 'max_result_rows');
    let maxRows = limit > 0 ? limit : undefined;
    if (format === 'jsoncompactlimited') maxRows = Math.min(maxRows ?? 10000, 10000);
    const timeout = integer(settings, 'statement_timeout');
    if (timeout < 0 || timeout > 2_147_483_647) invalid('Invalid statement_timeout');
    query.query_label = settings.get('query_label');
    const params = parameters(settings.get('query_parameters'));
    const sql = await readSql(req, maxBodyBytes);
    const database = settings.get('database') ?? undefined;
    const id = settings.get('transaction_id');
    const existing = id === null ? undefined : transactions.get(id);
    if (id !== null && !existing) {
      res.setHeader('Firebolt-Remove-Parameters', 'transaction_id');
      throw new FireboltError('INVALID_TRANSACTION', 'Unknown or expired transaction');
    }
    if (existing && !existing.timer)
      throw new FireboltError('TRANSACTION_BUSY', 'Transaction already executing a statement');
    if (existing && database && database !== existing.connection.database)
      invalid('Transaction database mismatch');
    let token = id;
    const session: Transaction = existing ?? { connection: db.connect({ database, allowFiles: false }) };
    const { connection } = session;
    const originalDatabase = connection.database;
    clearTimeout(session.timer);
    session.timer = undefined;
    const controller = new AbortController();
    res.once('close', () => controller.abort());
    const signal = timeout
      ? AbortSignal.any([controller.signal, AbortSignal.timeout(timeout)])
      : controller.signal;
    try {
      if (streaming && isRead(sql)) {
        return await stream(res, connection.batches(sql, params, { signal, maxRows }), query, signal);
      }
      let result: QueryResult | undefined;
      try {
        result = await connection.query(sql, params, { signal, maxRows });
      } finally {
        // A commit conflict ends the transaction and can restore the previous database.
        if (result?.command === 'USE DATABASE' || originalDatabase !== connection.database)
          res.setHeader('Firebolt-Update-Parameters', 'database=' + connection.database);
        if (id !== null && !connection.inTransaction)
          res.setHeader('Firebolt-Remove-Parameters', 'transaction_id');
      }
      if (id === null && connection.inTransaction) {
        token = randomUUID();
        res.setHeader('Firebolt-Update-Parameters', 'transaction_id=' + token);
      }
      if (streaming) await stream(res, [result], query, signal);
      else await respond(res, result, query, format, controller.signal);
    } finally {
      if (!connection.inTransaction || token === null || (!res.writableEnded && id === null)) {
        if (id !== null) transactions.delete(id);
        await connection.close();
      } else {
        const transactionId = token;
        transactions.set(transactionId, session);
        session.timer = setTimeout(() => {
          transactions.delete(transactionId);
          void connection.close();
        }, transactionIdleTimeoutMs).unref();
      }
    }
  }

  const pending = new Set<Promise<void>>();
  const server = createServer((req, res) => {
    const query: QueryInfo = { query_id: randomUUID(), request_id: randomUUID(), query_label: null };
    const request = run(req, res, query)
      .catch((error) => {
        if (res.headersSent || res.destroyed) {
          res.destroy();
          return;
        }
        req.resume();
        const streaming = String(res.getHeader('Content-Type')).startsWith('application/x-ndjson');
        const body = failure(error, query, streaming);
        // The SDK applies session headers before reading SQL errors on successful HTTP responses.
        const resetSession =
          req.headers['firebolt-protocol-version'] && res.hasHeader('Firebolt-Remove-Parameters');
        if (res.statusCode === 200 && !resetSession)
          res.statusCode =
            body.code === 'REQUEST_TOO_LARGE' ? 413 : body.code === 'INTERNAL_ERROR' ? 500 : 400;
        if (!streaming || res.statusCode !== 200)
          res.setHeader('Content-Type', 'application/json; charset=utf-8');
        res.end(JSON.stringify(body) + '\n');
      })
      .finally(() => pending.delete(request));
    pending.add(request);
  });
  server.listen(port, host);
  await once(server, 'listening');
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('Expected a TCP address');
  const hostname = address.family === 'IPv6' ? '[' + address.address + ']' : address.address;
  let closing: Promise<void> | undefined;
  async function shutdown() {
    const stopped = once(server, 'close');
    server.close();
    server.closeAllConnections();
    await stopped;
    await Promise.all(pending);
    const sessions = [...transactions.values()];
    transactions.clear();
    await Promise.all(
      sessions.map((session) => {
        clearTimeout(session.timer);
        return session.connection.close();
      }),
    );
  }
  return {
    url: 'http://' + hostname + ':' + address.port,
    port: address.port,
    close: () => (closing ??= shutdown()),
  };
}

export type HttpServer = Awaited<ReturnType<typeof startHttpServer>>;
