import {
  createPostgresProtocolServer,
  getPostgresTextCodec,
  PostgresError,
  type AuthenticationConfig,
  type BoundParameter,
  type PostgresProtocolServerOptions,
  type QueryResult as WireResult,
  type SessionContext,
} from 'postgres-protocol';
import type { Firebolt, Connection } from './database.js';
import { render, tokenize } from './sql.js';
import { FireboltError, json, type QueryResult, type Parameters } from './types.js';

export interface PostgresOptions extends Pick<
  PostgresProtocolServerOptions,
  'host' | 'port' | 'tls' | 'requireTls' | 'maxConnections'
> {
  /** Local connections use trust authentication by default. */
  authentication?: AuthenticationConfig;
}

// Scalar OID, fixed-width size, and corresponding array OID.
const types = new Map<string, [number, number, number]>([
  ['boolean', [16, 1, 1000]],
  ['bytea', [17, -1, 1001]],
  ['bigint', [20, 8, 1016]],
  ['int', [23, 4, 1007]],
  ['text', [25, -1, 1009]],
  ['real', [700, 4, 1021]],
  ['double precision', [701, 8, 1022]],
  ['date', [1082, 4, 1182]],
  ['timestamp', [1114, 8, 1115]],
  ['timestamptz', [1184, 8, 1185]],
  ['interval', [1186, 16, 1187]],
  ['numeric', [1700, -1, 1231]],
  // Anonymous Arrow structs have no registered PostgreSQL composite type.
  ['struct', [3802, -1, 3807]],
]);

function column({ name, type }: { name: string; type: string }) {
  const scalar = type
    .replace(/^(array\()+/, '')
    .split(')')[0]
    .split('(')[0];
  const [oid, size, arrayOid] = types.get(scalar) ?? types.get('text')!;
  const array = type.startsWith('array(');
  return { name, typeOid: array ? arrayOid : oid, typeSize: array ? -1 : size };
}

function text(value: unknown): string {
  if (Array.isArray(value))
    return (
      '{' +
      value
        .map((item) => {
          if (item == null) return 'NULL';
          if (Array.isArray(item)) return text(item);
          return '"' + text(item).replace(/["\\]/g, '\\$&') + '"';
        })
        .join(',') +
      '}'
    );
  if (value instanceof Uint8Array) return '\\x' + Buffer.from(value).toString('hex');
  if (value && typeof value === 'object') return json(value);
  if (typeof value === 'boolean') return value ? 't' : 'f';
  return String(value);
}

function parameter({ value, typeOid, format }: BoundParameter, context: SessionContext): unknown {
  if (value === null) return null;
  const codec = getPostgresTextCodec(context.clientEncoding);
  if (format === 0) {
    const input = codec.decode(value);
    if ([20, 21, 23].includes(typeOid) && /^[+-]?\d+$/.test(input)) return BigInt(input);
    if ([700, 701].includes(typeOid) && Number.isFinite(Number(input))) return Number(input);
    if (typeOid === 16 && /^(true|t|false|f)$/i.test(input)) return /^t/i.test(input);
    if (typeOid === 17 && /^\\x(?:[0-9a-f]{2})*$/i.test(input)) return Buffer.from(input.slice(2), 'hex');
    return input;
  }
  // pg sends Buffer parameters in binary format with the OID left unspecified.
  if (typeOid === 0 || typeOid === 17) return value;
  if (typeOid === 25 || typeOid === 1043) return codec.decode(value);
  if (typeOid === 16 && value.length === 1) return value[0] !== 0;
  if (typeOid === 20 && value.length === 8) return value.readBigInt64BE();
  if (typeOid === 21 && value.length === 2) return value.readInt16BE();
  if (typeOid === 23 && value.length === 4) return value.readInt32BE();
  if (typeOid === 700 && value.length === 4) return value.readFloatBE();
  if (typeOid === 701 && value.length === 8) return value.readDoubleBE();
  throw new PostgresError('Unsupported binary parameter for type ' + typeOid, { code: '0A000' });
}

function result(value: QueryResult, connection: Connection): WireResult {
  const { command, affectedRows, columns, rows } = value;
  const transactionStatus = connection.inTransaction ? 'T' : 'I';
  if (!columns.length) {
    const commandTag =
      command === 'INSERT'
        ? 'INSERT 0 ' + affectedRows
        : ['UPDATE', 'DELETE', 'COPY'].includes(command)
          ? command + ' ' + affectedRows
          : command;
    return { commandTag, transactionStatus };
  }
  return {
    transactionStatus,
    commandTag: command === 'SELECT' ? 'SELECT ' + rows.length : command,
    columns: columns.map(column),
    rows: rows.map((row) => columns.map(({ name }) => (row[name] == null ? null : text(row[name])))),
  };
}

const states: Record<string, string> = {
  ACCESS: '42501',
  CATALOG: '42P01',
  SYNTAX: '42601',
  PARAMETER: '08P01',
  TYPE: '42804',
  DATA: '22000',
  TRANSACTION: '25000',
  CONFLICT: '40001',
  UNSUPPORTED: '0A000',
  CANCELLED: '57014',
};

export async function startPostgresServer(db: Firebolt, options: PostgresOptions = {}) {
  const { host = '127.0.0.1', port = 0, authentication, ...transport } = options;
  if (!authentication && !['127.0.0.1', 'localhost', '::1'].includes(host))
    throw new TypeError('Choose an authentication mode for a network listener');
  const sessions = new WeakMap<SessionContext, Connection>();
  const server = createPostgresProtocolServer({
    ...transport,
    host,
    port,
    authentication: authentication ?? { mode: 'trust' },
    onConnect(context) {
      try {
        sessions.set(context, db.connect({ database: context.database, allowFiles: false }));
      } catch (error) {
        if (error instanceof FireboltError)
          throw new PostgresError(error.message, { code: '3D000', severity: 'FATAL' });
        throw error;
      }
    },
    async onClose(context) {
      await sessions.get(context)?.close();
    },
    async execute({ context, input, signal }) {
      const connection = sessions.get(context)!;
      try {
        let sql = input.query;
        if (context.transactionStatus === 'E') {
          const tokens = tokenize(sql);
          const first = tokens[0]?.key;
          if (first !== 'ROLLBACK' && first !== 'COMMIT')
            throw new PostgresError('Roll back the failed transaction before continuing', { code: '25P02' });
          if (first === 'COMMIT') sql = 'ROLLBACK ' + render(tokens.slice(1));
        }
        if (input.mode === 'simple') {
          const results = await connection.exec(sql, undefined, { signal });
          return results.map((r) => result(r, connection));
        }
        const params: Parameters = input.parameters.map((p) => parameter(p, context));
        return result(await connection.query(sql, params, { signal }), connection);
      } catch (error) {
        context.transactionStatus = connection.inTransaction ? 'E' : 'I';
        if (signal.aborted) throw new PostgresError('Query canceled', { code: '57014' });
        if (error instanceof FireboltError)
          throw new PostgresError(error.message, { code: states[error.code] ?? '42000' });
        throw error;
      }
    },
  });
  const address = await server.listen();
  if (!address || typeof address === 'string') {
    await server.close();
    throw new TypeError('Expected a TCP address');
  }
  return { port: address.port, close: () => server.close() };
}

export type PostgresServer = Awaited<ReturnType<typeof startPostgresServer>>;
