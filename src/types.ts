export type Row = Record<string, unknown>;
export type Parameters = readonly unknown[] | Readonly<Record<string, unknown>>;

export interface Column {
  name: string;
  type: string;
  nullable: boolean;
}

export interface QueryStatistics {
  /** Execution time in seconds. */
  elapsed: number;
  /** Base rows or materialized groups visited by table scans. */
  rowsRead: number;
  indexes: string[];
}

export interface QueryResult<T extends object = Row> {
  command: string;
  columns: Column[];
  rows: T[];
  affectedRows: number;
  statistics: QueryStatistics;
}

export class FireboltError extends Error {
  override readonly name = 'FireboltError';
  constructor(
    readonly code: string,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

export function fail(code: string, message: string): never {
  throw new FireboltError(code, message);
}

export function result(command: string, affectedRows = 0): QueryResult {
  return {
    command,
    columns: [],
    rows: [],
    affectedRows,
    statistics: { elapsed: 0, rowsRead: 0, indexes: [] },
  };
}

export function safeValue(value: unknown): unknown {
  if (typeof value === 'bigint' && Number.isSafeInteger(Number(value))) return Number(value);
  if (Array.isArray(value)) return value.map(safeValue);
  return value;
}

export function json(value: unknown): string {
  return JSON.stringify(value, (_, v) =>
    typeof v === 'bigint'
      ? v.toString()
      : v instanceof Uint8Array
        ? '\\x' + Buffer.from(v).toString('hex')
        : v,
  );
}
