import { DataType as D, type Interval, type SessionContext, udf } from 'datafusion-typescript';
import { cast, Scalar } from 'datafusion-typescript/arrow';
import { signature } from 'datafusion-typescript/engine';
import { ddlType } from './catalog.js';
import { fail } from './types.js';

export const tick = new Map([
  ['microsecond', 1n],
  ['millisecond', 1000n],
  ['second', 1000000n],
  ['minute', 60000000n],
  ['hour', 3600000000n],
  ['day', 86400000000n],
  ['week', 604800000000n],
]);

export const months = new Map([
  ['month', 1n],
  ['quarter', 3n],
  ['year', 12n],
  ['decade', 120n],
  ['century', 1200n],
  ['millennium', 12000n],
]);

// Count boundaries crossed. The week containing the Unix epoch began three days earlier.
function boundary(unit: string, us: bigint): bigint {
  const size = tick.get(unit);
  if (size) {
    if (unit === 'week') us += 3n * tick.get('day')!;
    return us / size - (us % size < 0n ? 1n : 0n);
  }
  const d = new Date(Number(boundary('day', us)) * 86400000);
  const year = d.getUTCFullYear() - (unit === 'century' || unit === 'millennium' ? 1 : 0);
  return BigInt(Math.floor((year * 12 + d.getUTCMonth()) / Number(months.get(unit)!)));
}

// V8 provides the original number token to JSON.parse. Keep its digits when
// the requested subdocument contains a BIGINT or a high-precision decimal.
const json = JSON as JSON & { rawJSON: (s: string) => object; isRawJSON: (v: unknown) => boolean };

function parse(s: string): unknown {
  try {
    return JSON.parse(s, (_key: string, value: unknown, context?: { source?: string }) =>
      typeof value === 'number' && context?.source ? json.rawJSON(context.source) : value,
    );
  } catch (error) {
    if (error instanceof SyntaxError) return undefined;
    throw error;
  }
}

function object(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === 'object' && !json.isRawJSON(v);
}

function pointer(s: string, path: string) {
  let v = parse(s);
  if (path === '') return v;
  if (!path.startsWith('/')) return undefined;
  for (const item of path.slice(1).split('/')) {
    if (/~(?![01])/.test(item) || !object(v)) return undefined;
    const key = item.replaceAll('~1', '/').replaceAll('~0', '~');
    if (Array.isArray(v) && !/^(0|[1-9]\d*)$/.test(key)) return undefined;
    if (!Object.hasOwn(v, key)) return undefined;
    v = v[key];
  }
  return v;
}

function scalar(v: unknown) {
  if (v == null || object(v)) return null;
  return typeof v === 'string' ? v : JSON.stringify(v);
}

const text = D.Utf8,
  list = D.List(text);

const functions = [
  udf({ name: 'is_finite', args: [D.Float64], returns: D.Boolean, run: (x) => Number.isFinite(x) }),
  udf({ name: 'is_infinite', args: [D.Float64], returns: D.Boolean, run: (x) => Math.abs(x) === Infinity }),
  udf({
    name: 'url_encode',
    args: [text],
    returns: text,
    run: (s) =>
      encodeURIComponent(s).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase()),
  }),
  udf({ name: 'url_decode', args: [text], returns: text, run: (s) => decodeURIComponent(s) }),
  udf({
    name: '__fb_interval',
    args: [text, D.Int64],
    integers: 'bigint',
    returns: D.Interval('MonthDayNano'),
    run: (unit, q) =>
      (months.has(unit) ? BigInt(q) * months.get(unit)! + ' month' : q + ' ' + unit) as Interval,
  }),
  udf({
    name: '__fb_diff',
    args: [text, D.Int64, D.Int64],
    integers: 'bigint',
    returns: D.Int64,
    run: (unit, a, b) => boundary(unit, BigInt(b)) - boundary(unit, BigInt(a)),
  }),
  udf({
    name: '__fb_offset',
    args: [D.Int64],
    returns: D.Int64,
    run: (n) => (n > 0 ? n : fail('DATA', 'ARRAY_SLICE offset must be positive')),
  }),
  udf({
    name: '__fb_end',
    args: [D.Int64, D.Int64],
    returns: D.Int64,
    run: (offset, n) => (n >= 0 ? offset + n - 1 : fail('DATA', 'ARRAY_SLICE length must be non-negative')),
  }),
  udf({
    name: 'json_extract',
    aliases: ['json_pointer_extract'],
    args: [text, text],
    returns: text,
    run: (s, p) => {
      const v = pointer(s, p);
      return v == null ? null : JSON.stringify(v);
    },
  }),
  udf({
    name: 'json_extract_array',
    aliases: ['json_pointer_extract_array'],
    args: [text, text],
    returns: list,
    run: (s, p) => {
      const v = pointer(s, p);
      return Array.isArray(v) ? v.map((x) => JSON.stringify(x)) : null;
    },
  }),
  udf({
    name: 'json_pointer_extract_text',
    args: [text, text],
    returns: text,
    run: (s, p) => {
      const v = pointer(s, p);
      return typeof v === 'string' ? v : null;
    },
  }),
  udf({
    name: 'json_pointer_extract_keys',
    args: [text, text],
    returns: list,
    run: (s, p) => {
      const v = pointer(s, p);
      return object(v) && !Array.isArray(v) ? Object.keys(v) : null;
    },
  }),
  udf({
    name: 'json_pointer_extract_values',
    args: [text, text],
    returns: list,
    run: (s, p) => {
      const v = pointer(s, p);
      return object(v) && !Array.isArray(v) ? Object.values(v).map((x) => JSON.stringify(x)) : null;
    },
  }),
  udf({ name: 'json_value', args: [text], returns: text, run: (s) => scalar(parse(s)) }),
  udf({
    name: 'json_value_array',
    args: [text],
    returns: list,
    run: (s) => {
      const v = parse(s);
      return Array.isArray(v) && !v.some(object) ? v.map(scalar) : null;
    },
  }),
  udf({ name: 'json_is_valid', args: [text], returns: D.Boolean, run: (s) => parse(s) !== undefined }),
  udf({
    name: 'json_array_length',
    args: [text],
    returns: D.Int32,
    run: (s) => {
      const v = parse(s);
      return Array.isArray(v) ? v.length : fail('DATA', 'Expected a JSON array');
    },
  }),
  udf({
    name: 'json_typeof',
    aliases: ['jsonb_typeof'],
    args: [text],
    returns: text,
    run: (s) => {
      const v = parse(s);
      if (v === undefined) fail('DATA', 'Invalid JSON value');
      return v === null ? 'null' : Array.isArray(v) ? 'array' : json.isRawJSON(v) ? 'number' : typeof v;
    },
  }),
];

export function registerFunctions(ctx: SessionContext, database: string): void {
  // This parser mode supports SQL lambdas, quoted identifiers and array casts together.
  ctx.set('sql_parser.dialect', 'duckdb');
  for (const f of functions) ctx.register(f);
  ctx.register(udf({ name: 'current_database', args: [], returns: text, run: () => database }));
  const scalar = ctx.state.functions.scalar;
  scalar.add({
    name: 'typeof',
    signature: signature.signature(signature.sig.any(1)),
    returnType: () => text,
    invoke: ([arg]) => Scalar.utf8(ddlType(arg.type).toLowerCase()),
  });
  // Firebolt preserves DATE for DATE_TRUNC. The base kernel works on timestamps.
  const trunc = scalar.get('date_trunc')!;
  scalar.add({
    name: 'date_trunc',
    signature: signature.signature(signature.sig.userDefined),
    coerceTypes: (types) =>
      types.length === 2 && types[1].kind === 'Date32'
        ? [text, D.Date32]
        : signature.coerceArguments(trunc, types),
    returnType: (a) => (a.types[1].kind === 'Date32' ? D.Date32 : trunc.returnType(a)),
    invoke: ([unit, value], ctx) =>
      value.type.kind === 'Date32'
        ? cast(trunc.invoke([unit, cast(value, D.Timestamp('Microsecond'))], ctx), D.Date32)
        : trunc.invoke([unit, value], ctx),
  });
}
