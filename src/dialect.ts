import { DataType as D, type Interval, type SessionContext, udf } from 'datafusion-typescript';
import { cast, Scalar } from 'datafusion-typescript/arrow';
import { signature } from 'datafusion-typescript/engine';
import { ddlType } from './catalog.js';
import { literal, matching, split, tokenize, type Token } from './sql.js';
import { fail } from './types.js';

const tick = new Map([
  ['microsecond', 1n],
  ['millisecond', 1000n],
  ['second', 1000000n],
  ['minute', 60000000n],
  ['hour', 3600000000n],
  ['day', 86400000000n],
  ['week', 604800000000n],
]);
const months = new Map([
  ['month', 1n],
  ['quarter', 3n],
  ['year', 12n],
  ['decade', 120n],
  ['century', 1200n],
  ['millennium', 12000n],
]);

function unit(ts: Token[]) {
  const name = ts[0]?.value.toLowerCase();
  if (ts.length !== 1 || ts[0].kind !== 'string' || !(tick.has(name) || months.has(name)))
    fail('SYNTAX', "Expected a date unit such as 'day' or 'month'");
  return name;
}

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

const formatCodes: Record<string, string> = {
  YYYY: '%Y',
  YY: '%y',
  IYYY: '%G',
  IW: '%V',
  MONTH: '%B',
  MON: '%b',
  MM: '%m',
  DDD: '%j',
  DD: '%d',
  DAY: '%A',
  DY: '%a',
  HH24: '%H',
  HH12: '%I',
  HH: '%I',
  MI: '%M',
  SS: '%S',
  MS: '%3f',
  US: '%6f',
  AM: '%p',
  PM: '%p',
};
function dateFormat(format: string) {
  if (format.includes('%')) return format;
  return format.replace(
    /"[^"]*"|IYYY|YYYY|YY|IW|MONTH|MON|MM|DDD|DD|DAY|DY|HH24|HH12|HH|MI|SS|MS|US|AM|PM/gi,
    (code) => (code.startsWith('"') ? code.slice(1, -1) : formatCodes[code.toUpperCase()]),
  );
}

const aliases = new Map([
  ['APPROX_COUNT_DISTINCT', 'approx_distinct'],
  ['HLL_COUNT_DISTINCT', 'approx_distinct'],
  ['APPROX_PERCENTILE', 'approx_percentile_cont'],
  ['VARIANCE_POP', 'var_pop'],
  ['VARIANCE_SAMP', 'var_samp'],
  ['IFNULL', 'coalesce'],
  ['INDEX_OF', 'array_position'],
  ['ARRAY_UPPER', 'array_length'],
  ['GEN_RANDOM_UUID_TEXT', 'uuid'],
  ['SIGN', 'signum'],
  ['VECTOR_ADD', 'array_add'],
  ['VECTOR_SUBTRACT', 'array_subtract'],
  ['VECTOR_INNER_PRODUCT', 'inner_product'],
  ['VECTOR_EUCLIDEAN_DISTANCE', 'array_distance'],
  ['VECTOR_COSINE_DISTANCE', 'cosine_distance'],
]);

// A one-column table function inherits its table alias as the column name.
// Track FROM lists before splitting nested arguments on commas.
const clauseEnd = new Set([
  'WHERE',
  'GROUP',
  'ORDER',
  'LIMIT',
  'OFFSET',
  'FETCH',
  'HAVING',
  'QUALIFY',
  'UNION',
  'INTERSECT',
  'EXCEPT',
  'WINDOW',
]);
const joinWords = new Set(['JOIN', 'INNER', 'LEFT', 'RIGHT', 'FULL', 'CROSS', 'NATURAL', 'ON', 'USING']);
function tableAliases(tokens: Token[]) {
  const names = new Map<Token, string>();
  const from = [false];
  for (let i = 0; i < tokens.length; i++) {
    const t = tokens[i];
    if (t.key === '(' || t.key === '[') from.push(false);
    else if (t.key === ')' || t.key === ']') from.pop();
    else if (t.key === 'FROM') from[from.length - 1] = true;
    else if (clauseEnd.has(t.key)) from[from.length - 1] = false;
    else if ((t.key === 'GENERATE_SERIES' || t.key === 'UNNEST') && tokens[i + 1]?.key === '(') {
      const prev = tokens[i - 1]?.key;
      if (prev !== 'FROM' && prev !== 'JOIN' && prev !== 'LATERAL' && !(prev === ',' && from.at(-1)))
        continue;
      const after = matching(tokens, i + 1) + 1;
      const alias = tokens[after + (tokens[after]?.key === 'AS' ? 1 : 0)];
      const named =
        alias?.kind === 'id' ||
        (alias?.kind === 'word' && !clauseEnd.has(alias.key) && !joinWords.has(alias.key));
      names.set(t, named ? alias.raw : '"?column?"');
    }
  }
  return names;
}

function seriesArguments(parts: Token[][]) {
  const ordered: Token[][] = [];
  for (const [i, part] of parts.entries()) {
    const named = part[1]?.key === '=>';
    const pos = named ? ['START', 'STOP', 'STEP'].indexOf(part[0].key) : i;
    if (pos < 0 || pos > 2 || ordered[pos] !== undefined)
      fail('SYNTAX', 'Expected GENERATE_SERIES(start, stop[, step])');
    ordered[pos] = named ? part.slice(2) : part;
  }
  if (!ordered[0]?.length || !ordered[1]?.length || ordered[2]?.length === 0)
    fail('SYNTAX', 'Expected GENERATE_SERIES(start, stop[, step])');
  return ordered;
}

function series(args: string[], column: string | undefined) {
  // The table kernel accepts BIGINT bounds. Firebolt returns INT for INT inputs.
  const explicit = /(::\s*(?:INT|INTEGER|INT4)|\bAS\s+(?:INT|INTEGER|INT4)\s*\))$/i;
  const integer = args.every((arg) => {
    if (explicit.test(arg)) return true;
    const n = Number(arg.replaceAll(' ', ''));
    return /^[+-]?\s*\d+$/.test(arg) && n >= -2147483648 && n <= 2147483647;
  });
  const values = args.map((arg) => (explicit.test(arg) ? 'CAST(' + arg + ' AS BIGINT)' : arg));
  const fn = 'generate_series(' + values.join(', ') + ')';
  const value = column ? 'value' : 'unnest(' + fn + ')';
  const typed = integer ? 'CAST(' + value + ' AS INTEGER)' : value;
  return column ? '(SELECT ' + typed + ' AS ' + column + ' FROM ' + fn + ')' : typed;
}

// Only unquoted calls are rewritten. Nested arguments stay intact, including
// array literals, scalar subqueries, casts and commas inside strings.
function rewrite(tokens: Token[], tables: Map<Token, string>, nestedType = false): string {
  const out: string[] = [];
  for (let i = 0; i < tokens.length; i++) {
    const t = tokens[i];
    if (t.key === 'LOCALTIMESTAMP' && tokens[i + 1]?.key !== '(') {
      out.push('CAST(current_timestamp AS TIMESTAMP(6))');
    } else if (t.kind === 'word' && tokens[i + 1]?.key === '(' && tokens[i - 1]?.key !== '.') {
      const end = matching(tokens, i + 1);
      const body = tokens.slice(i + 2, end);
      const parts = body.length ? split(body) : [];
      const arrayType =
        t.key === 'ARRAY' && (nestedType || tokens[i - 1]?.key === 'AS' || tokens[i - 1]?.key === '::');
      const inputs = t.key === 'GENERATE_SERIES' ? seriesArguments(parts) : parts;
      const args = inputs.map((part) => rewrite(part, tables, arrayType));
      const column = tables.get(t);
      if (t.key === 'GENERATE_SERIES') out.push(series(args, column));
      else if (t.key === 'UNNEST' && column && args.length === 1)
        out.push('(SELECT unnest(' + args[0] + ') AS ' + column + ')');
      else if (arrayType && args.length === 1) out.push(args[0] + '[]');
      else if (
        t.key === 'FILTER' &&
        tokens[i - 1]?.key === ')' &&
        body[0]?.key !== 'WHERE' &&
        args.length === 1
      )
        out.push('FILTER (WHERE ' + args[0] + ')');
      else out.push(call(t, parts, args));
      i = end;
    } else out.push(t.raw);
  }
  return out.join(' ');
}

function call(token: Token, parts: Token[][], args: string[]): string {
  const name = token.key;
  const [a, b, c] = args;
  const n = args.length;
  const standard = (fn: string) => fn + '(' + args.join(', ') + ')';
  switch (name) {
    case 'TYPEOF': {
      // Bare literals get their SQL types before the planner widens integers.
      if (n === 1 && parts[0].length === 1 && (parts[0][0].kind === 'string' || parts[0][0].key === 'NULL'))
        return "'unknown'";
      if (n === 1 && /^[+-]?\s*\d+$/.test(a)) {
        const value = Number(a.replaceAll(' ', ''));
        if (value >= -2147483648 && value <= 2147483647) return "'integer'";
      }
      break;
    }
    case 'COUNT_IF':
      if (n === 1) return 'count(CASE WHEN ' + a + ' THEN 1 END)';
      break;
    case 'MAX_BY':
    case 'MIN_BY':
      if (n === 2)
        return (
          'first_value(CASE WHEN (' +
          b +
          ') IS NOT NULL THEN ' +
          a +
          ' END ORDER BY ' +
          b +
          (name === 'MAX_BY' ? ' DESC' : ' ASC') +
          ' NULLS LAST, (' +
          a +
          ') IS NULL)'
        );
      break;
    case 'VECTOR_COSINE_SIMILARITY':
      if (n === 2) return '(1 - ' + standard('cosine_distance') + ')';
      break;
    case 'VECTOR_SQUARED_EUCLIDEAN_DISTANCE':
      if (n === 2) return 'power(' + standard('array_distance') + ', 2)';
      break;
    case 'VECTOR_MANHATTAN_DISTANCE':
      if (n === 2) return 'array_sum(array_transform(' + standard('array_subtract') + ', x -> abs(x)))';
      break;
    case 'MOD':
      if (n === 2) return '((' + a + ') % (' + b + '))';
      break;
    case 'IS_FINITE':
    case 'IS_INFINITE':
      if (n === 1) return name + '(CAST(' + a + ' AS DOUBLE PRECISION))';
      break;
    case 'IF':
      if (n === 3) return '(CASE WHEN ' + a + ' THEN ' + b + ' ELSE ' + c + ' END)';
      break;
    case 'DATE':
      if (n === 1) return 'CAST(' + a + ' AS DATE)';
      break;
    case 'LOCALTIMESTAMP':
      if (n === 0) return 'CAST(current_timestamp AS TIMESTAMP(6))';
      break;
    case 'AGO':
      if (n === 1) return '(current_timestamp - (' + a + '))';
      break;
    case 'DATE_ADD':
      if (n === 3)
        return (
          "(datetrunc('microsecond', " + c + ') + __fb_interval(' + literal(unit(parts[0])) + ', ' + b + '))'
        );
      break;
    case 'DATE_DIFF': {
      const micros = (s: string) => 'CAST(CAST(' + s + ' AS TIMESTAMP(6)) AS BIGINT)';
      if (n === 3) return '__fb_diff(' + literal(unit(parts[0])) + ', ' + micros(b) + ', ' + micros(c) + ')';
      break;
    }
    case 'TO_YYYYMM':
    case 'TO_YYYYMMDD':
      if (n === 1)
        return 'CAST(to_char(' + a + ", '" + (name === 'TO_YYYYMM' ? '%Y%m' : '%Y%m%d') + "') AS INTEGER)";
      break;
    case 'TO_CHAR':
    case 'TO_TIMESTAMP':
    case 'TO_DATE':
      if (n === 2 && parts[1].length === 1 && parts[1][0].kind === 'string')
        return token.raw + '(' + a + ', ' + literal(dateFormat(parts[1][0].value)) + ')';
      break;
    case 'ARRAY_CONTAINS':
      if (n === 2)
        return (
          '(CASE WHEN (' +
          a +
          ') IS NULL THEN NULL ELSE array_position(' +
          a +
          ', ' +
          b +
          ') IS NOT NULL END)'
        );
      break;
    case 'ARRAY_COUNT_DISTINCT':
      if (n === 1)
        return 'CAST(array_length(array_filter(array_distinct(' + a + '), x -> x IS NOT NULL)) AS INT)';
      break;
    case 'ARRAY_COUNT':
      if (n === 1 || n === 2)
        return 'CAST(array_length(array_filter(' + (n === 1 ? a + ', x -> x' : b + ', ' + a) + ')) AS INT)';
      break;
    case 'ARRAY_FILTER':
    case 'ARRAY_TRANSFORM':
    case 'ARRAY_FIRST':
    case 'ARRAY_ANY_MATCH':
    case 'ARRAY_ALL_MATCH':
    case 'TRANSFORM':
    case 'FILTER':
      if (n === 2 && parts[0].some((t) => t.key === '->')) {
        if (name === 'ARRAY_ALL_MATCH')
          return '(NOT array_any_match(array_transform(' + b + ', ' + a + '), x -> NOT x))';
        return (name.startsWith('ARRAY_') ? name : 'ARRAY_' + name) + '(' + b + ', ' + a + ')';
      }
      break;
    case 'ARRAY_REVERSE_SORT':
    case 'ARRAY_SORT':
      if (n === 1)
        return 'array_sort(' + a + ", '" + (name === 'ARRAY_SORT' ? 'ASC' : 'DESC') + "', 'NULLS LAST')";
      break;
    case 'ARRAY_SLICE':
      if (n === 2 || n === 3)
        return (
          'array_slice(' +
          a +
          ', __fb_offset(' +
          b +
          '), ' +
          (n === 2 ? '2147483647' : '__fb_end(' + b + ', ' + c + ')') +
          ')'
        );
      break;
    case 'JSON_EXTRACT':
    case 'JSON_EXTRACT_ARRAY':
      if (n === 3) {
        const syntax = parts[2];
        const value =
          syntax.length === 3 && syntax[0].key === 'PATH_SYNTAX' && syntax[1].key === '=>'
            ? syntax[2]
            : syntax.length === 1
              ? syntax[0]
              : undefined;
        if (value?.key === 'NULL')
          return name === 'JSON_EXTRACT' ? 'CAST(NULL AS TEXT)' : 'CAST(NULL AS TEXT[])';
        if (value?.kind !== 'string' || value.value.toLowerCase() !== 'jsonpointer')
          fail('SYNTAX', 'Expected JSONPointer path syntax');
        return token.raw + '(' + a + ', ' + b + ')';
      }
      break;
  }
  return standard(aliases.get(name) ?? token.raw);
}

export function dialect(sql: string): string {
  const tokens = tokenize(sql);
  return rewrite(tokens, tableAliases(tokens));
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
