import { fail, type Parameters } from './types.js';

export interface Token {
  raw: string;
  key: string;
  value: string;
  kind: 'word' | 'id' | 'string' | 'number' | 'symbol' | 'param';
}

export const quote = (id: string) => '"' + id.replaceAll('"', '""') + '"';

export function identifier(t?: Token): string {
  if (t?.kind === 'word') return t.value.toLowerCase();
  if (t?.kind !== 'id' || !t.value) fail('SYNTAX', 'Expected an identifier');
  return t.value;
}

const pattern =
  /\s+|--[^\r\n]*|\/\*|'(?:''|[^'])*'|"(?:""|[^"])*"|\$[\p{L}\p{N}_]+|::|:[\p{L}_][\p{L}\p{N}_]*|\?|[\p{L}_][\p{L}\p{N}_$]*|(?:\d+\.?\d*|\.\d+)(?:[Ee][+-]?\d+)?|->>|->|=>|:=|!=|<>|<=|>=|\|\||&&|<<|>>|\*\*|[^'"]/uy;

export function tokenize(sql: string): Token[] {
  const out: Token[] = [];
  let pos = 0;
  while (pos < sql.length) {
    pattern.lastIndex = pos;
    const raw = pattern.exec(sql)?.[0];
    if (!raw) fail('SYNTAX', 'Unterminated quote at character ' + (pos + 1));
    pos += raw.length;
    if (/^\s/.test(raw) || raw.startsWith('--')) continue;
    if (raw === '/*') {
      let depth = 1;
      while (depth && pos < sql.length) {
        const pair = sql.slice(pos, pos + 2);
        if (pair === '/*' || pair === '*/') {
          depth += pair === '/*' ? 1 : -1;
          pos += 2;
        } else pos++;
      }
      if (depth) fail('SYNTAX', 'Unterminated block comment');
      continue;
    }
    const first = raw[0];
    if (first === "'" || first === '"') {
      out.push({
        raw,
        key: raw,
        kind: first === "'" ? 'string' : 'id',
        value: raw.slice(1, -1).replaceAll(first + first, first),
      });
    } else {
      const kind = /^[\p{L}_]/u.test(raw)
        ? 'word'
        : /^\d|^\.\d/.test(raw)
          ? 'number'
          : /^(?:\$|:[\p{L}_]|\?)/u.test(raw)
            ? 'param'
            : 'symbol';
      out.push({ raw, kind, key: kind === 'word' ? raw.toUpperCase() : raw, value: raw });
    }
  }
  return out;
}

export function render(ts: Token[]): string {
  return ts.map((t) => t.raw).join(' ');
}

const pairs = new Map([
  ['(', ')'],
  ['[', ']'],
]);
export function matching(ts: Token[], i: number): number {
  if (!pairs.has(ts[i]?.key)) fail('SYNTAX', 'Expected an opening bracket');
  const stack: string[] = [];
  for (; i < ts.length; i++) {
    const k = ts[i].key;
    if (pairs.has(k)) stack.push(pairs.get(k)!);
    else if (k === ')' || k === ']') {
      if (stack.pop() !== k) fail('SYNTAX', 'Mismatched brackets');
      if (!stack.length) return i;
    }
  }
  fail('SYNTAX', 'Unclosed bracket');
}

export function split(ts: Token[], separator = ','): Token[][] {
  const parts: Token[][] = [];
  let first = 0;
  for (let i = 0; i < ts.length; i++) {
    const k = ts[i].key;
    if (pairs.has(k)) i = matching(ts, i);
    else if (k === ')' || k === ']') fail('SYNTAX', 'Unexpected ' + k);
    else if (k === separator) {
      parts.push(ts.slice(first, i));
      first = i + 1;
    }
  }
  parts.push(ts.slice(first));
  return parts;
}

export function literal(value: unknown): string {
  if (value === null) return 'NULL';
  if (typeof value === 'string') return "'" + value.replaceAll("'", "''") + "'";
  if (typeof value === 'boolean' || typeof value === 'bigint') return String(value);
  if (typeof value === 'number' && Number.isFinite(value)) {
    if (Number.isInteger(value) && !Number.isSafeInteger(value))
      fail('PARAMETER', 'Pass large integers as bigint');
    return String(value);
  }
  if (value instanceof Date && Number.isFinite(value.getTime()))
    return 'TIMESTAMPTZ ' + literal(value.toISOString());
  if (value instanceof Uint8Array) return "decode('" + Buffer.from(value).toString('hex') + "','hex')";
  if (Array.isArray(value)) return '[' + Array.from(value, literal).join(', ') + ']';
  fail('PARAMETER', 'Expected a finite number, bigint, string, boolean, date, bytes, array or null');
}

export function bind(sql: string, params?: Parameters): Token[][] {
  const tokens = tokenize(sql);
  const values = new Map(Object.entries(params ?? {}));
  let i = 0;
  const used = new Set<string>();
  const bound = tokens.flatMap((t) => {
    if (t.kind !== 'param') return [t];
    const name = t.raw === '?' ? String(++i) : t.raw.slice(1);
    const key = Array.isArray(params)
      ? String(Number(name) - 1)
      : ([t.raw, name, '$' + name].find((k) => values.has(k)) ?? name);
    if (!values.has(key)) fail('PARAMETER', 'Missing value for ' + t.raw);
    used.add(key);
    return tokenize(literal(values.get(key)));
  });
  if (values.size !== used.size) fail('PARAMETER', 'Unused query parameter');
  return split(bound, ';').filter((s) => s.length);
}

export class Cursor {
  pos = 0;
  constructor(readonly tokens: Token[]) {}
  get key() {
    return this.tokens[this.pos]?.key ?? '';
  }
  get done() {
    return this.pos >= this.tokens.length;
  }
  get rest() {
    return this.tokens.slice(this.pos);
  }
  eat(...keys: string[]) {
    if (!keys.every((k, i) => this.tokens[this.pos + i]?.key === k)) return false;
    this.pos += keys.length;
    return true;
  }
  expect(...keys: string[]) {
    if (!this.eat(...keys))
      fail('SYNTAX', 'Expected ' + keys.join(' ') + ' near ' + (this.key || 'end of statement'));
  }
  next(): Token {
    return this.tokens[this.pos++] ?? fail('SYNTAX', 'Unexpected end of statement');
  }
  id() {
    return identifier(this.next());
  }
  table(database: string) {
    let name = this.id();
    if (this.eat('.')) {
      if (name === database && this.tokens[this.pos + 1]?.key === '.') {
        name = this.id();
        this.expect('.');
      }
      if (name !== 'public') fail('CATALOG', 'Unknown schema ' + name);
      name = this.id();
    }
    return name;
  }
  group() {
    const start = this.pos;
    this.expect('(');
    this.pos = matching(this.tokens, start) + 1;
    return this.tokens.slice(start + 1, this.pos - 1);
  }
  end() {
    if (!this.done) fail('SYNTAX', 'Unexpected ' + this.key);
  }
}
