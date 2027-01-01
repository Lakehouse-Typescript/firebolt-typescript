#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { text } from 'node:stream/consumers';
import { parseArgs } from 'node:util';
import type { Firebolt } from './database.js';
import { tokenize } from './sql.js';
import { FireboltError, json } from './types.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'firebolt-typescript' ? invokedName : 'firebolt-ts';

const help = `Usage: ${cliName} [options]

  -c, --command SQL       Execute SQL text
  -f, --file PATH         Read a SQL file, or - for standard input
      --json              Print each result set as one JSON array
      --data-dir PATH     Store the catalog and tables locally
      --database NAME     Choose a database (default firebolt)
      --server            Serve SQL on the loopback interface
      --port PORT         HTTP port (default 3473, 0 for an available port)
      --pg-port PORT      Also serve PostgreSQL (0 for an available port)
  -h, --help              Show this help
  -v, --version           Print the installed version

Pipe SQL through standard input or start an interactive shell.
End interactive statements with a semicolon and type .quit to exit.

Example:
  ${cliName} -c "SELECT 1 AS id" --json`;

function port(value: string) {
  if (!/^\d+$/.test(value) || Number(value) > 65535) throw new Error('Expected a port from 0 to 65535');
  return Number(value);
}

function cell(value: unknown): string {
  if (value === null) return 'NULL';
  if (typeof value === 'object') return json(value);
  return String(value)
    .replaceAll('\\', '\\\\')
    .replaceAll('\t', '\\t')
    .replaceAll('\n', '\\n')
    .replaceAll('\r', '\\r');
}

async function run(db: Firebolt, sql: string, asJson: boolean, signal: AbortSignal) {
  for (const { command, affectedRows, columns, rows } of await db.exec(sql, undefined, { signal })) {
    if (!columns.length) {
      if (!asJson) console.log(command + (affectedRows ? ' ' + affectedRows : ''));
    } else if (asJson) {
      console.log(json(rows));
    } else {
      console.log(columns.map((c) => cell(c.name)).join('\t'));
      for (const row of rows) console.log(columns.map((c) => cell(row[c.name])).join('\t'));
    }
  }
}

function report(error: unknown) {
  const code = error instanceof FireboltError ? error.code : 'Error';
  console.error(code + ': ' + (error instanceof Error ? error.message : String(error)));
}

async function interactive(db: Firebolt, asJson: boolean, signal: AbortSignal) {
  const rl = createInterface({ input: process.stdin, output: process.stderr, signal });
  let sql = '';
  let current = new AbortController();
  function prompt() {
    rl.setPrompt(sql ? '    ...> ' : db.database + '> ');
    rl.prompt();
  }
  rl.on('SIGINT', () => {
    current.abort();
    current = new AbortController();
    sql = '';
    process.stderr.write('\n');
    prompt();
  });
  prompt();
  try {
    for await (const line of rl) {
      const entry = line.trim();
      if (!sql && ['.quit', '.exit', '\\q'].includes(entry)) break;
      if (!sql && entry === '.help') console.error(help);
      else {
        sql += line + '\n';
        try {
          const tokens = tokenize(sql);
          if (!tokens.length) sql = '';
          else if (tokens.at(-1)?.key === ';') {
            const complete = sql;
            sql = '';
            await run(db, complete, asJson, AbortSignal.any([current.signal, signal]));
          }
        } catch (error) {
          if (!(sql && error instanceof FireboltError && error.message.startsWith('Unterminated'))) {
            report(error);
            sql = '';
          }
        }
      }
      prompt();
    }
    if (sql && !signal.aborted) await run(db, sql, asJson, signal);
  } finally {
    rl.close();
  }
}

async function serve(db: Firebolt, httpPort: number, pgPort: number | undefined, signal: AbortSignal) {
  const { startHttpServer, startPostgresServer } = await import('./index.js');
  const http = await startHttpServer(db, { port: httpPort });
  let pg: Awaited<ReturnType<typeof startPostgresServer>> | undefined;
  try {
    if (pgPort !== undefined) pg = await startPostgresServer(db, { port: pgPort });
    console.log('HTTP ' + http.url);
    if (pg)
      console.log('PostgreSQL postgresql://127.0.0.1:' + pg.port + '/' + encodeURIComponent(db.database));
    if (!signal.aborted)
      await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }));
  } finally {
    await Promise.all([http.close(), pg?.close()]);
  }
}

async function main() {
  const { values, tokens } = parseArgs({
    tokens: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      version: { type: 'boolean', short: 'v' },
      command: { type: 'string', short: 'c', multiple: true },
      file: { type: 'string', short: 'f', multiple: true },
      json: { type: 'boolean', default: false },
      'data-dir': { type: 'string' },
      database: { type: 'string' },
      server: { type: 'boolean' },
      port: { type: 'string' },
      'pg-port': { type: 'string' },
    },
  });
  if (values.help) return console.log(help);
  if (values.version) {
    const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));
    return console.log(pkg.name, pkg.version);
  }
  const actions = tokens.flatMap((t) =>
    t.kind === 'option' && (t.name === 'command' || t.name === 'file')
      ? [{ file: t.name === 'file', value: t.value! }]
      : [],
  );
  if (values.server && actions.length) throw new Error('Choose either --server or SQL input');
  if (!values.server && (values.port !== undefined || values['pg-port'] !== undefined))
    throw new Error('Use --server with port options');
  const httpPort = port(values.port ?? '3473');
  const pgPort = values['pg-port'] === undefined ? undefined : port(values['pg-port']);
  const controller = new AbortController();
  const signal = controller.signal;
  const stop = () => controller.abort();
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  try {
    const { open } = await import('./database.js');
    await using db = await open({ directory: values['data-dir'], database: values.database });
    if (signal.aborted) return;
    if (values.server) return await serve(db, httpPort, pgPort, signal);
    if (!actions.length && process.stdin.isTTY) return await interactive(db, values.json, signal);
    if (!actions.length) actions.push({ file: true, value: '-' });
    signal.addEventListener('abort', () => process.stdin.destroy(), { once: true });
    for (const { file, value } of actions) {
      const sql = !file
        ? value
        : value === '-'
          ? await text(process.stdin)
          : await readFile(value, { encoding: 'utf8', signal });
      await run(db, sql, values.json, signal);
    }
  } finally {
    process.off('SIGINT', stop);
    process.off('SIGTERM', stop);
  }
}

main().catch((error) => {
  if (error?.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    console.error(error.message.split('. To specify a positional argument')[0] + `\nRun ${cliName} --help for usage.`);
  } else report(error);
  process.exitCode = 1;
});
