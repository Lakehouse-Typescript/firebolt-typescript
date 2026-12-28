import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import pg from 'pg';

const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
function run(args, input = '', status = 0) {
  const result = spawnSync(process.execPath, [cli, ...args], { encoding: 'utf8', input, timeout: 30_000 });
  assert.ifError(result.error);
  assert.equal(result.status, status, result.stderr);
  if (!status) assert.equal(result.stderr, '');
  return status ? result.stderr : result.stdout.trimEnd();
}

async function temporary(t) {
  const dir = await mkdtemp(join(tmpdir(), 'firebolt-cli-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

test('help, package version, and clear failures for incompatible flags', async () => {
  const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));
  assert.match(run(['--help']), /--data-dir/);
  assert.equal(run(['--version']), pkg.name + ' ' + pkg.version);
  assert.match(run(['--server', '--port', '65536'], '', 1), /port/);
  assert.match(run(['--server', '-c', 'SELECT 1'], '', 1), /--server/);
});

test('stdin and ordered command or file inputs preserve quoted semicolons and exact JSON integers', async (t) => {
  const dir = await temporary(t);
  const file = join(dir, 'load.sql');
  await writeFile(file, "INSERT INTO t VALUES (9007199254740993, 'tea; café');\n");
  const output = run(
    [
      '--json',
      '-c',
      'CREATE TABLE t (id BIGINT, label TEXT)',
      '--file',
      file,
      '-f',
      '-',
      '--command',
      'SELECT * FROM t WHERE id=0',
    ],
    'SELECT * FROM t;',
  );
  assert.deepEqual(
    output.split('\n').map((line) => JSON.parse(line)),
    [[{ id: '9007199254740993', label: 'tea; café' }], []],
  );
  assert.equal(run([], 'SELECT\n 42 AS answer,\n NULL AS missing;'), 'answer\tmissing\n42\tNULL');
});

test('data directories survive multiple invocations, errors and startup failures', async (t) => {
  const dir = await temporary(t);
  const args = ['--data-dir', dir, '--json'];
  assert.equal(
    run([
      ...args,
      '-c',
      'CREATE DATABASE shop; USE DATABASE shop; CREATE TABLE prices (n INT); INSERT INTO prices VALUES (9)',
    ]),
    '',
  );
  args.push('--database', 'shop');
  assert.match(run([...args, '-c', 'SELECT * FROM missing'], '', 1), /missing/i);
  const listener = createServer().listen(0, '127.0.0.1');
  await once(listener, 'listening');
  try {
    const error = run(
      [...args, '--server', '--port', '0', '--pg-port', String(listener.address().port)],
      '',
      1,
    );
    assert.match(error, /EADDRINUSE|already in use/);
  } finally {
    listener.close();
  }
  assert.deepEqual(JSON.parse(run([...args, '-c', 'SELECT n FROM prices'])), [{ n: 9 }]);
});

test('ephemeral HTTP and PostgreSQL listeners share data and release the catalog on SIGTERM', async (t) => {
  const dir = await temporary(t);
  const server = spawn(
    process.execPath,
    [cli, '--data-dir', dir, '--server', '--port', '0', '--pg-port', '0'],
    { timeout: 30_000 },
  );
  const done = once(server, 'close');
  t.after(async () => {
    server.kill('SIGKILL');
    await done;
  });
  let errors = '';
  server.stderr.on('data', (chunk) => {
    errors += chunk;
  });
  const lines = [];
  for await (const line of createInterface({ input: server.stdout })) {
    lines.push(line);
    if (lines.length === 2) break;
  }
  assert.equal(lines.length, 2, errors);
  assert.match(lines[0], /^HTTP http:\/\/127\.0\.0\.1:\d+$/);
  assert.match(lines[1], /^PostgreSQL postgresql:\/\/127\.0\.0\.1:\d+\/firebolt$/);
  const url = lines[0].split(' ')[1];
  const response = await fetch(url, { method: 'POST', body: 'CREATE TABLE counters (n INT)' });
  assert.equal(response.status, 200, await response.text());
  const client = new pg.Client({ connectionString: lines[1].split(' ')[1] });
  await client.connect();
  try {
    await client.query('INSERT INTO counters VALUES ($1)', [12]);
  } finally {
    await client.end();
  }
  const rows = await fetch(url + '/?output_format=JSON_Compact', {
    method: 'POST',
    body: 'SELECT n FROM counters',
  });
  assert.deepEqual((await rows.json()).data, [[12]]);
  server.kill('SIGTERM');
  assert.deepEqual(await done, [0, null], errors);
  assert.equal(run(['--data-dir', dir, '-c', 'SELECT n FROM counters']), 'n\n12');
});
