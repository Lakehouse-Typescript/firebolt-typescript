import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { copyFile, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';

const run = promisify(execFile);
const temp = await mkdtemp(join(tmpdir(), 'firebolt-consumer-'));
const npm = (args, cwd = temp) => run(process.execPath, [process.env.npm_execpath, ...args], { cwd });
const check = (args) => run(process.execPath, args, { cwd: temp });
try {
  const pack = await npm(['pack', '--ignore-scripts', '--pack-destination', temp, '--json'], process.cwd());
  const [pkg] = JSON.parse(pack.stdout);
  const paths = new Set(pkg.files.map((f) => f.path));
  for (const path of [
    'dist/index.js',
    'dist/index.d.ts',
    'dist/cli.js',
    'README.md',
    'FEATURES.md',
    'GUIDE.md',
    'LICENSE',
    'examples/indexes.mjs',
    'examples/sales.ts',
    'examples/server.mjs',
  ])
    assert.ok(paths.has(path), 'Missing ' + path);
  assert.ok(![...paths].some((path) => /^(src|node_modules|test)\//.test(path)));
  await writeFile(join(temp, 'package.json'), JSON.stringify({ type: 'module', private: true }));
  await npm([
    'install',
    '--prefer-offline',
    '--no-audit',
    '--no-fund',
    '--ignore-scripts',
    './' + pkg.filename,
  ]);
  const root = join(temp, 'node_modules', 'firebolt-typescript');
  for (const name of ['sales.ts', 'server.mjs'])
    await copyFile(join(root, 'examples', name), join(temp, name));
  const types = join(process.cwd(), 'node_modules', '@types');
  const tsc = join(process.cwd(), 'node_modules', '.bin', 'tsc');
  await run(
    tsc,
    [
      '--strict',
      '--module',
      'nodenext',
      '--target',
      'es2023',
      '--typeRoots',
      types,
      '--types',
      'node',
      'sales.ts',
    ],
    { cwd: temp },
  );
  const sales = await check(['sales.js']);
  assert.match(sales.stdout, /Oslo.*20\.25/);
  assert.match(sales.stdout, /Kyoto.*9\.00/);
  assert.match(sales.stdout, /revenue/);
  assert.match((await check(['server.mjs'])).stdout, /tea.*42/);
  const common = await check([
    '--input-type=commonjs',
    '-e',
    `
    const {open}=require('firebolt-typescript');
    open().then(async db=>{console.log((await db.query("SELECT 42 AS answer")).rows[0].answer);await db.close()});
  `,
  ]);
  assert.equal(common.stdout.trim(), '42');
  for (const name of ['firebolt-ts', 'firebolt-typescript']) {
    const cli = join(temp, 'node_modules', '.bin', name);
    const { stdout } = await run(
      cli,
      ['--json', '-c', 'SELECT sum(i) AS total FROM generate_series(1, 10) i'],
      { cwd: temp },
    );
    assert.deepEqual(JSON.parse(stdout), [{ total: 55 }]);
  }
  console.log(
    pkg.filename,
    pkg.size,
    'bytes. Strict TypeScript, ESM, CommonJS, HTTP and both CLI names passed.',
  );
} catch (error) {
  if (error.stdout) console.error(error.stdout);
  if (error.stderr) console.error(error.stderr);
  throw error;
} finally {
  await rm(temp, { recursive: true, force: true });
}
