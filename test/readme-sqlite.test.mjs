import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

test('SQLite quick start reads schema and row events and stops cleanly', async () => {
  const readme = await readFile(new URL('../README.md', import.meta.url), 'utf8');
  const example = /### SQLite[\s\S]*?```js\n([\s\S]*?)\n```/.exec(readme)?.[1];
  assert.ok(example, 'SQLite example is present');
  const directory = await mkdtemp(join(tmpdir(), 'debezium-readme-'));
  const child = spawn(process.execPath, ['--input-type=module', '--eval',
    `process.chdir(${JSON.stringify(directory)});\n${example}`], {
    cwd: fileURLToPath(new URL('..', import.meta.url)),
  });
  let stdout = '';
  let stderr = '';
  let stopped = false;
  child.stdout.on('data', (chunk) => {
    stdout += chunk;
    if (!stopped && stdout.includes('app.orders r')) {
      stopped = true;
      child.kill('SIGINT');
    }
  });
  child.stderr.on('data', (chunk) => { stderr += chunk; });
  const timeout = setTimeout(() => child.kill('SIGKILL'), 30000);
  try {
    const code = await new Promise((resolve, reject) => {
      child.once('error', reject);
      child.once('close', resolve);
    });
    assert.equal(code, 0, `stdout: ${stdout}\nstderr: ${stderr}`);
    assert.match(stdout, /app schema/);
    assert.match(stdout, /app\.orders r/);
  } finally {
    clearTimeout(timeout);
    await rm(directory, { recursive: true, force: true });
  }
});
