import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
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
  try {
    const first = await capture(directory, example, 'app.orders tombstone', () => {
      change(directory, 'INSERT INTO orders VALUES (2, 20); UPDATE orders SET amount = 25 WHERE id = 2; DELETE FROM orders WHERE id = 2;');
    });
    assert.match(first, /app schema/);
    assert.deepEqual(rows(first), ['r', 'c', 'u', 'd', 'tombstone']);
    change(directory, 'UPDATE orders SET amount = amount + 1 WHERE id = 1');
    const resumed = await capture(directory, example, 'app.orders u');
    assert.deepEqual(rows(resumed), ['u']);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

function rows(output) {
  return output.split('\n').filter(line => line.startsWith('app.orders ')).map(line => line.split(' ')[1]);
}

function change(directory, sql) {
  const db = new DatabaseSync(join(directory, 'app.db'));
  try {
    db.exec(sql);
  } finally {
    db.close();
  }
}

async function capture(directory, example, lastEvent, onSnapshot) {
  const child = spawn(process.execPath, ['--input-type=module', '--eval',
    `process.chdir(${JSON.stringify(directory)});\n${example}`], {
    cwd: fileURLToPath(new URL('..', import.meta.url)),
  });
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', (chunk) => {
    stdout += chunk;
    if (onSnapshot && stdout.includes('app.orders r\n')) {
      onSnapshot();
      onSnapshot = undefined;
    }
    if (stdout.includes(lastEvent + '\n')) child.kill('SIGINT');
  });
  child.stderr.on('data', (chunk) => { stderr += chunk; });
  const timeout = setTimeout(() => child.kill('SIGKILL'), 30000);
  try {
    const code = await new Promise((resolve, reject) => {
      child.once('error', reject);
      child.once('close', resolve);
    });
    assert.equal(code, 0, `stdout: ${stdout}\nstderr: ${stderr}`);
    return stdout;
  } finally {
    clearTimeout(timeout);
  }
}
