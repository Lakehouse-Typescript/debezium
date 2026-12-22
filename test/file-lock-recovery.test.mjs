import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { hostname, tmpdir } from 'node:os';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import test from 'node:test';
import { acquireFileLock, releaseFileLock } from '../dist/core/file-lock.js';

test('file locks recover after a killed process and preserve active locks', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'lock-recovery-'));
  const path = join(directory, 'state.lock');
  const moduleUrl = new URL('../dist/core/file-lock.js', import.meta.url).href;
  const child = spawn(process.execPath, ['--input-type=module', '-e',
    `import { acquireFileLock } from ${JSON.stringify(moduleUrl)}; await acquireFileLock(process.argv[1]); process.stdout.write('ready'); setInterval(() => {}, 1000);`, path],
  { stdio: ['ignore', 'pipe', 'pipe'] });
  t.after(async () => { child.kill('SIGKILL'); await rm(directory, { recursive: true, force: true }); });
  await once(child.stdout, 'data');
  await assert.rejects(acquireFileLock(path), /already in use/);
  const exited = once(child, 'exit');
  child.kill('SIGKILL');
  await exited;
  const handle = await acquireFileLock(path);
  await assert.rejects(acquireFileLock(path), /already in use/);
  await releaseFileLock(path, handle);
});

test('file locks recover when a previous process used the current PID', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'lock-reuse-'));
  const path = join(directory, 'state.lock');
  t.after(() => rm(directory, { recursive: true, force: true }));
  await writeFile(path, JSON.stringify({
    pid: process.pid, hostname: hostname(), createdAt: Math.floor(performance.timeOrigin) - 1000, lockId: 'previous',
  }));
  const handle = await acquireFileLock(path);
  await releaseFileLock(path, handle);
});
