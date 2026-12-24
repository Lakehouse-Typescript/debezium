import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, utimes, writeFile } from 'node:fs/promises';
import { hostname, tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { acquireFileLock, releaseFileLock } from '../dist/core/file-lock.js';

async function withLock(content, ageMs, body) {
  const directory = await mkdtemp(join(tmpdir(), 'lock-hosts-'));
  const path = join(directory, 'state.lock');
  try {
    await writeFile(path, JSON.stringify({ pid: process.pid, hostname: hostname(), createdAt: Date.now(), lockId: 'other', ...content }));
    const time = new Date(Date.now() - ageMs);
    await utimes(path, time, time);
    await body(path);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

test('a lock left by a replaced container is taken over once its owner is silent', async () => {
  await withLock({ hostname: 'replaced-container', heartbeatMs: 10_000 }, 90_000, async (path) => {
    const handle = await acquireFileLock(path);
    assert.equal(JSON.parse(await readFile(path, 'utf8')).hostname, hostname());
    await releaseFileLock(path, handle);
  });
});

test('a lock of another host stays with an owner that is active or cannot show that it is', async () => {
  await withLock({ hostname: 'other-host', heartbeatMs: 10_000 }, 20_000, async (path) => {
    await assert.rejects(acquireFileLock(path), /already in use/);
  });
  // Locks written by earlier versions have no heartbeat.
  await withLock({ hostname: 'other-host' }, 3_600_000, async (path) => {
    await assert.rejects(acquireFileLock(path), /already in use/);
  });
});

test('a lock is taken over when its process id now belongs to another process', { skip: process.platform !== 'linux' }, async () => {
  await withLock({ pid: process.ppid, processStart: '1' }, 0, async (path) => {
    await releaseFileLock(path, await acquireFileLock(path));
  });
  const stat = await readFile(`/proc/${process.ppid}/stat`, 'utf8');
  const processStart = stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19];
  await withLock({ pid: process.ppid, processStart }, 0, async (path) => {
    await assert.rejects(acquireFileLock(path), /already in use/);
  });
});

test('an owner keeps its lock file fresh', async (t) => {
  t.mock.timers.enable({ apis: ['setInterval'] });
  const directory = await mkdtemp(join(tmpdir(), 'lock-heartbeat-'));
  const path = join(directory, 'state.lock');
  try {
    const handle = await acquireFileLock(path);
    const before = await readFile(path, 'utf8');
    const old = new Date(Date.now() - 3_600_000);
    await utimes(path, old, old);
    t.mock.timers.tick(10_000);
    const deadline = Date.now() + 2_000;
    while ((await handle.stat()).mtimeMs < Date.now() - 60_000 && Date.now() < deadline) await new Promise((resolve) => setImmediate(resolve));
    assert.ok((await handle.stat()).mtimeMs > Date.now() - 60_000);
    assert.equal(await readFile(path, 'utf8'), before);
    await releaseFileLock(path, handle);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
