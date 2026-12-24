import { randomUUID } from 'node:crypto';
import { link, open, readFile, stat, unlink } from 'node:fs/promises';
import { hostname } from 'node:os';
import { performance } from 'node:perf_hooks';

export type FileLockHandle = Awaited<ReturnType<typeof open>>;
type FileLockStats = Awaited<ReturnType<FileLockHandle['stat']>>;

const LOCK_METADATA_READ_RETRIES = 5;
const LOCK_METADATA_READ_DELAY_MS = 10;
/** How often an owner touches its lock file, and the silence after which another host may take the lock over. */
const HEARTBEAT_INTERVAL_MS = 10_000;
const HEARTBEAT_TIMEOUT_MS = 60_000;
const lockIdentityByHandle = new WeakMap<FileLockHandle, { readonly lockId: string; readonly heartbeat: NodeJS.Timeout }>();

interface FileLockMetadata {
  readonly pid?: unknown;
  readonly hostname?: unknown;
  readonly createdAt?: unknown;
  readonly lockId?: unknown;
  /** When the owning process started, in clock ticks since boot. Only known on Linux. */
  readonly processStart?: unknown;
  /** Present when the owner touches the file while it runs. */
  readonly heartbeatMs?: unknown;
}

export async function acquireFileLock(path: string): Promise<FileLockHandle> {
  try {
    return await createLock(path);
  } catch (error) {
    if (!isErrno(error, 'EEXIST')) throw error;
  }

  let existing: string;
  try {
    ({ content: existing } = await readLockMetadata(path));
  } catch (error) {
    if (isErrno(error, 'ENOENT')) return createLock(path);
    throw error;
  }

  if (!await isStaleLock(path, existing)) {
    throw new Error(`File is already in use: ${path}`);
  }

  const reclaimPath = `${path}.reclaim`;
  const reclaimHandle = await acquireFileLock(reclaimPath);
  try {
    const latest = await readFile(path, 'utf8').catch((error: unknown) => {
      if (isErrno(error, 'ENOENT')) return null;
      throw error;
    });
    if (latest === null) return await createLock(path);
    if (latest !== existing || !await isStaleLock(path, latest)) throw new Error(`File is already in use: ${path}`);
    await unlink(path).catch((error: unknown) => {
      if (!isErrno(error, 'ENOENT')) throw error;
    });
    try {
      return await createLock(path);
    } catch (error) {
      if (isErrno(error, 'EEXIST')) throw new Error(`File is already in use: ${path}`, { cause: error });
      throw error;
    }
  } finally {
    await releaseFileLock(reclaimPath, reclaimHandle).catch(() => undefined);
  }
}

export async function releaseFileLock(path: string, handle: FileLockHandle): Promise<void> {
  const errors: unknown[] = [];
  const identity = lockIdentityByHandle.get(handle);
  const lockId = identity?.lockId;
  clearInterval(identity?.heartbeat);
  let openedFileStats: FileLockStats | null = null;
  let currentLockContent: string | null = null;
  if (lockId !== undefined) {
    try {
      openedFileStats = await handle.stat();
    } catch (error) {
      errors.push(error);
    }
    try {
      currentLockContent = await readFile(path, 'utf8');
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) errors.push(error);
    }
  }
  await handle.close().catch((error: unknown) => errors.push(error));
  if (lockId !== undefined && openedFileStats !== null && currentLockContent !== null &&
    lockIdFromContent(currentLockContent) === lockId) {
    await unlinkIfSameFile(path, openedFileStats).catch((error: unknown) => {
      if (!isErrno(error, 'ENOENT')) errors.push(error);
    });
  }
  if (errors.length > 0) {
    throw new AggregateError(errors, `Could not release file lock ${path}`);
  }
}

async function createLock(path: string): Promise<FileLockHandle> {
  const temporaryPath = `${path}.${process.pid}.${randomUUID()}.tmp`;
  const handle = await open(temporaryPath, 'wx', 0o600);
  const lockId = randomUUID();
  let lockPathCreated = false;
  try {
    await handle.writeFile(
      JSON.stringify({
        pid: process.pid,
        hostname: hostname(),
        createdAt: Date.now(),
        lockId,
        processStart: await processStart(process.pid),
        heartbeatMs: HEARTBEAT_INTERVAL_MS,
      }),
      'utf8',
    );
    await handle.sync();
    await link(temporaryPath, path);
    lockPathCreated = true;
    await unlink(temporaryPath);
    lockIdentityByHandle.set(handle, { lockId, heartbeat: startHeartbeat(handle) });
    return handle;
  } catch (error) {
    const openedFileStats = await handle.stat().catch(() => null);
    await handle.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    if (lockPathCreated && openedFileStats !== null) {
      await unlinkIfSameFile(path, openedFileStats).catch(() => undefined);
    }
    throw error;
  }
}

async function readLockMetadata(path: string): Promise<{
  readonly content: string;
  readonly lock: FileLockMetadata;
}> {
  let parseError: unknown;
  for (let attempt = 0; attempt < LOCK_METADATA_READ_RETRIES; attempt++) {
    const content = await readFile(path, 'utf8');
    try {
      const lock = JSON.parse(content) as FileLockMetadata;
      if (typeof lock.lockId !== 'string' || typeof lock.hostname !== 'string' ||
        typeof lock.createdAt !== 'number') {
        throw new Error('File lock metadata is incomplete');
      }
      return { content, lock };
    } catch (error) {
      parseError = error;
      if (attempt + 1 < LOCK_METADATA_READ_RETRIES) await delay(LOCK_METADATA_READ_DELAY_MS);
    }
  }
  throw new Error(`File lock ${path} contains invalid data`, { cause: parseError });
}

function lockIdFromContent(content: string): unknown {
  try {
    return (JSON.parse(content) as { lockId?: unknown }).lockId;
  } catch {
    return undefined;
  }
}

async function unlinkIfSameFile(path: string, openedFileStats: FileLockStats): Promise<void> {
  const currentStats = await stat(path).catch((error: unknown) => {
    if (isErrno(error, 'ENOENT')) return null;
    throw error;
  });
  if (currentStats === null) return;
  if (currentStats.dev !== openedFileStats.dev || currentStats.ino !== openedFileStats.ino) return;
  await unlink(path).catch((error: unknown) => {
    if (!isErrno(error, 'ENOENT')) throw error;
  });
}

async function delay(milliseconds: number): Promise<void> {
  await new Promise<void>((resolve) => setTimeout(resolve, milliseconds));
}

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    // Only ESRCH proves the process is gone. Treat other errors as alive so an
    // unfamiliar platform error cannot cause another process's lock to be reclaimed.
    return !isErrno(error, 'ESRCH');
  }
}

async function isStaleLock(path: string, content: string): Promise<boolean> {
  let lock: FileLockMetadata;
  try {
    lock = JSON.parse(content) as FileLockMetadata;
  } catch {
    return false;
  }
  if (typeof lock.pid !== 'number' || !Number.isInteger(lock.pid) || lock.pid < 1) return false;
  if (lock.hostname !== hostname()) {
    // The process cannot be looked up from here. A container that was replaced leaves such a lock behind.
    return typeof lock.heartbeatMs === 'number' && await silenceMs(path) > HEARTBEAT_TIMEOUT_MS;
  }
  // A restarted process can receive the same PID as the process that wrote the lock.
  if (lock.pid === process.pid && typeof lock.createdAt === 'number' && lock.createdAt < Math.floor(performance.timeOrigin)) return true;
  if (!isProcessAlive(lock.pid)) return true;
  if (typeof lock.processStart !== 'string') return false;
  const start = await processStart(lock.pid);
  return start !== null && start !== lock.processStart;
}

/** Rewriting the first byte with itself updates the modification time by the clock of the file system. */
function startHeartbeat(handle: FileLockHandle): NodeJS.Timeout {
  return setInterval(() => {
    void handle.write('{', 0).catch(() => undefined);
  }, HEARTBEAT_INTERVAL_MS).unref();
}

/** Compares two files of the same file system, because the clocks of two hosts can differ. */
async function silenceMs(path: string): Promise<number> {
  const probePath = `${path}.${process.pid}.${randomUUID()}.tmp`;
  const probe = await open(probePath, 'wx', 0o600);
  try {
    const [now, lock] = await Promise.all([probe.stat(), stat(path)]);
    return now.mtimeMs - lock.mtimeMs;
  } catch (error) {
    if (isErrno(error, 'ENOENT')) return 0;
    throw error;
  } finally {
    await probe.close();
    await unlink(probePath).catch(() => undefined);
  }
}

async function processStart(pid: number): Promise<string | null> {
  const status = await readFile(`/proc/${pid}/stat`, 'utf8').catch(() => null);
  // The command name is in parentheses and may contain spaces. The start time is field 22.
  return status?.slice(status.lastIndexOf(')') + 2).split(' ')[19] ?? null;
}

function isErrno(error: unknown, code: string): error is NodeJS.ErrnoException {
  return error instanceof Error && 'code' in error && error.code === code;
}
