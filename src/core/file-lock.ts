import { randomUUID } from 'node:crypto';
import { link, open, readFile, stat, unlink } from 'node:fs/promises';
import { hostname } from 'node:os';
import { performance } from 'node:perf_hooks';

export type FileLockHandle = Awaited<ReturnType<typeof open>>;
type FileLockStats = Awaited<ReturnType<FileLockHandle['stat']>>;

const LOCK_METADATA_READ_RETRIES = 5;
const LOCK_METADATA_READ_DELAY_MS = 10;
const lockIdentityByHandle = new WeakMap<FileLockHandle, string>();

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

  if (!isStaleLock(existing)) {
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
    if (latest !== existing || !isStaleLock(latest)) throw new Error(`File is already in use: ${path}`);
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
  const lockId = lockIdentityByHandle.get(handle);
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
      }),
      'utf8',
    );
    await handle.sync();
    await link(temporaryPath, path);
    lockPathCreated = true;
    await unlink(temporaryPath);
    lockIdentityByHandle.set(handle, lockId);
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
  readonly lock: { pid?: unknown; hostname?: unknown };
}> {
  let parseError: unknown;
  for (let attempt = 0; attempt < LOCK_METADATA_READ_RETRIES; attempt++) {
    const content = await readFile(path, 'utf8');
    try {
      const lock = JSON.parse(content) as {
        pid?: unknown;
        hostname?: unknown;
        createdAt?: unknown;
        lockId?: unknown;
      };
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

function isStaleLock(content: string): boolean {
  try {
    const lock = JSON.parse(content) as { pid?: unknown; hostname?: unknown; createdAt?: unknown };
    if (typeof lock.pid !== 'number' || !Number.isInteger(lock.pid) || lock.pid < 1 ||
      lock.hostname !== hostname()) return false;
    // A restarted process can receive the same PID as the process that wrote the lock.
    if (lock.pid === process.pid && typeof lock.createdAt === 'number' && lock.createdAt < Math.floor(performance.timeOrigin)) return true;
    return !isProcessAlive(lock.pid);
  } catch {
    return false;
  }
}

function isErrno(error: unknown, code: string): error is NodeJS.ErrnoException {
  return error instanceof Error && 'code' in error && error.code === code;
}
