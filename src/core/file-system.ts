import { constants } from 'node:fs';
import { lstat, open, readlink, realpath } from 'node:fs/promises';
import { basename, dirname, resolve } from 'node:path';

export async function canonicalizeStoragePath(path: string): Promise<string> {
  return canonicalizePath(resolve(path), new Set());
}

export async function assertStoragePathsDoNotOverlap(
  checkpointPath: string,
  outputPath: string,
): Promise<void> {
  const [resolvedCheckpointPath, resolvedOutputPath] = await Promise.all([
    canonicalizeStoragePath(checkpointPath),
    canonicalizeStoragePath(outputPath),
  ]);
  assertResolvedStoragePathsDoNotOverlap(resolvedCheckpointPath, resolvedOutputPath);
}

export function assertResolvedStoragePathsDoNotOverlap(
  checkpointPath: string,
  outputPath: string,
): void {
  const checkpointBase = storagePathKey(checkpointPath);
  const outputBase = storagePathKey(outputPath);
  const checkpointArtifacts = new Set([
    checkpointBase,
    `${checkpointBase}.lock`,
    `${checkpointBase}.lock.reclaim`,
  ]);
  const outputArtifacts = [
    outputBase,
    `${outputBase}.lock`,
    `${outputBase}.lock.reclaim`,
  ];
  if (outputArtifacts.some((path) => checkpointArtifacts.has(path))) {
    throw new Error('checkpointPath and outputPath must not overlap with each other or their lock files');
  }
}

export async function syncDirectory(path: string): Promise<void> {
  if (process.platform === 'win32') return;

  const directory = await open(path, constants.O_RDONLY);
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

async function canonicalizePath(path: string, visiting: Set<string>): Promise<string> {
  const normalizedPath = resolve(path);
  if (visiting.has(normalizedPath)) throw new Error(`Storage path contains a symbolic link cycle: ${path}`);
  visiting.add(normalizedPath);
  try {
    try {
      return await realpath(normalizedPath);
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) throw error;
    }

    const entry = await lstat(normalizedPath).catch((error: unknown) => {
      if (isErrno(error, 'ENOENT')) return null;
      throw error;
    });
    if (entry?.isSymbolicLink() === true) {
      const target = await readlink(normalizedPath);
      return canonicalizePath(resolve(dirname(normalizedPath), target), visiting);
    }

    const parent = dirname(normalizedPath);
    if (parent === normalizedPath) return normalizedPath;
    return resolve(await canonicalizePath(parent, visiting), basename(normalizedPath));
  } finally {
    visiting.delete(normalizedPath);
  }
}

function isErrno(error: unknown, code: string): error is NodeJS.ErrnoException {
  return error instanceof Error && 'code' in error && error.code === code;
}

function storagePathKey(path: string): string {
  const resolvedPath = resolve(path);
  return process.platform === 'win32' ? resolvedPath.toLowerCase() : resolvedPath;
}
