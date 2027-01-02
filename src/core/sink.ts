/// <reference lib="esnext.disposable" preserve="true" />
import { randomUUID } from 'node:crypto';
import { mkdir, open } from 'node:fs/promises';
import { dirname } from 'node:path';
import { Struct } from '../connect/data.js';
import { SinkError } from './errors.js';
import { acquireFileLock, releaseFileLock, type FileLockHandle } from './file-lock.js';
import { canonicalizeStoragePath, syncDirectory } from './file-system.js';
import type { ChangeRecord, JsonObject } from './types.js';

export interface ChangeEventSink<Row extends JsonObject = JsonObject> {
  readonly checkpointIdentity?: string;
  writeBatch(
    records: readonly ChangeRecord<Row>[],
    metadata?: ChangeEventBatchMetadata,
  ): Promise<void>;
  close(): Promise<void>;
}

export interface ChangeEventBatchMetadata {
  /** The final offset represented by this batch. */
  readonly sourceOffset?: Readonly<Record<string, unknown>>;
  /** Individual record offsets when a batch spans transactions. */
  readonly sourceOffsets?: readonly Readonly<Record<string, unknown>>[];
}

export class JsonLinesFileSink implements ChangeEventSink {
  private readonly path: string;
  private readonly lockPath: string;
  readonly checkpointIdentity: string;
  private readonly handle: Awaited<ReturnType<typeof open>>;
  private readonly lockHandle: FileLockHandle;
  private closed = false;

  private constructor(
    path: string,
    lockPath: string,
    handle: Awaited<ReturnType<typeof open>>,
    lockHandle: FileLockHandle,
  ) {
    this.path = path;
    this.lockPath = lockPath;
    this.checkpointIdentity = `file:${path}`;
    this.handle = handle;
    this.lockHandle = lockHandle;
  }

  get storagePath(): string {
    return this.path;
  }

  static async open(path: string): Promise<JsonLinesFileSink> {
    const resolvedPath = await canonicalizeStoragePath(path);
    await mkdir(dirname(resolvedPath), { recursive: true });
    const lockPath = `${resolvedPath}.lock`;
    let lockHandle: FileLockHandle;
    try {
      lockHandle = await acquireFileLock(lockPath);
    } catch (error) {
      throw new SinkError(`Could not reserve change record file ${resolvedPath}`, { cause: error });
    }

    let handle: Awaited<ReturnType<typeof open>> | null = null;
    try {
      handle = await open(resolvedPath, 'a+', 0o600);
      await syncDirectory(dirname(resolvedPath));
      await repairTrailingPartialLine(handle);
      return new JsonLinesFileSink(resolvedPath, lockPath, handle, lockHandle);
    } catch (error) {
      const cleanupErrors: unknown[] = [];
      await handle?.close().catch((cleanupError: unknown) => cleanupErrors.push(cleanupError));
      await releaseFileLock(lockPath, lockHandle).catch((cleanupError: unknown) => cleanupErrors.push(cleanupError));
      const cause = cleanupErrors.length === 0 ? error : new AggregateError([error, ...cleanupErrors]);
      throw new SinkError(`Could not prepare change record file ${resolvedPath}`, { cause });
    }
  }

  async writeBatch(records: readonly ChangeRecord[]): Promise<void> {
    this.assertOpen();
    if (records.length === 0) return;
    const contents = `${records.map(stringifyJson).join('\n')}\n`;
    try {
      await this.handle.writeFile(contents, 'utf8');
      await this.handle.sync();
    } catch (error) {
      throw new SinkError(`Could not write change records to ${this.path}`, { cause: error });
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const errors: unknown[] = [];
    await this.handle.sync().catch((error: unknown) => errors.push(error));
    await this.handle.close().catch((error: unknown) => errors.push(error));
    await releaseFileLock(this.lockPath, this.lockHandle).catch((error: unknown) => errors.push(error));
    if (errors.length > 0) {
      throw new SinkError(`Could not close change record file ${this.path}`, {
        cause: new AggregateError(errors),
      });
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private assertOpen(): void {
    if (this.closed) throw new SinkError('Change event sink is closed');
  }
}

export function stringifyJson(value: unknown): string {
  try {
    const rawJson = (JSON as unknown as { rawJSON?: (source: string) => unknown }).rawJSON;
    const bigIntMarkers = new Map<string, string>();
    let markerIndex = 0;
    let markerSuffix: string | null = null;
    const normalized = normalizeValue(value, (bigint) => {
      if (rawJson !== undefined) return rawJson(bigint.toString());
      markerSuffix ??= randomUUID().replaceAll('-', '');
      const marker = `__debezium_typescript_bigint_${markerSuffix}_${markerIndex++}__`;
      bigIntMarkers.set(marker, bigint.toString());
      return marker;
    });
    const serialized = JSON.stringify(normalized) ?? 'null';
    if (bigIntMarkers.size === 0) return serialized;
    return serialized.replace(
      /"(__debezium_typescript_bigint_[0-9a-f]{32}_\d+__)"/g,
      (encoded, marker: string) => bigIntMarkers.get(marker) ?? encoded,
    );
  } catch (error) {
    throw new SinkError('Change record cannot be serialized as JSON', { cause: error });
  }
}

function normalizeValue(value: unknown, encodeBigInt: (value: bigint) => unknown): unknown {
  if (typeof value === 'bigint') {
    return encodeBigInt(value);
  }
  if (typeof value === 'number' && !Number.isFinite(value)) return String(value);
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (Array.isArray(value)) return value.map((member) => normalizeValue(member, encodeBigInt));
  if (value instanceof Map) {
    const entries = [...value.entries()];
    if (entries.some(([key]) => typeof key !== 'string')) {
      return entries.map(([key, member]) => [normalizeValue(key, encodeBigInt), normalizeValue(member, encodeBigInt)]);
    }
    return normalizeValue(Object.fromEntries(entries), encodeBigInt);
  }
  if (typeof value !== 'object' || value === null) return value;

  const normalized = Object.create(null) as Record<string, unknown>;
  const entries = value instanceof Struct ? value.entries() : Object.entries(value);
  for (const [key, member] of entries) {
    if (member !== undefined) normalized[key] = normalizeValue(member, encodeBigInt);
  }
  return normalized;
}

async function repairTrailingPartialLine(handle: Awaited<ReturnType<typeof open>>): Promise<void> {
  const { size } = await handle.stat();
  if (size === 0) return;

  const lastByte = Buffer.allocUnsafe(1);
  await handle.read(lastByte, 0, 1, size - 1);
  if (lastByte[0] === 0x0a) return;

  const chunkSize = 64 * 1024;
  let position = size;
  while (position > 0) {
    const start = Math.max(0, position - chunkSize);
    const chunk = Buffer.allocUnsafe(position - start);
    const { bytesRead } = await handle.read(chunk, 0, chunk.length, start);
    const newline = chunk.lastIndexOf(0x0a, bytesRead - 1);
    if (newline >= 0) {
      await handle.truncate(start + newline + 1);
      await handle.sync();
      return;
    }
    position = start;
  }
  await handle.truncate(0);
  await handle.sync();
}
