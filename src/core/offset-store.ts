/// <reference lib="esnext.disposable" preserve="true" />
import { randomUUID } from 'node:crypto';
import { constants } from 'node:fs';
import { mkdir, open, readFile, rename, unlink } from 'node:fs/promises';
import { dirname } from 'node:path';
import { CheckpointError } from './errors.js';
import { acquireFileLock, releaseFileLock, type FileLockHandle } from './file-lock.js';
import { canonicalizeStoragePath, syncDirectory } from './file-system.js';

export interface SourceIdentity {
  readonly host: string;
  readonly port: number;
  readonly systemIdentifier?: string;
  readonly database: string;
  readonly slotName: string;
  readonly publicationName: string;
  readonly pluginName?: 'pgoutput' | 'decoderbufs';
  readonly publicationAutoCreateMode?: 'disabled' | 'all-tables' | 'filtered' | 'no-tables';
  readonly publishViaPartitionRoot?: boolean;
  readonly topicPrefix: string;
  readonly snapshotMode: 'initial' | 'initial-only' | 'always' | 'no-data' | 'when-needed' | 'configuration_based' | 'custom';
  readonly snapshotIsolationMode?: 'serializable' | 'repeatable-read' | 'read-committed' | 'read-uncommitted';
  readonly tombstonesOnDelete: boolean;
  readonly provideTransactionMetadata: boolean;
  readonly hstoreHandlingMode?: 'json' | 'map' | 'raw';
  readonly binaryHandlingMode?: 'bytes' | 'base64' | 'base64-url-safe' | 'hex';
  readonly pgoutputDataFormat?: 'text' | 'binary';
  readonly pgoutputOrigin?: 'any' | 'none';
  readonly intervalHandlingMode?: 'numeric' | 'string';
  readonly decimalHandlingMode?: 'precise' | 'string' | 'double';
  readonly moneyFractionDigits?: number;
  readonly schemaIncludeList?: readonly string[];
  readonly schemaExcludeList?: readonly string[];
  readonly messageKeyColumns?: string;
  readonly skippedOperations?: readonly string[];
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
  readonly snapshotIncludeCollectionList?: readonly string[];
  readonly columnIncludeList?: readonly string[];
  readonly columnExcludeList?: readonly string[];
  readonly skipMessagesWithoutChange?: boolean;
  readonly messagePrefixIncludeList?: readonly string[];
  readonly messagePrefixExcludeList?: readonly string[];
  readonly signalDataCollectionList?: readonly string[];
  readonly readOnly?: boolean;
  readonly incrementalSnapshotChunkSize?: number;
  readonly incrementalSnapshotWatermarkingStrategy?: 'insert_insert' | 'insert_delete';
  readonly heartbeatTopicPrefix?: string;
  readonly sinkIdentity?: string | null;
  readonly unavailableValuePlaceholder?: string;
}

export interface Checkpoint {
  readonly version: 1;
  readonly identity: SourceIdentity;
  readonly lsn: string;
  readonly snapshotCompleted: boolean;
}

export interface OffsetStore {
  load(): Promise<Checkpoint | null>;
  save(checkpoint: Checkpoint): Promise<void>;
  close(): Promise<void>;
}

export class MemoryOffsetStore implements OffsetStore {
  private checkpoint: Checkpoint | null = null;

  async load(): Promise<Checkpoint | null> {
    return this.checkpoint === null ? null : structuredClone(this.checkpoint);
  }

  async save(checkpoint: Checkpoint): Promise<void> {
    validateCheckpoint(checkpoint);
    this.checkpoint = structuredClone(checkpoint);
  }

  async close(): Promise<void> {}

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }
}

export class FileOffsetStore implements OffsetStore {
  private readonly path: string;
  private readonly lockPath: string;
  private readonly lockHandle: FileLockHandle;
  private closed = false;

  private constructor(
    path: string,
    lockPath: string,
    lockHandle: FileLockHandle,
  ) {
    this.path = path;
    this.lockPath = lockPath;
    this.lockHandle = lockHandle;
  }

  get storagePath(): string {
    return this.path;
  }

  static async open(path: string): Promise<FileOffsetStore> {
    const resolvedPath = await canonicalizeStoragePath(path);
    await mkdir(dirname(resolvedPath), { recursive: true });
    const lockPath = `${resolvedPath}.lock`;
    let lockHandle: FileLockHandle;
    try {
      lockHandle = await acquireFileLock(lockPath);
    } catch (error) {
      throw new CheckpointError(`Could not acquire checkpoint lock ${lockPath}`, { cause: error });
    }
    return new FileOffsetStore(resolvedPath, lockPath, lockHandle);
  }

  async load(): Promise<Checkpoint | null> {
    this.assertOpen();
    let content: string;
    try {
      content = await readFile(this.path, 'utf8');
    } catch (error) {
      if (isErrno(error, 'ENOENT')) return null;
      throw new CheckpointError(`Could not read checkpoint file ${this.path}`, { cause: error });
    }

    let checkpoint: unknown;
    try {
      checkpoint = JSON.parse(content) as unknown;
    } catch (error) {
      throw new CheckpointError(`Checkpoint file ${this.path} contains invalid JSON`, { cause: error });
    }
    validateCheckpoint(checkpoint);
    return checkpoint;
  }

  async save(checkpoint: Checkpoint): Promise<void> {
    this.assertOpen();
    validateCheckpoint(checkpoint);
    const temporaryPath = `${this.path}.${process.pid}.${randomUUID()}.tmp`;
    let handle: Awaited<ReturnType<typeof open>> | null = null;
    try {
      handle = await open(temporaryPath, constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY, 0o600);
      await handle.writeFile(`${JSON.stringify(checkpoint)}\n`, 'utf8');
      await handle.sync();
      await handle.close();
      handle = null;

      await rename(temporaryPath, this.path);
      await syncDirectory(dirname(this.path));
    } catch (error) {
      await handle?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new CheckpointError(`Could not save checkpoint file ${this.path}`, { cause: error });
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      await releaseFileLock(this.lockPath, this.lockHandle);
    } catch (error) {
      throw new CheckpointError(`Could not release checkpoint lock ${this.lockPath}`, { cause: error });
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private assertOpen(): void {
    if (this.closed) throw new CheckpointError('Checkpoint store is closed');
  }
}

function validateCheckpoint(value: unknown): asserts value is Checkpoint {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new CheckpointError('Checkpoint must be a JSON object');
  }
  const checkpoint = value as Partial<Checkpoint>;
  if (checkpoint.version !== 1) {
    throw new CheckpointError(`Unsupported checkpoint version ${String(checkpoint.version)}`);
  }
  if (typeof checkpoint.lsn !== 'string' || !/^[0-9a-f]{1,8}\/[0-9a-f]{1,8}$/i.test(checkpoint.lsn)) {
    throw new CheckpointError('Checkpoint LSN must use PostgreSQL hexadecimal notation');
  }
  if (typeof checkpoint.snapshotCompleted !== 'boolean') {
    throw new CheckpointError('Checkpoint snapshotCompleted must be a boolean');
  }
  const identity = checkpoint.identity;
  if (typeof identity !== 'object' || identity === null) {
    throw new CheckpointError('Checkpoint source identity is missing');
  }
  for (const key of ['host', 'database', 'slotName', 'publicationName', 'topicPrefix'] as const) {
    if (typeof identity[key] !== 'string' || identity[key].length === 0) {
      throw new CheckpointError(`Checkpoint source identity ${key} must be a non-empty string`);
    }
  }
  if (identity.snapshotMode !== 'initial' && identity.snapshotMode !== 'initial-only' &&
    identity.snapshotMode !== 'always' &&
    identity.snapshotMode !== 'no-data' && identity.snapshotMode !== 'when-needed' &&
    identity.snapshotMode !== 'configuration_based' && identity.snapshotMode !== 'custom') {
    throw new CheckpointError('Checkpoint source identity snapshotMode is invalid');
  }
  if (identity.snapshotIsolationMode !== undefined && identity.snapshotIsolationMode !== 'serializable' &&
    identity.snapshotIsolationMode !== 'repeatable-read' && identity.snapshotIsolationMode !== 'read-committed' &&
    identity.snapshotIsolationMode !== 'read-uncommitted') {
    throw new CheckpointError('Checkpoint source identity snapshotIsolationMode is invalid');
  }
  if (identity.pluginName !== undefined && identity.pluginName !== 'pgoutput' && identity.pluginName !== 'decoderbufs') {
    throw new CheckpointError('Checkpoint source identity pluginName is invalid');
  }
  if (typeof identity.tombstonesOnDelete !== 'boolean' || typeof identity.provideTransactionMetadata !== 'boolean') {
    throw new CheckpointError('Checkpoint source identity output settings are invalid');
  }
  if (identity.readOnly !== undefined && typeof identity.readOnly !== 'boolean') {
    throw new CheckpointError('Checkpoint readOnly must be a boolean');
  }
  if (identity.skipMessagesWithoutChange !== undefined && typeof identity.skipMessagesWithoutChange !== 'boolean') {
    throw new CheckpointError('Checkpoint skipMessagesWithoutChange must be a boolean');
  }
  if (identity.hstoreHandlingMode !== undefined && identity.hstoreHandlingMode !== 'json' &&
    identity.hstoreHandlingMode !== 'map' && identity.hstoreHandlingMode !== 'raw') {
    throw new CheckpointError('Checkpoint hstore handling mode is invalid');
  }
  if (identity.binaryHandlingMode !== undefined && identity.binaryHandlingMode !== 'bytes' &&
    identity.binaryHandlingMode !== 'base64' && identity.binaryHandlingMode !== 'base64-url-safe' &&
    identity.binaryHandlingMode !== 'hex') {
    throw new CheckpointError('Checkpoint binary handling mode is invalid');
  }
  if (identity.pgoutputDataFormat !== undefined &&
    identity.pgoutputDataFormat !== 'text' && identity.pgoutputDataFormat !== 'binary') {
    throw new CheckpointError('Checkpoint pgoutput data format is invalid');
  }
  if (identity.pgoutputOrigin !== undefined &&
    identity.pgoutputOrigin !== 'any' && identity.pgoutputOrigin !== 'none') {
    throw new CheckpointError('Checkpoint pgoutput origin is invalid');
  }
  if (identity.intervalHandlingMode !== undefined && identity.intervalHandlingMode !== 'numeric' &&
    identity.intervalHandlingMode !== 'string') {
    throw new CheckpointError('Checkpoint interval handling mode is invalid');
  }
  if (identity.decimalHandlingMode !== undefined && identity.decimalHandlingMode !== 'precise' &&
    identity.decimalHandlingMode !== 'string' && identity.decimalHandlingMode !== 'double') {
    throw new CheckpointError('Checkpoint decimal handling mode is invalid');
  }
  if (identity.moneyFractionDigits !== undefined &&
    (!Number.isInteger(identity.moneyFractionDigits) || identity.moneyFractionDigits < 0 ||
      identity.moneyFractionDigits > 10)) {
    throw new CheckpointError('Checkpoint money fraction digits must be an integer between 0 and 10');
  }
  if (identity.heartbeatTopicPrefix !== undefined &&
    (typeof identity.heartbeatTopicPrefix !== 'string' || identity.heartbeatTopicPrefix.length === 0)) {
    throw new CheckpointError('Checkpoint heartbeat topic prefix must be a non-empty string');
  }
  if (identity.publicationAutoCreateMode !== undefined &&
    identity.publicationAutoCreateMode !== 'disabled' && identity.publicationAutoCreateMode !== 'all-tables' &&
    identity.publicationAutoCreateMode !== 'filtered' && identity.publicationAutoCreateMode !== 'no-tables') {
    throw new CheckpointError('Checkpoint publication auto-create mode is invalid');
  }
  if (identity.publishViaPartitionRoot !== undefined && typeof identity.publishViaPartitionRoot !== 'boolean') {
    throw new CheckpointError('Checkpoint partition-root publication setting is invalid');
  }
  if (identity.messageKeyColumns !== undefined && typeof identity.messageKeyColumns !== 'string') {
    throw new CheckpointError('Checkpoint messageKeyColumns must be a string');
  }
  for (const key of [
    'schemaIncludeList',
    'schemaExcludeList',
    'skippedOperations',
    'tableIncludeList',
    'tableExcludeList',
    'snapshotIncludeCollectionList',
    'columnIncludeList',
    'columnExcludeList',
    'messagePrefixIncludeList',
    'messagePrefixExcludeList',
  ] as const) {
    const patterns = identity[key];
    if (patterns !== undefined &&
      (!Array.isArray(patterns) || patterns.some((pattern) => typeof pattern !== 'string' || pattern.length === 0))) {
      throw new CheckpointError(`Checkpoint ${key} must contain non-empty regular expressions`);
    }
  }
  if (identity.sinkIdentity !== undefined && identity.sinkIdentity !== null &&
    (typeof identity.sinkIdentity !== 'string' || identity.sinkIdentity.length === 0)) {
    throw new CheckpointError('Checkpoint sink identity must be a non-empty string or null');
  }
  if (identity.unavailableValuePlaceholder !== undefined &&
    (typeof identity.unavailableValuePlaceholder !== 'string' || identity.unavailableValuePlaceholder.length === 0)) {
    throw new CheckpointError('Checkpoint unavailable value placeholder must be a non-empty string');
  }
  if (typeof identity.port !== 'number' || !Number.isInteger(identity.port)) {
    throw new CheckpointError('Checkpoint source identity port must be an integer');
  }
  if (identity.systemIdentifier !== undefined &&
    (typeof identity.systemIdentifier !== 'string' || !/^\d+$/.test(identity.systemIdentifier))) {
    throw new CheckpointError('Checkpoint source system identifier must contain decimal digits');
  }
}

function isErrno(error: unknown, code: string): error is NodeJS.ErrnoException {
  return error instanceof Error && 'code' in error && error.code === code;
}
