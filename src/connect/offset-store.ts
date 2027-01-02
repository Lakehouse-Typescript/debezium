/// <reference lib="esnext.disposable" preserve="true" />
import { randomUUID } from 'node:crypto';
import { constants } from 'node:fs';
import { mkdir, open, readFile, rename, unlink } from 'node:fs/promises';
import { dirname } from 'node:path';
import { acquireFileLock, releaseFileLock, type FileLockHandle } from '../core/file-lock.js';
import { canonicalizeStoragePath, syncDirectory } from '../core/file-system.js';
import type { OffsetReader, SourceOffset, SourcePartition } from './connector.js';
import { JsonConverter } from './converter.js';
import { ConnectDataError } from './data.js';
import { decodeJavaSerializedByteMap, encodeJavaSerializedByteMap } from './java-offset-file.js';

export interface SourceOffsetStore extends OffsetReader {
  commit(partition: SourcePartition, offset: SourceOffset): Promise<void>;
  commitBatch(entries: readonly { readonly partition: SourcePartition; readonly offset: SourceOffset }[]): Promise<void>;
  commitIfDue?(): Promise<void>;
  /** Persists pending offsets before an upstream source acknowledges its position. */
  flush?(): Promise<void>;
  getOffsets(): Promise<readonly SourceOffsetEntry[]>;
  replaceOffsets(entries: readonly SourceOffsetEntry[]): Promise<void>;
  close(): Promise<void>;
}

export interface SourceOffsetEntry {
  readonly partition: SourcePartition;
  readonly offset: SourceOffset;
}

export type SourceOffsetStoreMutation =
  | { readonly kind: 'merge'; readonly entries: readonly SourceOffsetEntry[] }
  | { readonly kind: 'replace'; readonly entries: readonly SourceOffsetEntry[] };

type StoredOffset = SourceOffsetEntry;

const CONNECT_NAMESPACE_KEY = '\u0000connect.namespace';
const CONNECT_PARTITION_KEY = '\u0000connect.partition';

abstract class MapSourceOffsetStore implements SourceOffsetStore {
  protected readonly offsets = new Map<string, StoredOffset>();
  private pending = Promise.resolve();
  private closing = false;
  private closed = false;
  private closeOperation: Promise<void> | null = null;

  async getOffset(partition: SourcePartition): Promise<SourceOffset | null> {
    await this.pending;
    this.assertOpen();
    const entry = this.offsets.get(canonicalPartition(partition));
    return entry === undefined ? null : structuredClone(entry.offset);
  }

  async getOffsets(): Promise<readonly SourceOffsetEntry[]> {
    await this.pending;
    this.assertOpen();
    return Object.freeze([...this.offsets.values()].map((entry) => Object.freeze({
      partition: structuredClone(entry.partition),
      offset: structuredClone(entry.offset),
    })));
  }

  async commit(partition: SourcePartition, offset: SourceOffset): Promise<void> {
    await this.commitBatch([{ partition, offset }]);
  }

  commitBatch(entries: readonly { readonly partition: SourcePartition; readonly offset: SourceOffset }[]): Promise<void> {
    this.assertOpen();
    const updates = entries.map(({ partition, offset }) => {
      if (!isRecord(offset)) throw new ConnectDataError('Source offsets must be objects');
      return {
        key: canonicalPartition(partition),
        entry: {
          partition: structuredClone(partition),
          offset: structuredClone(offset),
        },
      };
    });
    const operation = this.pending.then(() => this.commitUnlocked(updates));
    this.pending = operation.then(() => undefined, () => undefined);
    return operation;
  }

  replaceOffsets(entries: readonly SourceOffsetEntry[]): Promise<void> {
    return this.replaceOffsetsMatching(() => false, entries);
  }

  protected replaceOffsetsMatching(
    retain: (partition: SourcePartition) => boolean,
    entries: readonly SourceOffsetEntry[],
  ): Promise<void> {
    this.assertOpen();
    const updates = entries.map(({ partition, offset }) => {
      if (!isRecord(partition)) throw new ConnectDataError('Source partitions must be objects');
      if (!isRecord(offset)) throw new ConnectDataError('Source offsets must be objects');
      return {
        key: canonicalPartition(partition),
        entry: { partition: structuredClone(partition), offset: structuredClone(offset) },
      };
    });
    const operation = this.pending.then(async () => {
      const previous = new Map(this.offsets);
      this.offsets.clear();
      for (const [key, entry] of previous) {
        if (retain(entry.partition)) this.offsets.set(key, entry);
      }
      for (const { key, entry } of updates) this.offsets.set(key, withStoredPartition(entry, previous.get(key)));
      try {
        await this.persist({ kind: 'replace', entries: [...this.offsets.values()] });
      } catch (error) {
        this.offsets.clear();
        for (const [key, entry] of previous) this.offsets.set(key, entry);
        throw error;
      }
    });
    this.pending = operation.then(() => undefined, () => undefined);
    return operation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closing = true;
    this.closeOperation = (async () => {
      await this.pending;
      this.closed = true;
      await this.closeStorage();
    })();
    return this.closeOperation;
  }

  protected async persist(_mutation?: SourceOffsetStoreMutation): Promise<void> {}

  protected async closeStorage(): Promise<void> {}

  protected assertOpen(): void {
    if (this.closing || this.closed) throw new ConnectDataError('Source offset store is closed');
  }

  private async commitUnlocked(updates: readonly { readonly key: string; readonly entry: StoredOffset }[]): Promise<void> {
    if (updates.length === 0) return;
    const previous = new Map<string, StoredOffset | undefined>();
    for (const { key, entry } of updates) {
      if (!previous.has(key)) previous.set(key, this.offsets.get(key));
      this.offsets.set(key, withStoredPartition(entry, previous.get(key)));
    }
    try {
      await this.persist({ kind: 'merge', entries: [...previous.keys()].map((key) => this.offsets.get(key)!) });
    } catch (error) {
      for (const [key, entry] of previous) {
        if (entry === undefined) this.offsets.delete(key);
        else this.offsets.set(key, entry);
      }
      throw error;
    }
  }
}

export class MemorySourceOffsetStore extends MapSourceOffsetStore {}

export class FileSourceOffsetStore extends MapSourceOffsetStore {
  private readonly lockPath: string;

  private constructor(
    private readonly path: string,
    lockPath: string,
    private readonly lockHandle: FileLockHandle,
  ) {
    super();
    this.lockPath = lockPath;
  }

  static async open(path: string): Promise<FileSourceOffsetStore> {
    const resolvedPath = await canonicalizeStoragePath(path);
    await mkdir(dirname(resolvedPath), { recursive: true });
    const lockPath = `${resolvedPath}.lock`;
    let lockHandle: FileLockHandle;
    try {
      lockHandle = await acquireFileLock(lockPath);
    } catch (error) {
      throw new ConnectDataError(`Could not acquire source offset lock ${lockPath}`, { cause: error });
    }
    const store = new FileSourceOffsetStore(resolvedPath, lockPath, lockHandle);
    try {
      await store.load();
      return store;
    } catch (error) {
      await store.close().catch(() => undefined);
      throw error;
    }
  }

  protected override async persist(): Promise<void> {
    const offsets = [...this.offsets.entries()]
      .sort(([left], [right]) => compareStrings(left, right))
      .map(([, entry]) => [encodeValue(entry.partition, new Set()), encodeValue(entry.offset, new Set())]);
    const content = `${JSON.stringify({ version: 1, offsets })}\n`;
    const temporaryPath = `${this.path}.${process.pid}.${randomUUID()}.tmp`;
    let handle: Awaited<ReturnType<typeof open>> | null = null;
    try {
      handle = await open(temporaryPath, constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY, 0o600);
      await handle.writeFile(content, 'utf8');
      await handle.sync();
      await handle.close();
      handle = null;
      await rename(temporaryPath, this.path);
      await syncDirectory(dirname(this.path));
    } catch (error) {
      await handle?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new ConnectDataError(`Could not persist source offsets to ${this.path}`, { cause: error });
    }
  }

  protected override async closeStorage(): Promise<void> {
    try {
      await releaseFileLock(this.lockPath, this.lockHandle);
    } catch (error) {
      throw new ConnectDataError(`Could not release source offset lock ${this.lockPath}`, { cause: error });
    }
  }

  private async load(): Promise<void> {
    let content: string;
    try {
      content = await readFile(this.path, 'utf8');
    } catch (error) {
      if (isErrno(error, 'ENOENT')) return;
      throw new ConnectDataError(`Could not read source offsets from ${this.path}`, { cause: error });
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(content) as unknown;
    } catch (error) {
      throw new ConnectDataError(`Source offset file ${this.path} contains invalid JSON`, { cause: error });
    }
    if (!isRecord(parsed) || parsed.version !== 1 || !Array.isArray(parsed.offsets)) {
      throw new ConnectDataError(`Source offset file ${this.path} has an unsupported format`);
    }

    for (const pair of parsed.offsets) {
      if (!Array.isArray(pair) || pair.length !== 2) {
        throw new ConnectDataError(`Source offset file ${this.path} contains an invalid entry`);
      }
      const partition = decodeValue(pair[0]);
      const offset = decodeValue(pair[1]);
      if (!isRecord(partition) || !isRecord(offset)) {
        throw new ConnectDataError(`Source offset file ${this.path} contains an invalid partition or offset`);
      }
      const key = canonicalPartition(partition);
      if (this.offsets.has(key)) throw new ConnectDataError(`Source offset file ${this.path} contains a duplicate partition`);
      this.offsets.set(key, { partition, offset });
    }
  }
}

/** Stores Connect worker offsets in Kafka's Java-serialized FileOffsetBackingStore format. */
export class KafkaConnectFileSourceOffsetStore extends MapSourceOffsetStore {
  private readonly keyConverter = new JsonConverter({ schemasEnable: false });
  private readonly valueConverter = new JsonConverter({ schemasEnable: false });

  private constructor(
    private readonly path: string,
    private readonly lockPath: string,
    private readonly lockHandle: FileLockHandle,
  ) {
    super();
  }

  static async open(path: string): Promise<KafkaConnectFileSourceOffsetStore> {
    const resolvedPath = await canonicalizeStoragePath(path);
    await mkdir(dirname(resolvedPath), { recursive: true });
    const lockPath = `${resolvedPath}.lock`;
    let lockHandle: FileLockHandle;
    try {
      lockHandle = await acquireFileLock(lockPath);
    } catch (error) {
      throw new ConnectDataError(`Could not acquire source offset lock ${lockPath}`, { cause: error });
    }
    const store = new KafkaConnectFileSourceOffsetStore(resolvedPath, lockPath, lockHandle);
    try {
      await store.load();
      return store;
    } catch (error) {
      await store.close().catch(() => undefined);
      throw error;
    }
  }

  forConnector(connectorName: string, onClose: () => Promise<void>): SourceOffsetStore {
    if (connectorName.trim().length === 0) throw new ConnectDataError('Connector name must be a non-empty string');
    return new ConnectorScopedFileOffsetStore(this, connectorName, onClose);
  }

  replaceConnectorOffsets(connectorName: string, entries: readonly SourceOffsetEntry[]): Promise<void> {
    return this.replaceOffsetsMatching(
      (partition) => connectorNamespace(partition) !== connectorName,
      entries.map(({ partition, offset }) => ({
        partition: namespacePartition(connectorName, partition),
        offset,
      })),
    );
  }

  protected override async persist(): Promise<void> {
    const entries = [...this.offsets.entries()]
      .sort(([left], [right]) => compareStrings(left, right))
      .map(([, entry]) => {
        const namespace = connectorNamespace(entry.partition);
        const partition = connectorPartition(entry.partition);
        if (namespace === null || partition === null) {
          throw new ConnectDataError('Kafka Connect file offsets must include a namespace and source partition');
        }
        const key = this.keyConverter.fromConnectData(namespace, null, [namespace, partition]);
        const value = this.valueConverter.fromConnectData(namespace, null, entry.offset);
        if (key === null || value === null) {
          throw new ConnectDataError('Kafka Connect file offset keys and values must be non-null');
        }
        return { key: Buffer.from(key), value: Buffer.from(value) };
      });
    const content = encodeJavaSerializedByteMap(entries);
    const temporaryPath = `${this.path}.${process.pid}.${randomUUID()}.tmp`;
    let handle: Awaited<ReturnType<typeof open>> | null = null;
    try {
      handle = await open(temporaryPath, constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY, 0o600);
      await handle.writeFile(content);
      await handle.sync();
      await handle.close();
      handle = null;
      await rename(temporaryPath, this.path);
      await syncDirectory(dirname(this.path));
    } catch (error) {
      await handle?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw new ConnectDataError(`Could not persist Kafka Connect file offsets to ${this.path}`, { cause: error });
    }
  }

  protected override async closeStorage(): Promise<void> {
    try {
      await releaseFileLock(this.lockPath, this.lockHandle);
    } catch (error) {
      throw new ConnectDataError(`Could not release source offset lock ${this.lockPath}`, { cause: error });
    }
  }

  private async load(): Promise<void> {
    let content: Buffer;
    try {
      content = await readFile(this.path);
    } catch (error) {
      if (isErrno(error, 'ENOENT')) return;
      throw new ConnectDataError(`Could not read Kafka Connect file offsets from ${this.path}`, { cause: error });
    }
    if (content.length === 0) return;

    const entries = decodeJavaSerializedByteMap(content);
    for (const entry of entries) {
      if (entry.key === null) throw new ConnectDataError(`Kafka Connect offset file ${this.path} contains a null key`);
      if (entry.value === null) continue;
      const decodedKey = this.keyConverter.toConnectData('', entry.key).value;
      if (!Array.isArray(decodedKey) || decodedKey.length !== 2 || typeof decodedKey[0] !== 'string' ||
        !isRecord(decodedKey[1])) {
        throw new ConnectDataError(`Kafka Connect offset file ${this.path} contains an invalid key`);
      }
      const decodedOffset = this.valueConverter.toConnectData(decodedKey[0], entry.value).value;
      if (!isRecord(decodedOffset)) {
        throw new ConnectDataError(`Kafka Connect offset file ${this.path} contains an invalid offset`);
      }
      const partition = namespacePartition(decodedKey[0], decodedKey[1]);
      this.offsets.set(canonicalPartition(partition), {
        partition,
        offset: decodedOffset,
      });
    }
  }
}

class ConnectorScopedFileOffsetStore implements SourceOffsetStore {
  private closed = false;
  private closeOperation: Promise<void> | null = null;

  constructor(
    private readonly store: KafkaConnectFileSourceOffsetStore,
    private readonly connectorName: string,
    private readonly onClose: () => Promise<void>,
  ) {}

  async getOffset(partition: SourcePartition): Promise<SourceOffset | null> {
    this.assertOpen();
    return this.store.getOffset(namespacePartition(this.connectorName, partition));
  }

  async getOffsets(): Promise<readonly SourceOffsetEntry[]> {
    this.assertOpen();
    const entries = await this.store.getOffsets();
    return Object.freeze(entries.flatMap((entry) => {
      if (connectorNamespace(entry.partition) !== this.connectorName) return [];
      const partition = connectorPartition(entry.partition);
      if (partition === null) return [];
      return [Object.freeze({ partition, offset: entry.offset })];
    }));
  }

  async commit(partition: SourcePartition, offset: SourceOffset): Promise<void> {
    this.assertOpen();
    await this.store.commit(namespacePartition(this.connectorName, partition), offset);
  }

  async commitBatch(entries: readonly SourceOffsetEntry[]): Promise<void> {
    this.assertOpen();
    await this.store.commitBatch(entries.map(({ partition, offset }) => ({
      partition: namespacePartition(this.connectorName, partition),
      offset,
    })));
  }

  replaceOffsets(entries: readonly SourceOffsetEntry[]): Promise<void> {
    this.assertOpen();
    return this.store.replaceConnectorOffsets(this.connectorName, entries);
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closed = true;
    this.closeOperation = this.onClose();
    return this.closeOperation;
  }

  private assertOpen(): void {
    if (this.closed) throw new ConnectDataError('Source offset store is closed');
  }
}

function namespacePartition(namespace: string, partition: SourcePartition): SourcePartition {
  if (!isRecord(partition)) throw new ConnectDataError('Source partitions must be objects');
  return Object.freeze({
    [CONNECT_NAMESPACE_KEY]: namespace,
    [CONNECT_PARTITION_KEY]: structuredClone(partition),
  });
}

function connectorNamespace(partition: SourcePartition): string | null {
  const namespace = partition[CONNECT_NAMESPACE_KEY];
  return typeof namespace === 'string' ? namespace : null;
}

function connectorPartition(partition: SourcePartition): SourcePartition | null {
  const sourcePartition = partition[CONNECT_PARTITION_KEY];
  return isRecord(sourcePartition) ? sourcePartition : null;
}

/** Keeps the stored field order, so an entry written by Java Connect is updated instead of duplicated under a new key. */
function withStoredPartition(entry: StoredOffset, stored: StoredOffset | undefined): StoredOffset {
  return stored === undefined ? entry : { partition: stored.partition, offset: entry.offset };
}

function canonicalPartition(partition: SourcePartition): string {
  if (!isRecord(partition)) throw new ConnectDataError('Source partitions must be objects');
  return JSON.stringify(encodeValue(partition, new Set(), true));
}

/** Returns a stable identity for a source partition, including typed offset values. */
export function canonicalSourcePartition(partition: SourcePartition): string {
  return canonicalPartition(partition);
}

/** With mergeIntegers, 1 and 1n are the same value: stores that use JSON read every integer back as a bigint. */
function encodeValue(value: unknown, stack: Set<object>, mergeIntegers = false): unknown {
  if (value === null) return ['null'];
  if (typeof value === 'string') return ['string', value];
  if (typeof value === 'boolean') return ['boolean', value];
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new ConnectDataError('Source offset numbers must be finite');
    if (mergeIntegers && Number.isInteger(value)) return ['bigint', BigInt(value).toString()];
    return ['number', Object.is(value, -0) ? '-0' : String(value)];
  }
  if (typeof value === 'bigint') return ['bigint', value.toString()];
  if (value instanceof Uint8Array) return ['bytes', Buffer.from(value).toString('base64')];
  if (value instanceof Date) {
    if (!Number.isFinite(value.getTime())) throw new ConnectDataError('Source offset dates must be valid');
    return ['date', value.toISOString()];
  }
  if (Array.isArray(value)) {
    return withStack(value, stack, () => [
      'array',
      ...Array.from({ length: value.length }, (_unused, index) => encodeValue(value[index], stack, mergeIntegers)),
    ]);
  }
  if (value instanceof Map) {
    return withStack(value, stack, () => [
      'map',
      ...[...value.entries()]
        .map(([key, member]) => [encodeValue(key, stack, mergeIntegers), encodeValue(member, stack, mergeIntegers)] as const)
        .sort((left, right) => compareStrings(JSON.stringify(left), JSON.stringify(right))),
    ]);
  }
  if (isRecord(value)) {
    return withStack(value, stack, () => [
      'object',
      ...Object.keys(value).sort().map((key) => [key, encodeValue(value[key], stack, mergeIntegers)]),
    ]);
  }
  throw new ConnectDataError(`Unsupported source offset value ${typeof value}`);
}

function decodeValue(value: unknown): unknown {
  if (!Array.isArray(value) || typeof value[0] !== 'string') {
    throw new ConnectDataError('Source offset file contains an invalid encoded value');
  }
  const [tag, ...items] = value;
  switch (tag) {
    case 'null':
      if (items.length === 0) return null;
      break;
    case 'string':
      if (items.length === 1 && typeof items[0] === 'string') return items[0];
      break;
    case 'boolean':
      if (items.length === 1 && typeof items[0] === 'boolean') return items[0];
      break;
    case 'number': {
      if (items.length !== 1 || typeof items[0] !== 'string') break;
      const number = items[0] === '-0' ? -0 : Number(items[0]);
      if (Number.isFinite(number)) return number;
      break;
    }
    case 'bigint':
      if (items.length === 1 && typeof items[0] === 'string' && /^-?\d+$/.test(items[0])) {
        return BigInt(items[0]);
      }
      break;
    case 'bytes':
      if (items.length === 1 && typeof items[0] === 'string') {
        const bytes = Buffer.from(items[0], 'base64');
        if (bytes.toString('base64') === items[0]) return bytes;
      }
      break;
    case 'date':
      if (items.length === 1 && typeof items[0] === 'string') {
        const date = new Date(items[0]);
        if (Number.isFinite(date.getTime()) && date.toISOString() === items[0]) return date;
      }
      break;
    case 'array':
      return items.map(decodeValue);
    case 'map': {
      const entries = items.map(decodePair);
      return new Map(entries);
    }
    case 'object': {
      const record = Object.create(null) as Record<string, unknown>;
      for (const item of items) {
        if (!Array.isArray(item) || item.length !== 2 || typeof item[0] !== 'string') {
          throw new ConnectDataError('Source offset file contains an invalid object value');
        }
        const key = item[0];
        if (Object.hasOwn(record, key)) {
          throw new ConnectDataError('Source offset file contains an invalid object value');
        }
        record[key] = decodeValue(item[1]);
      }
      return record;
    }
  }
  throw new ConnectDataError(`Source offset file contains invalid ${tag} data`);
}

function decodePair(value: unknown): readonly [unknown, unknown] {
  if (!Array.isArray(value) || value.length !== 2) {
    throw new ConnectDataError('Source offset file contains an invalid map entry');
  }
  return [decodeValue(value[0]), decodeValue(value[1])];
}

function withStack<T>(value: object, stack: Set<object>, callback: () => T): T {
  if (stack.has(value)) throw new ConnectDataError('Source offset values cannot contain cycles');
  stack.add(value);
  try {
    return callback();
  } finally {
    stack.delete(value);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value) ||
    value instanceof Uint8Array || value instanceof Date || value instanceof Map) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

function compareStrings(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function isErrno(error: unknown, code: string): boolean {
  return error instanceof Error && 'code' in error && error.code === code;
}
