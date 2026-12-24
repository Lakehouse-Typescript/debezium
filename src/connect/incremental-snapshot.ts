import { randomUUID } from 'node:crypto';
import { ConnectDataError } from './data.js';

export const INCREMENTAL_SNAPSHOT_OFFSET_KEYS = Object.freeze({
  primaryKey: 'incremental_snapshot_primary_key',
  maximumKey: 'incremental_snapshot_maximum_key',
  totalRows: 'incremental_snapshot_total_rows',
  correlationId: 'incremental_snapshot_correlation_id',
  collections: 'incremental_snapshot_collections',
  collectionId: 'incremental_snapshot_collections_id',
  additionalCondition: 'incremental_snapshot_collections_additional_condition',
  surrogateKey: 'incremental_snapshot_collections_surrogate_key',
  collectionCorrelationId: 'incremental_snapshot_collections_correlation_id',
});

export interface IncrementalSnapshotCondition {
  readonly dataCollectionPattern: string;
  readonly filter: string | null;
}

export interface IncrementalSnapshotDataCollection<T> {
  readonly id: T;
  readonly identifier: string;
  readonly additionalCondition: string;
  readonly surrogateKey: string;
  readonly correlationId: string | null;
}

export interface IncrementalSnapshotContextOptions<T> {
  readonly parseIdentifier?: (identifier: string) => T;
  readonly stringifyIdentifier?: (id: T) => string;
  readonly encodeKeys?: (keys: readonly unknown[] | null) => string;
  readonly decodeKeys?: (value: string) => readonly unknown[] | null;
  readonly cloneKeys?: (keys: readonly unknown[] | null) => readonly unknown[] | null;
}

export class IncrementalSnapshotContext<T = string> {
  private readonly collections: IncrementalSnapshotDataCollection<T>[] = [];
  private readonly parseIdentifier: (identifier: string) => T;
  private readonly stringifyIdentifier: (id: T) => string;
  private readonly encodeKeys: (keys: readonly unknown[] | null) => string;
  private readonly decodeKeys: (value: string) => readonly unknown[] | null;
  private readonly cloneKeys: (keys: readonly unknown[] | null) => readonly unknown[] | null;
  private readonly collectionsToStop: string[] = [];
  /** The queued tables that a stop request matched when it arrived, so that it does not stop later requests. */
  private readonly stoppedCollections = new Set<IncrementalSnapshotDataCollection<T>>();
  private paused = false;
  private windowOpened = false;
  private chunkEndPosition: readonly unknown[] | null = null;
  private chunkStartPosition: readonly unknown[] | null = null;
  private lastEventKeySent: readonly unknown[] | null = null;
  private maximumKeyValue: readonly unknown[] | null = null;
  private totalRowsValue: number | null = null;
  private currentChunkIdValue: string | null = null;
  private correlationIdValue: string | null = null;

  constructor(options: IncrementalSnapshotContextOptions<T> = {}) {
    this.parseIdentifier = options.parseIdentifier ?? ((identifier) => identifier as T);
    this.stringifyIdentifier = options.stringifyIdentifier ?? ((id) => String(id));
    this.encodeKeys = options.encodeKeys ?? defaultEncodeKeys;
    this.decodeKeys = options.decodeKeys ?? defaultDecodeKeys;
    this.cloneKeys = options.cloneKeys ?? defaultCloneKeys;
  }

  static load<T = string>(
    offset: Readonly<Record<string, unknown>>,
    options: IncrementalSnapshotContextOptions<T> = {},
  ): IncrementalSnapshotContext<T> {
    const context = new IncrementalSnapshotContext(options);
    context.restore(offset);
    return context;
  }

  get currentDataCollection(): IncrementalSnapshotDataCollection<T> | null {
    return this.collections[0] ?? null;
  }

  get dataCollectionsToBeSnapshottedCount(): number {
    return this.collections.length;
  }

  get snapshotRunning(): boolean {
    return this.collections.length > 0;
  }

  get snapshotPaused(): boolean {
    return this.paused;
  }

  get deduplicationNeeded(): boolean {
    return this.windowOpened;
  }

  /** Whether the current table has not delivered any row yet, also not before a restart. */
  get beforeFirstRow(): boolean {
    return this.chunkEndPosition === null && this.lastEventKeySent === null;
  }

  get nonInitialChunk(): boolean {
    return this.chunkEndPosition !== null;
  }

  get currentChunkId(): string | null {
    return this.currentChunkIdValue;
  }

  get chunkEnd(): readonly unknown[] | null {
    return this.chunkEndPosition;
  }

  get lastEventKey(): readonly unknown[] | null {
    return this.lastEventKeySent;
  }

  get maximumKey(): readonly unknown[] | null {
    return this.maximumKeyValue;
  }

  get totalRows(): number | null {
    return this.totalRowsValue;
  }

  get correlationId(): string | null {
    return this.correlationIdValue;
  }

  getDataCollections(): readonly IncrementalSnapshotDataCollection<T>[] {
    return Object.freeze([...this.collections]);
  }

  addDataCollectionNamesToSnapshot(
    correlationId: string,
    dataCollectionIds: readonly string[],
    additionalConditions: readonly IncrementalSnapshotCondition[] = [],
    surrogateKey = '',
  ): readonly IncrementalSnapshotDataCollection<T>[] {
    const added: IncrementalSnapshotDataCollection<T>[] = [];
    for (const identifier of dataCollectionIds) {
      const matchedCondition = additionalConditions.find((condition) => matchesPattern(condition.dataCollectionPattern, identifier));
      let id: T;
      try {
        id = this.parseIdentifier(identifier);
      } catch {
        continue;
      }
      const collection = Object.freeze({
        id,
        identifier: this.stringifyIdentifier(id),
        additionalCondition: matchedCondition?.filter ?? '',
        surrogateKey,
        correlationId: correlationId.length === 0 ? null : correlationId,
      });
      added.push(collection);
    }
    this.collections.push(...added);
    this.correlationIdValue = correlationId.length === 0 ? null : correlationId;
    return Object.freeze(added);
  }

  nextDataCollection(): IncrementalSnapshotDataCollection<T> | null {
    this.resetChunk();
    this.totalRowsValue = null;
    return this.collections.shift() ?? null;
  }

  openWindow(id: string): boolean {
    if (!this.isCurrentChunkSignal(id)) return false;
    this.windowOpened = true;
    return true;
  }

  closeWindow(id: string): boolean {
    if (!this.isCurrentChunkSignal(id)) return false;
    this.windowOpened = false;
    return true;
  }

  pauseSnapshot(): void {
    this.paused = true;
  }

  resumeSnapshot(): void {
    this.paused = false;
  }

  startNewChunk(id = randomUUID()): string {
    this.chunkStartPosition = this.cloneKeys(this.chunkEndPosition);
    this.currentChunkIdValue = id;
    return id;
  }

  nextChunkPosition(lastKey: readonly unknown[] | null): void {
    this.chunkEndPosition = this.cloneKeys(lastKey);
  }

  sendEvent(key: readonly unknown[] | null): void {
    this.lastEventKeySent = this.cloneKeys(key);
  }

  setMaximumKey(key: readonly unknown[] | null): void {
    this.maximumKeyValue = this.cloneKeys(key);
  }

  setTotalRows(totalRows: number | null): void {
    if (totalRows !== null && (!Number.isSafeInteger(totalRows) || totalRows < 0)) {
      throw new ConnectDataError('Incremental snapshot totalRows must be a non-negative safe integer or null');
    }
    this.totalRowsValue = totalRows;
  }

  /** Marks the matching tables. Offsets leave them out from now on; the open chunk ends before they are removed. */
  requestSnapshotStop(
    dataCollectionIds: readonly string[] | null,
    matches: (pattern: string, identifier: string) => boolean = matchesPattern,
  ): void {
    if (!this.snapshotRunning) return;
    const patterns = dataCollectionIds === null || dataCollectionIds.length === 0 ? ['.*'] : dataCollectionIds;
    this.collectionsToStop.push(...patterns);
    for (const collection of this.collections) {
      if (patterns.some((pattern) => matches(pattern, collection.identifier))) this.stoppedCollections.add(collection);
    }
  }

  getDataCollectionsToStop(): readonly string[] {
    return Object.freeze(this.collectionsToStop.splice(0));
  }

  /** Removes the tables that stop requests matched. */
  applySnapshotStops(): void {
    for (const collection of this.stoppedCollections) {
      const index = this.collections.indexOf(collection);
      if (index === 0) this.nextDataCollection();
      else if (index > 0) this.collections.splice(index, 1);
    }
    this.stoppedCollections.clear();
    this.collectionsToStop.length = 0;
  }

  removeDataCollectionFromSnapshot(identifier: string): boolean {
    const before = this.collections.length;
    if (this.collections[0]?.identifier === identifier) {
      // The next collection starts at its own first key.
      this.resetChunk();
      this.totalRowsValue = null;
    }
    for (let index = this.collections.length - 1; index >= 0; index--) {
      if (this.collections[index]!.identifier === identifier) this.collections.splice(index, 1);
    }
    return this.collections.length !== before;
  }

  unsetCorrelationId(): void {
    this.correlationIdValue = null;
  }

  revertChunk(): void {
    this.chunkEndPosition = this.cloneKeys(this.chunkStartPosition);
    this.windowOpened = false;
  }

  store(offset: Readonly<Record<string, unknown>>): Readonly<Record<string, unknown>> {
    const collections = this.collections.filter((collection) => !this.stoppedCollections.has(collection));
    if (collections.length === 0) return offset;
    const started = collections[0] === this.collections[0];
    const stored: Record<string, unknown> = { ...offset };
    stored[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.primaryKey] = this.encodeKeys(started ? this.lastEventKeySent : null);
    stored[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.maximumKey] = this.encodeKeys(started ? this.maximumKeyValue : null);
    if (this.totalRowsValue === null || !started) delete stored[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.totalRows];
    else stored[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.totalRows] = String(this.totalRowsValue);
    stored[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collections] = JSON.stringify(collections.map((collection) => ({
      [INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionId]: collection.identifier,
      [INCREMENTAL_SNAPSHOT_OFFSET_KEYS.additionalCondition]: collection.additionalCondition || null,
      [INCREMENTAL_SNAPSHOT_OFFSET_KEYS.surrogateKey]: collection.surrogateKey || null,
      [INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionCorrelationId]: collection.correlationId,
    })));
    if (this.correlationIdValue === null) delete stored[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.correlationId];
    else stored[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.correlationId] = this.correlationIdValue;
    return Object.freeze(stored);
  }

  restore(offset: Readonly<Record<string, unknown>>): void {
    this.resetChunk();
    this.collections.length = 0;
    this.collectionsToStop.length = 0;
    this.stoppedCollections.clear();
    const primaryKey = offset[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.primaryKey];
    this.chunkEndPosition = typeof primaryKey === 'string' ? this.decodeKeys(primaryKey) : null;
    this.chunkStartPosition = this.cloneKeys(this.chunkEndPosition);
    // Offsets stored before the next row must still name the last one, or another restart would begin the table again.
    this.lastEventKeySent = this.cloneKeys(this.chunkEndPosition);
    const maximumKey = offset[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.maximumKey];
    this.maximumKeyValue = typeof maximumKey === 'string' ? this.decodeKeys(maximumKey) : null;
    const totalRows = offset[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.totalRows];
    this.totalRowsValue = totalRows === undefined ? null : parseTotalRows(totalRows);
    const serializedCollections = offset[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collections];
    if (serializedCollections !== undefined) {
      const parsed = parseCollections(serializedCollections);
      for (const collection of parsed) {
        this.collections.push(Object.freeze({
          id: this.parseIdentifier(collection[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionId]!),
          identifier: collection[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionId]!,
          additionalCondition: collection[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.additionalCondition] ?? '',
          surrogateKey: collection[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.surrogateKey] ?? '',
          correlationId: collection[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionCorrelationId] ?? null,
        }));
      }
    }
    const correlationId = offset[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.correlationId];
    this.correlationIdValue = typeof correlationId === 'string' ? correlationId : null;
  }

  private resetChunk(): void {
    this.lastEventKeySent = null;
    this.chunkEndPosition = null;
    this.chunkStartPosition = null;
    this.maximumKeyValue = null;
    this.currentChunkIdValue = null;
    this.windowOpened = false;
  }

  private isCurrentChunkSignal(id: string): boolean {
    return this.currentChunkIdValue !== null && id.startsWith(this.currentChunkIdValue);
  }
}

function matchesPattern(pattern: string, value: string): boolean {
  try {
    return new RegExp(`^(?:${pattern})$`, 'i').test(value);
  } catch (error) {
    throw new ConnectDataError(`Invalid incremental snapshot data-collection pattern '${pattern}'`, { cause: error });
  }
}

function parseCollections(value: unknown): readonly Record<string, string | null>[] {
  if (typeof value !== 'string') throw new ConnectDataError('Incremental snapshot collection state must be a string');
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    throw new ConnectDataError('Incremental snapshot collection state contains invalid JSON', { cause: error });
  }
  if (!Array.isArray(parsed)) throw new ConnectDataError('Incremental snapshot collection state must be an array');
  return parsed.map((entry) => {
    if (typeof entry !== 'object' || entry === null || Array.isArray(entry)) {
      throw new ConnectDataError('Incremental snapshot collection state contains an invalid entry');
    }
    const record = entry as Record<string, unknown>;
    const id = record[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionId];
    const additionalCondition = record[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.additionalCondition] ?? null;
    const surrogateKey = record[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.surrogateKey] ?? null;
    const correlationId = record[INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionCorrelationId] ?? null;
    if (typeof id !== 'string' || (additionalCondition !== null && typeof additionalCondition !== 'string') ||
      (surrogateKey !== null && typeof surrogateKey !== 'string') ||
      (correlationId !== null && typeof correlationId !== 'string')) {
      throw new ConnectDataError('Incremental snapshot collection state contains invalid fields');
    }
    return Object.freeze({
      [INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionId]: id,
      [INCREMENTAL_SNAPSHOT_OFFSET_KEYS.additionalCondition]: additionalCondition,
      [INCREMENTAL_SNAPSHOT_OFFSET_KEYS.surrogateKey]: surrogateKey,
      [INCREMENTAL_SNAPSHOT_OFFSET_KEYS.collectionCorrelationId]: correlationId,
    });
  });
}

function parseTotalRows(value: unknown): number {
  const parsed = typeof value === 'number' ? value : typeof value === 'string' ? Number(value) : NaN;
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new ConnectDataError('Incremental snapshot totalRows offset is invalid');
  }
  return parsed;
}

function defaultCloneKeys(value: readonly unknown[] | null): readonly unknown[] | null {
  return value === null ? null : Object.freeze(structuredClone([...value]));
}

function defaultEncodeKeys(keys: readonly unknown[] | null): string {
  try {
    return JSON.stringify(keys);
  } catch (error) {
    throw new ConnectDataError('Could not serialize incremental snapshot key', { cause: error });
  }
}

function defaultDecodeKeys(value: string): readonly unknown[] | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    throw new ConnectDataError('Incremental snapshot key contains invalid JSON', { cause: error });
  }
  if (parsed === null) return null;
  if (!Array.isArray(parsed)) throw new ConnectDataError('Incremental snapshot key must be an array or null');
  return Object.freeze(parsed);
}
