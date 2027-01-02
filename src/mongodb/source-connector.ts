/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { BSONSerializeOptions, MongoClient, Timestamp, ChangeStream, Document, MongoClientOptions } from 'mongodb';
import type {
  ConnectorConfig,
  ConnectorContext,
  SourceConnector,
  SourceOffset,
  SourcePartition,
  SourceTask,
  SourceTaskContext,
} from '../connect/connector.js';
import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import { IncrementalSnapshotContext } from '../connect/incremental-snapshot.js';
import { SourceRecord } from '../connect/record.js';
import { parseStandardSignalCommand, rejectUnreadableSignal, warnIgnoredSignal, warnSkippedSnapshot, type DebeziumSignal, type StandardSignalCommand } from '../connect/signals.js';
import { transactionBlockSchema } from '../connect/transaction.js';
import { MongoFieldSelector } from './field-selector.js';
import { createSnapshotterForMode, type Snapshotter, type SnapshotterProperties } from '../connect/snapshotter.js';
import { augmentSourceRecordKey, DefaultTopicNamingStrategy, mongoDataCollectionId, type TopicNamingStrategy } from '../relational/topic-naming-strategy.js';
import { DEBEZIUM_VERSION } from '../core/version.js';

const optionalMongodb = optionalDependency<typeof import('mongodb')>('mongodb');

type MongoSnapshotMode = 'initial' | 'never' | 'no_data' | 'always' | 'initial_only' | 'when_needed' | 'configuration_based' | 'custom';
export type MongoJsonMode = 'legacy' | 'strict' | 'extended' | 'canonical' | 'relaxed';
export type MongoCaptureScope = 'deployment' | 'database' | 'collection';
export type MongoPostImageMode = 'off' | 'lookup' | 'post_image' | 'post_image_required';
export type MongoPreImageMode = 'off' | 'when_available' | 'required';
export type MongoOversizeHandlingMode = 'fail' | 'skip' | 'split';
export type MongoSkippedOperation = 'r' | 'c' | 'u' | 'd' | 't';
export type MongoFiltersMatchMode = 'regex' | 'literal';

type MongoNameFilter =
  | { readonly mode: 'regex'; readonly patterns: readonly RegExp[] }
  | { readonly mode: 'literal'; readonly values: readonly string[] };

interface MongoChangeEvent extends Document {
  readonly _id: Document;
  readonly operationType?: string;
  readonly ns?: Document;
  readonly documentKey?: Document;
  readonly fullDocument?: Document | null;
  readonly fullDocumentBeforeChange?: Document | null;
  readonly updateDescription?: Document;
  readonly clusterTime?: Timestamp;
  readonly lsid?: Document;
  readonly txnNumber?: unknown;
  readonly wallTime?: Date;
  readonly splitEvent?: { readonly fragment: unknown; readonly of: unknown } | null;
}

export interface MongoDbSourceConnectorOptions {
  readonly connectionString: string;
  readonly topicPrefix: string;
  readonly topicNamingStrategy?: TopicNamingStrategy;
  readonly clientOptions?: MongoClientOptions;
  readonly databaseIncludeList?: readonly string[];
  readonly databaseExcludeList?: readonly string[];
  readonly collectionIncludeList?: readonly string[];
  readonly collectionExcludeList?: readonly string[];
  readonly fieldExcludeList?: string;
  readonly fieldRenames?: string;
  readonly cursorPipeline?: readonly Document[];
  readonly cursorPipelineOrder?: 'internal_first' | 'user_first' | 'user_only';
  readonly cursorOversizeHandlingMode?: MongoOversizeHandlingMode;
  readonly cursorOversizeSkipThreshold?: number;
  readonly skippedOperations?: readonly MongoSkippedOperation[];
  readonly filtersMatchMode?: MongoFiltersMatchMode;
  readonly captureScope?: MongoCaptureScope;
  readonly captureTarget?: string;
  readonly postImageMode?: MongoPostImageMode;
  readonly preImageMode?: MongoPreImageMode;
  readonly snapshotMode?: MongoSnapshotMode;
  readonly snapshotCollectionFilterOverrides?: Readonly<Record<string, Document>>;
  readonly captureStartOperationTime?: bigint;
  readonly snapshotter?: Snapshotter;
  readonly snapshotterProperties?: SnapshotterProperties;
  readonly snapshotFetchSize?: number;
  readonly signalDataCollection?: string;
  readonly incrementalSnapshotChunkSize?: number;
  readonly incrementalSnapshotWatermarkingStrategy?: 'insert_insert' | 'insert_delete';
  readonly maxBufferedBatches?: number;
  readonly maxAwaitTimeMs?: number;
  /** Retries of the change stream and of incremental snapshots after a transient MongoDB or network error. */
  readonly reconnect?: {
    readonly initialDelayMs?: number;
    readonly maxDelayMs?: number;
    readonly maxRetries?: number;
  };
  readonly fullDocumentBeforeChange?: 'off' | 'whenAvailable' | 'required';
  readonly jsonSerializationMode?: MongoJsonMode;
  readonly tombstonesOnDelete?: boolean;
}

export type MongoSourceConnectorOptions = MongoDbSourceConnectorOptions;

interface NormalizedMongoOptions {
  readonly connectionString: string;
  readonly topicPrefix: string;
  readonly topicNamingStrategy: TopicNamingStrategy;
  readonly clientOptions: MongoClientOptions;
  readonly databaseInclude: MongoNameFilter | null;
  readonly databaseExclude: MongoNameFilter | null;
  readonly collectionInclude: MongoNameFilter | null;
  readonly collectionExclude: MongoNameFilter | null;
  readonly fieldSelector: MongoFieldSelector;
  readonly cursorPipeline: readonly Document[];
  readonly cursorPipelineOrder: 'internal_first' | 'user_first' | 'user_only';
  readonly cursorOversizeHandlingMode: MongoOversizeHandlingMode;
  readonly cursorOversizeSkipThreshold: number;
  readonly skippedOperations: readonly MongoSkippedOperation[];
  readonly filtersMatchMode: MongoFiltersMatchMode;
  readonly captureScope: MongoCaptureScope;
  readonly captureDatabase: string | null;
  readonly captureCollection: string | null;
  readonly postImageMode: MongoPostImageMode;
  readonly preImageMode: MongoPreImageMode;
  readonly snapshotMode: MongoSnapshotMode;
  readonly captureStartPosition: MongoPosition | null;
  readonly snapshotCollectionFilterOverrides: Readonly<Record<string, Document>>;
  readonly snapshotter: Snapshotter;
  readonly snapshotFetchSize: number;
  readonly signalDataCollection: MongoSignalCollection | null;
  readonly incrementalSnapshotChunkSize: number;
  readonly incrementalSnapshotWatermarkingStrategy: 'insert_insert' | 'insert_delete';
  readonly maxBufferedBatches: number;
  readonly maxAwaitTimeMs: number;
  readonly reconnect: { readonly initialDelayMs: number; readonly maxDelayMs: number; readonly maxRetries: number };
  readonly jsonSerializationMode: MongoJsonMode;
  readonly tombstonesOnDelete: boolean;
}

interface MongoPosition {
  readonly sec: number;
  readonly ord: number;
  readonly resumeToken: Document | null;
}

interface SnapshotCollection {
  readonly database: string;
  readonly name: string;
}

interface MongoSignalCollection {
  readonly database: string;
  readonly collection: string;
}

interface PendingSnapshotRecord {
  readonly collection: SnapshotCollection;
  readonly document: Document;
}

interface CollectionNamespace {
  readonly database: string;
  readonly collection: string;
}

/** Without these the driver turns int64 and double into the same number, and rejects regular expressions JavaScript lacks. */
const LOSSLESS_BSON: BSONSerializeOptions = Object.freeze({
  promoteValues: false,
  promoteLongs: false,
  promoteBuffers: false,
  useBigInt64: false,
  bsonRegExp: true,
});
const SYSTEM_DATABASES = new Set(['admin', 'config', 'local']);
const MONGO_CONNECTOR_NAME = 'mongodb';
const MONGO_SOURCE_SCHEMA_NAME = 'io.debezium.connector.mongo.Source';
const JSON_SCHEMA = Schema.primitive('string', {
  name: 'io.debezium.data.Json',
  version: 1,
  optional: true,
});
const MONGO_SOURCE_SCHEMA = mongoSourceSchema();

export class MongoDbSourceConnector implements SourceConnector {
  private readonly options: NormalizedMongoOptions;
  private task: MongoSourceTask | null = null;
  private started = false;

  constructor(options: MongoDbSourceConnectorOptions) {
    this.options = normalizeOptions(options);
  }

  version(): string {
    return DEBEZIUM_VERSION;
  }

  taskFactory(): { create(): SourceTask } {
    return {
      create: () => {
        if (this.task !== null) throw new ConnectDataError('MongoDB source connector creates one task');
        this.task = new MongoSourceTask(this.options);
        return this.task;
      },
    };
  }

  start(_config: ConnectorConfig, _context: ConnectorContext): void {
    if (this.started) throw new ConnectDataError('MongoDB source connector can only start once');
    this.started = true;
  }

  taskConfigs(maxTasks: number): readonly ConnectorConfig[] {
    if (!Number.isSafeInteger(maxTasks) || maxTasks < 1) {
      throw new ConnectDataError('maxTasks must be a positive safe integer');
    }
    return Object.freeze([Object.freeze({})]);
  }

  async stop(): Promise<void> {
    await this.task?.stop();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }
}

export class MongoSourceConnector extends MongoDbSourceConnector {}

class MongoSourceTask implements SourceTask {
  private readonly snapshotBatches: MongoBatchQueue;
  private readonly changeBatches: MongoBatchQueue;
  private readonly shutdown = new AbortController();
  private readonly partition: SourcePartition;
  private context: SourceTaskContext | null = null;
  private signal: AbortSignal | null = null;
  private client: MongoClient | null = null;
  private changeStream: ChangeStream<Document, MongoChangeEvent> | null = null;
  private snapshotRun: Promise<void> | null = null;
  private streamRun: Promise<void> | null = null;
  private incrementalSnapshotRun: Promise<void> | null = null;
  private abortListener: (() => void) | null = null;
  private incrementalContext = createMongoIncrementalSnapshotContext();
  private readonly incrementalWindow = new Map<string, Document>();
  private readonly incrementalChangedKeys = new Set<string>();
  private readonly splitEventHandler = new MongoSplitEventHandler();
  private incrementalWindowCollection: string | null = null;
  private readonly watermarkWaiters = new Map<string, () => void>();
  private signalOperations: Promise<void> = Promise.resolve();
  private currentPosition: MongoPosition | null = null;
  private resumePosition: MongoPosition | null = null;
  private streaming = false;
  private finished = false;
  private started = false;

  constructor(private readonly options: NormalizedMongoOptions) {
    this.snapshotBatches = new MongoBatchQueue(options.maxBufferedBatches);
    this.changeBatches = new MongoBatchQueue(options.maxBufferedBatches);
    this.partition = Object.freeze({ server_id: options.topicPrefix });
  }

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('MongoDB source task can only start once');
    this.started = true;
    this.context = context;
    this.signal = AbortSignal.any([context.signal, this.shutdown.signal]);
    if (this.signal.aborted) return this.finish();

    this.client = new optionalMongodb.MongoClient(this.options.connectionString, this.options.clientOptions);
    try {
      await this.client.connect();
      if (this.signal.aborted) {
        this.finish();
        await this.closeClient();
        return;
      }
      const previousOffset = await context.offsets.getOffset(this.partition);
      if (previousOffset !== null) this.incrementalContext.restore(previousOffset);
      if (this.signal.aborted) {
        this.finish();
        await this.closeClient();
        return;
      }
      if (isIncompleteSnapshot(previousOffset) &&
        (this.options.snapshotMode === 'never' || this.options.snapshotMode === 'no_data')) {
        throw new ConnectDataError('The saved MongoDB offset has an incomplete snapshot; enable snapshotMode to resume it');
      }
      if (shouldTakeSnapshot(this.options.snapshotter, previousOffset)) {
        const position = await this.captureMongoPosition();
        if (this.signal.aborted) {
          this.finish();
          await this.closeClient();
          return;
        }
        this.startInitialSnapshot(position);
      } else if (!this.options.snapshotter.shouldStream()) {
        this.finish();
        await this.closeClient();
      } else {
        const position = previousOffset === null
          ? this.options.captureStartPosition ?? await this.captureOperationTime()
          : positionFromOffset(previousOffset);
        this.beginStreaming(position);
        try {
          await this.readNextChange();
        } catch (error) {
          if (this.options.snapshotMode !== 'when_needed' || previousOffset === null ||
            !isUnavailableResumePosition(error)) throw error;
          await this.endStreaming();
          const freshPosition = await this.captureMongoPosition();
          if (this.signal.aborted) return;
          this.startInitialSnapshot(freshPosition);
          return;
        }
        this.consumeChanges();
        this.snapshotBatches.finish();
        this.startPendingIncrementalSnapshot();
      }
    } catch (error) {
      if (this.signal.aborted) {
        this.finish();
        await this.closeClient();
        return;
      }
      await this.closeClient();
      throw error;
    }
  }

  poll(): Promise<readonly SourceRecord[] | null> {
    if (!this.started) throw new ConnectDataError('MongoDB source task has not started');
    return this.pollNextBatch();
  }

  isFinished(): boolean {
    return this.finished;
  }

  async stop(): Promise<void> {
    if (this.abortListener !== null) {
      this.signal?.removeEventListener('abort', this.abortListener);
      this.abortListener = null;
    }
    this.shutdown.abort(new Error('MongoDB source task stopped'));
    this.changeStream?.close().catch(() => undefined);
    this.finish();
    await this.closeClient();
    await this.snapshotRun?.catch(() => undefined);
    await this.streamRun?.catch(() => undefined);
    await this.incrementalSnapshotRun?.catch(() => undefined);
  }

  handleSignal(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> {
    return this.serializeSignalOperation(() => this.processSignal(signal, command));
  }

  private async processSignal(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> {
    const parsed = command ?? parseStandardSignalCommand(signal) ?? undefined;
    if (parsed === undefined) return rejectUnreadableSignal(signal);
    if (parsed.action === 'execute-snapshot') {
      if (parsed.type !== 'INCREMENTAL') {
        throw new ConnectDataError('MongoDB signal snapshots support type=INCREMENTAL');
      }
      if (this.options.signalDataCollection === null) {
        throw new ConnectDataError('MongoDB incremental snapshots require signal.data.collection');
      }
      if (parsed.surrogateKey !== null) throw new ConnectDataError('MongoDB incremental snapshots do not support surrogate-key');
      const collections = await this.expandSnapshotCollections(parsed.dataCollections);
      if (collections.length === 0) {
        throw new ConnectDataError('The incremental snapshot signal did not match any captured MongoDB collections');
      }
      this.incrementalContext.addDataCollectionNamesToSnapshot(
        signal.id,
        collections,
        parsed.additionalConditions,
      );
      this.startPendingIncrementalSnapshot();
      return;
    }
    if (parsed.action === 'stop-snapshot') {
      for (const pattern of parsed.dataCollections ?? []) compileSnapshotPattern(pattern);
      this.incrementalContext.requestSnapshotStop(parsed.dataCollections, (pattern, identifier) =>
        compileSnapshotPattern(pattern).test(identifier));
      return;
    }
    if (parsed.action === 'pause-snapshot') {
      this.incrementalContext.pauseSnapshot();
      return;
    }
    if (parsed.action === 'resume-snapshot') {
      this.incrementalContext.resumeSnapshot();
      this.startPendingIncrementalSnapshot();
      return;
    }
    if (parsed.action === 'snapshot-window-open' || parsed.action === 'snapshot-window-close') {
      await this.processSnapshotWindowSignal(signal.id, parsed.action);
    }
  }

  private serializeSignalOperation(operation: () => Promise<void>): Promise<void> {
    const current = this.signalOperations.then(operation);
    this.signalOperations = current.then(() => undefined, () => undefined);
    return current;
  }

  private async pollNextBatch(): Promise<readonly SourceRecord[] | null> {
    const signal = this.signal ?? this.context!.signal;
    const snapshotBatch = await this.snapshotBatches.take(signal);
    if (snapshotBatch !== null) return snapshotBatch;
    return this.changeBatches.take(signal);
  }

  private async captureMongoPosition(): Promise<MongoPosition> {
    const client = this.client;
    if (client === null) throw new ConnectDataError('MongoDB source task is not connected');
    const stream = this.openChangeStream(this.changeStreamOptions());
    try {
      const handler = new MongoSplitEventHandler();
      let event = await stream.tryNext();
      if (event !== null) {
        let complete = handler.handle(event);
        while (complete === null) {
          const fragment = await stream.tryNext();
          if (fragment === null) {
            throw new ConnectDataError('MongoDB change stream ended before all event fragments arrived');
          }
          complete = handler.handle(fragment);
        }
        event = complete;
      }
      const resumeToken = event?._id ?? stream.resumeToken ?? null;
      const timestamp = event?.clusterTime ?? await this.operationTimeFromHello();
      const position = timestampParts(timestamp);
      return Object.freeze({
        ...position,
        resumeToken: isDocument(resumeToken) ? resumeToken : null,
      });
    } finally {
      await stream.close().catch(() => undefined);
    }
  }

  private async captureOperationTime(): Promise<MongoPosition> {
    const timestamp = await this.operationTimeFromHello();
    return { ...timestampParts(timestamp), resumeToken: null };
  }

  private async operationTimeFromHello(): Promise<Timestamp> {
    const response = await this.client!.db('admin').command({ hello: 1 });
    if (!(response.operationTime instanceof optionalMongodb.Timestamp)) {
      throw new ConnectDataError('MongoDB did not return an operationTime for the change-stream start position');
    }
    return response.operationTime;
  }

  private async runInitialSnapshot(position: MongoPosition): Promise<void> {
    const signal = this.signal!;
    let pending: PendingSnapshotRecord | null = null;
    let batch: SourceRecord[] = [];

    for (const collection of await this.listSnapshotCollections()) {
      if (signal.aborted) return;
      const collectionFilter = this.options.snapshotCollectionFilterOverrides[collection.database + '.' + collection.name] ?? {};
      const cursor = this.client!.db(collection.database)
        .collection(collection.name)
        .find(collectionFilter, { raw: true, batchSize: this.options.snapshotFetchSize, signal });
      try {
        for await (const document of cursor) {
          if (signal.aborted) return;
          if (pending !== null) {
            batch.push(this.snapshotRecord(pending.collection, pending.document, position, 'true'));
            pending = null;
            if (batch.length >= this.options.snapshotFetchSize) {
              await this.pushSnapshotBatch(batch, signal);
              batch = [];
            }
          }
          pending = { collection, document: decodeRawDocument(document) };
        }
      } finally {
        await cursor.close().catch(() => undefined);
      }
    }

    if (batch.length > 0) await this.pushSnapshotBatch(batch, signal);
    if (signal.aborted) return;
    if (pending !== null) {
      await this.pushSnapshotBatch(
        [this.snapshotRecord(pending.collection, pending.document, position, 'last')],
        signal,
      );
    }
    if (!this.options.snapshotter.shouldStream()) {
      this.changeBatches.finish();
      this.finish();
      await this.closeClient();
      return;
    }
    this.beginStreaming(position);
    this.consumeChanges();
    this.startPendingIncrementalSnapshot();
  }

  private startInitialSnapshot(position: MongoPosition): void {
    this.snapshotRun = this.runInitialSnapshot(position).catch((error: unknown) => {
      if (!this.signal?.aborted) this.fail(asError(error));
    }).finally(() => this.snapshotBatches.finish());
  }

  private async listSnapshotCollections(): Promise<readonly SnapshotCollection[]> {
    const client = this.client!;
    const result = await client.db('admin').admin().listDatabases({ nameOnly: true });
    const databases = result.databases
      .map((database) => String(database.name ?? ''))
      .filter((name) => name.length > 0 && !SYSTEM_DATABASES.has(name.toLowerCase()) && this.includesDatabase(name))
      .sort();
    const collections: SnapshotCollection[] = [];
    for (const databaseName of databases) {
      if (this.signal?.aborted) break;
      const listed = await client.db(databaseName).listCollections({}, { nameOnly: true }).toArray();
      for (const collection of listed) {
        const name = collection.name;
        if (collection.type !== 'collection' || name.startsWith('system.')) continue;
        if (this.isSignalCollection({ database: databaseName, collection: name })) continue;
        if (!this.includesCollection(databaseName, name)) continue;
        collections.push(Object.freeze({ database: databaseName, name }));
      }
    }
    return Object.freeze(collections);
  }

  private async pushSnapshotBatch(batch: readonly SourceRecord[], signal: AbortSignal): Promise<void> {
    const pushed = await this.snapshotBatches.push(batch, signal);
    if (!pushed && !signal.aborted) {
      throw new ConnectDataError('MongoDB initial snapshot queue closed before all records were delivered');
    }
  }

  private beginStreaming(position: MongoPosition): void {
    this.currentPosition = position;
    this.resumePosition = position;
    this.streaming = true;
    this.abortListener = () => {
      void this.closeChangeStream();
      this.finish();
    };
    this.signal!.addEventListener('abort', this.abortListener, { once: true });
    if (this.signal!.aborted) this.abortListener();
  }

  private async endStreaming(): Promise<void> {
    this.streaming = false;
    if (this.abortListener !== null) {
      this.signal?.removeEventListener('abort', this.abortListener);
      this.abortListener = null;
    }
    await this.closeChangeStream();
  }

  private async closeChangeStream(): Promise<void> {
    const stream = this.changeStream;
    this.changeStream = null;
    await stream?.close().catch(() => undefined);
  }

  /** Opens the change stream when necessary, and handles its next event or moves the resume position when there is none. */
  private async readNextChange(): Promise<void> {
    const signal = this.signal!;
    if (signal.aborted) return;
    const position = this.resumePosition!;
    const stream = this.changeStream ??= this.openChangeStream({
      ...this.changeStreamOptions(),
      ...(position.resumeToken === null
        ? { startAtOperationTime: new optionalMongodb.Timestamp({ t: position.sec, i: position.ord }) }
        : { startAfter: position.resumeToken }),
    });
    const event = await stream.tryNext();
    if (event !== null && event.operationType !== 'invalidate') {
      const complete = this.splitEventHandler.handle(event);
      if (complete !== null) await this.handleChange(complete);
    }
    const resumeToken = event?.operationType === 'invalidate' ? event._id : stream.resumeToken;
    if (isDocument(resumeToken)) this.resumePosition = { ...position, resumeToken };
    if (event?.operationType === 'invalidate' || (event === null && stream.closed && !signal.aborted)) {
      // The server ends the cursor when the watched collection or database is dropped or renamed.
      await this.closeChangeStream();
      await waitFor(this.options.reconnect.initialDelayMs, signal);
    }
  }

  private consumeChanges(): void {
    const signal = this.signal!;
    this.streamRun = (async () => {
      let retries = 0;
      while (!signal.aborted) {
        try {
          await this.readNextChange();
          retries = 0;
        } catch (error) {
          if (signal.aborted) return;
          await this.closeChangeStream();
          await this.waitBeforeRetry('change stream', error, retries++, signal);
        }
      }
    })().catch((error: unknown) => {
      if (!signal.aborted) this.fail(asError(error));
    });
  }

  private async waitBeforeRetry(operation: string, error: unknown, retries: number, signal: AbortSignal): Promise<void> {
    const { initialDelayMs, maxDelayMs, maxRetries } = this.options.reconnect;
    if (!isTransientMongoError(error) || retries >= maxRetries) throw error;
    const delay = Math.min(initialDelayMs * 2 ** Math.min(retries, 30), maxDelayMs);
    process.emitWarning(`MongoDB ${operation} stopped with a transient error (${asError(error).message}); retrying in ${delay} ms`);
    await waitFor(delay, signal);
  }

  private startPendingIncrementalSnapshot(): void {
    if (this.incrementalSnapshotRun !== null || !this.incrementalContext.snapshotRunning ||
      this.signal === null || this.signal.aborted || !this.streaming) return;
    let tracked: Promise<void>;
    tracked = this.runIncrementalSnapshot().catch((error: unknown) => {
      if (!this.signal?.aborted) this.fail(asError(error));
    }).finally(() => {
      if (this.incrementalSnapshotRun === tracked) this.incrementalSnapshotRun = null;
      if (!this.signal?.aborted && this.incrementalContext.snapshotRunning && !this.incrementalContext.snapshotPaused) {
        this.startPendingIncrementalSnapshot();
      }
    });
    this.incrementalSnapshotRun = tracked;
  }

  private async runIncrementalSnapshot(): Promise<void> {
    const signal = this.signal!;
    let retries = 0;
    while (!signal.aborted && this.incrementalContext.snapshotRunning) {
      this.applySnapshotStopRequests();
      while (this.incrementalContext.snapshotPaused && !signal.aborted && this.incrementalContext.snapshotRunning) {
        await waitFor(100, signal);
        this.applySnapshotStopRequests();
      }
      if (signal.aborted) return;
      const current = this.incrementalContext.currentDataCollection;
      if (current === null) break;
      try {
        await this.readIncrementalSnapshotChunk(current, signal);
        retries = 0;
      } catch (error) {
        if (signal.aborted) return;
        await this.serializeSignalOperation(async () => {
          this.incrementalContext.revertChunk();
          this.clearIncrementalWindow();
        });
        if (isTransientMongoError(error)) {
          await this.waitBeforeRetry('incremental snapshot', error, retries++, signal);
          continue;
        }
        if (!this.incrementalContext.beforeFirstRow) throw error;
        warnSkippedSnapshot(current.identifier, error);
        this.completeCurrentCollection();
      }
    }
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
  }

  private async readIncrementalSnapshotChunk(
    current: NonNullable<IncrementalSnapshotContext<string>['currentDataCollection']>,
    signal: AbortSignal,
  ): Promise<void> {
    const collectionId = parseCollectionIdentifier(current.identifier);
    const collection = this.client!.db(collectionId.database).collection(collectionId.collection);
    const condition = parseMongoFilter(current.additionalCondition);
    const chunkId = this.incrementalContext.startNewChunk();
    this.clearIncrementalWindow();
    this.incrementalWindowCollection = current.identifier;
    await this.emitSnapshotWatermark(chunkId + '-open', 'snapshot-window-open', signal);

    if (this.incrementalContext.maximumKey === null) {
      const maximum = await collection.find(condition, { raw: true, signal }).sort({ _id: -1 }).limit(1).next();
      if (maximum === null) {
        await this.emitSnapshotWatermark(chunkId + '-close', 'snapshot-window-close', signal);
        this.completeCurrentCollection();
        return;
      }
      const key: unknown = decodeRawDocument(maximum)._id;
      this.incrementalContext.setMaximumKey([key]);
      this.incrementalContext.setTotalRows(await this.resolveIncrementalSnapshotTotalRows(collection, condition, key));
    }

    const maximumKey = this.incrementalContext.maximumKey?.[0];
    const chunkStart = this.incrementalContext.chunkEnd?.[0];
    const predicate = buildMongoChunkPredicate(condition, chunkStart, maximumKey);
    const documents = (await collection.find(predicate, { raw: true, signal })
      .sort({ _id: 1 })
      .limit(this.options.incrementalSnapshotChunkSize)
      .toArray()).map(decodeRawDocument);
    for (const document of documents) {
      const key = serializeMongoKey(document._id);
      if (!this.incrementalChangedKeys.has(key)) this.incrementalWindow.set(key, document);
    }
    const lastKey = documents.at(-1)?._id;
    if (lastKey !== undefined) this.incrementalContext.nextChunkPosition([lastKey]);

    await this.emitSnapshotWatermark(chunkId + '-close', 'snapshot-window-close', signal);
    if (documents.length < this.options.incrementalSnapshotChunkSize) this.completeCurrentCollection();
  }

  private clearIncrementalWindow(): void {
    this.incrementalWindow.clear();
    this.incrementalChangedKeys.clear();
    this.incrementalWindowCollection = null;
  }

  private async resolveIncrementalSnapshotTotalRows(
    collection: ReturnType<ReturnType<MongoClient['db']>['collection']>,
    condition: Document,
    maximumKey: unknown,
  ): Promise<number | null> {
    try {
      if (Object.keys(condition).length === 0) {
        const estimate = await collection.estimatedDocumentCount();
        if (Number.isSafeInteger(estimate) && estimate > 0) return estimate;
      }
      const count = await collection.countDocuments(buildMongoChunkPredicate(condition, undefined, maximumKey));
      return Number.isSafeInteger(count) && count >= 0 ? count : null;
    } catch {
      return null;
    }
  }

  private async emitSnapshotWatermark(
    id: string,
    type: 'snapshot-window-open' | 'snapshot-window-close',
    signal: AbortSignal,
  ): Promise<void> {
    if (signal.aborted) return;
    const target = this.options.signalDataCollection;
    if (target === null) throw new ConnectDataError('MongoDB incremental snapshots require signal.data.collection');
    const signalCollection = this.client!.db(target.database).collection<Document & { _id: string }>(target.collection);
    if (type === 'snapshot-window-close' && this.options.incrementalSnapshotWatermarkingStrategy === 'insert_delete') {
      const openId = id.slice(0, -'-close'.length) + '-open';
      const acknowledged = this.waitForWatermark(id, signal);
      await signalCollection.deleteOne({ _id: openId });
      await acknowledged;
      return;
    }
    const acknowledged = this.waitForWatermark(id, signal);
    await signalCollection.insertOne({ _id: id, type, payload: '' });
    await acknowledged;
  }

  private waitForWatermark(id: string, signal: AbortSignal): Promise<void> {
    return new Promise<void>((resolve) => {
      let settled = false;
      const complete = (): void => {
        if (settled) return;
        settled = true;
        signal.removeEventListener('abort', complete);
        this.watermarkWaiters.delete(id);
        resolve();
      };
      this.watermarkWaiters.set(id, complete);
      signal.addEventListener('abort', complete, { once: true });
      if (signal.aborted) complete();
    });
  }

  private async processSnapshotWindowSignal(id: string, type: 'snapshot-window-open' | 'snapshot-window-close'): Promise<void> {
    if (type === 'snapshot-window-open') {
      this.incrementalContext.openWindow(id);
      this.watermarkWaiters.get(id)?.();
      return;
    }
    if (!this.incrementalContext.closeWindow(id)) {
      this.watermarkWaiters.get(id)?.();
      return;
    }

    const collectionId = this.incrementalWindowCollection;
    const position = this.currentPosition;
    if (collectionId === null || position === null) {
      this.watermarkWaiters.get(id)?.();
      return;
    }

    const parsedCollection = parseCollectionIdentifier(collectionId);
    const snapshotCollection = Object.freeze({ database: parsedCollection.database, name: parsedCollection.collection });
    let records: SourceRecord[] = [];
    for (const document of this.incrementalWindow.values()) {
      this.incrementalContext.sendEvent([document._id]);
      records.push(this.snapshotRecord(snapshotCollection, document, position, 'incremental'));
      if (records.length >= this.options.snapshotFetchSize) {
        await this.pushIncrementalRecords(records);
        records = [];
      }
    }
    if (records.length > 0) await this.pushIncrementalRecords(records);

    this.clearIncrementalWindow();
    this.watermarkWaiters.get(id)?.();
  }

  private async pushIncrementalRecords(records: readonly SourceRecord[]): Promise<void> {
    const pushed = await this.changeBatches.push(records, this.signal!);
    if (!pushed && !this.signal?.aborted) {
      throw new ConnectDataError('MongoDB incremental snapshot queue closed before all records were delivered');
    }
  }

  private async handleSignalCollectionEvent(document: Document): Promise<void> {
    const type = typeof document.type === 'string' ? document.type : null;
    const id = String(document.id ?? document._id ?? '');
    if (type === 'snapshot-window-open' || type === 'snapshot-window-close') {
      await this.serializeSignalOperation(() => this.processSnapshotWindowSignal(id, type));
      return;
    }
    if (type === null || id.length === 0) return;
    const rawData = document.data ?? document.payload;
    const data = typeof rawData === 'string' ? rawData : stringifyMongo(rawData ?? {}, 'relaxed');
    const signal: DebeziumSignal = Object.freeze({ id, type, data });
    try {
      const command = parseStandardSignalCommand(signal);
      if (command === null) rejectUnreadableSignal(signal);
      else await this.handleSignal(signal, command);
    } catch (error) {
      if (this.signal!.aborted || isTransientMongoError(error)) throw error;
      warnIgnoredSignal(signal, error);
    }
  }

  private async expandSnapshotCollections(patterns: readonly string[]): Promise<readonly string[]> {
    const signal = this.signal!;
    let available: Awaited<ReturnType<MongoSourceTask['listSnapshotCollections']>> | null = null;
    for (let retries = 0; available === null; retries++) {
      try {
        available = await this.listSnapshotCollections();
      } catch (error) {
        signal.throwIfAborted();
        await this.waitBeforeRetry('incremental snapshot signal', error, retries, signal);
        signal.throwIfAborted();
      }
    }
    const result = new Set<string>();
    for (const pattern of patterns) {
      const compiled = compileSnapshotPattern(pattern);
      for (const collection of available) {
        const identifier = collection.database + '.' + collection.name;
        if (compiled.test(identifier)) result.add(identifier);
      }
    }
    return Object.freeze([...result]);
  }

  private applySnapshotStopRequests(): void {
    this.incrementalContext.applySnapshotStops();
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
  }

  private completeCurrentCollection(): void {
    this.incrementalContext.nextDataCollection();
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
  }

  private isSignalCollection(namespace: CollectionNamespace): boolean {
    const target = this.options.signalDataCollection;
    return target !== null && target.database === namespace.database && target.collection === namespace.collection;
  }

  private async handleChange(event: MongoChangeEvent): Promise<void> {
    const position = event.clusterTime === undefined ? null : timestampParts(event.clusterTime);
    if (position !== null) this.currentPosition = { ...position, resumeToken: event._id };
    const operation = operationCode(event.operationType);
    const namespace = namespaceOf(event.ns);
    if (namespace === null) return;
    if (this.isSignalCollection(namespace)) {
      if (event.fullDocument !== undefined && event.fullDocument !== null) {
        await this.handleSignalCollectionEvent(event.fullDocument);
      } else if (operation === 'd') {
        const deletedId = event.documentKey?._id;
        if (typeof deletedId === 'string' && deletedId.endsWith('-open')) {
          const closeId = deletedId.slice(0, -'-open'.length) + '-close';
          await this.serializeSignalOperation(() => this.processSnapshotWindowSignal(closeId, 'snapshot-window-close'));
        }
      }
      return;
    }
    if (operation === null ||
      (this.options.cursorPipelineOrder !== 'user_only' &&
        (!this.includesCollection(namespace.database, namespace.collection) || this.options.skippedOperations.includes(operation)))) return;
    if (this.incrementalContext.deduplicationNeeded) {
      if (namespace.database + '.' + namespace.collection === this.incrementalWindowCollection) {
        const key = event.documentKey?._id;
        if (key !== undefined) {
          const serialized = serializeMongoKey(key);
          this.incrementalChangedKeys.add(serialized);
          this.incrementalWindow.delete(serialized);
        }
      }
    }
    await this.pushChangeEvent(event, namespace, operation);
  }

  private async pushChangeEvent(
    event: MongoChangeEvent,
    namespace: CollectionNamespace,
    operation: 'c' | 'u' | 'd',
  ): Promise<void> {
    const record = this.changeRecord(event, namespace, operation);
    const records = [record];
    if (operation === 'd' && this.options.tombstonesOnDelete) {
      records.push(new SourceRecord({
        sourcePartition: record.sourcePartition,
        sourceOffset: record.sourceOffset,
        topic: record.topic,
        keySchema: record.keySchema,
        key: record.key,
        valueSchema: null,
        value: null,
        timestamp: record.timestamp,
      }));
    }
    const pushed = await this.changeBatches.push(records, this.signal!);
    if (!pushed && !this.signal?.aborted) {
      throw new ConnectDataError('MongoDB source cannot keep up; maxBufferedBatches=' + this.options.maxBufferedBatches + ' was reached');
    }
  }

  private snapshotRecord(
    collection: SnapshotCollection,
    document: Document,
    position: MongoPosition,
    marker: 'true' | 'last' | 'incremental',
  ): SourceRecord {
    const namespace = { database: collection.database, collection: collection.name };
    const topic = this.topic(namespace);
    const valueSchema = mongoEnvelopeSchema(topic);
    const timestamp = Date.now();
    const source = mongoSourceStruct(this.options, namespace, position, timestamp, marker, null);
    const key = mongoKey(document._id, topic);
    const filteredDocument = this.options.fieldSelector.transformDocument(
      namespace.database + '.' + namespace.collection,
      document,
    );
    const envelope = new Struct(valueSchema)
      .put('before', null)
      .put('after', stringifyMongo(filteredDocument, this.options.jsonSerializationMode))
      .put('updateDescription', null)
      .put('source', source)
      .put('op', 'r')
      .put('ts_ms', BigInt(timestamp))
      .put('ts_us', BigInt(timestamp) * 1_000n)
      .put('ts_ns', BigInt(timestamp) * 1_000_000n)
      .put('transaction', null);
    const sourceOffset: SourceOffset = Object.freeze({
      sec: position.sec,
      ord: position.ord,
      ...(position.resumeToken === null ? {} : { resume_token: encodeToken(position.resumeToken) }),
      ...(marker === 'true' ? { initsync: true } : {}),
      ...(this.incrementalContext.snapshotRunning ? this.incrementalContext.store({}) : {}),
    });
    const collectionId = mongoDataCollectionId(namespace.database, namespace.collection);
    return augmentSourceRecordKey(new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset,
      topic,
      keySchema: mongoKeySchema(topic),
      key,
      valueSchema,
      value: envelope.validate(),
      timestamp,
    }), this.options.topicNamingStrategy, collectionId);
  }

  private changeRecord(
    event: MongoChangeEvent,
    namespace: CollectionNamespace,
    operation: 'c' | 'u' | 'd',
  ): SourceRecord {
    const topic = this.topic(namespace);
    const keyValue = event.documentKey?._id;
    if (keyValue === undefined) {
      throw new ConnectDataError('MongoDB change event is missing documentKey._id');
    }
    const position = event.clusterTime === undefined ? null : timestampParts(event.clusterTime);
    if (position === null) throw new ConnectDataError('MongoDB change event is missing clusterTime');
    const token = event._id;
    const source = mongoSourceStruct(
      this.options,
      namespace,
      { ...position, resumeToken: token },
      position.sec * 1_000,
      undefined,
      event,
    );
    const valueSchema = mongoEnvelopeSchema(topic);
    const namespaceName = namespace.database + '.' + namespace.collection;
    const beforeDocument = operation === 'u' || operation === 'd'
      ? event.fullDocumentBeforeChange ?? null
      : null;
    const afterDocument = operation === 'c' || operation === 'u'
      ? event.fullDocument ?? null
      : null;
    const before = beforeDocument === null
      ? null
      : this.options.fieldSelector.transformDocument(namespaceName, beforeDocument);
    const after = afterDocument === null
      ? null
      : this.options.fieldSelector.transformDocument(namespaceName, afterDocument);
    const updated = updateDescriptionStruct(
      event.updateDescription,
      this.options.jsonSerializationMode,
      this.options.fieldSelector,
      namespaceName,
    );
    const timestamp = Date.now();
    const value = new Struct(valueSchema)
      .put('before', before === null ? null : stringifyMongo(before, this.options.jsonSerializationMode))
      .put('after', after === null ? null : stringifyMongo(after, this.options.jsonSerializationMode))
      .put('updateDescription', updated)
      .put('source', source)
      .put('op', operation)
      .put('ts_ms', BigInt(timestamp))
      .put('ts_us', BigInt(timestamp) * 1_000n)
      .put('ts_ns', BigInt(timestamp) * 1_000_000n)
      .put('transaction', null)
      .validate();
    const sourceOffset = this.incrementalContext.snapshotRunning
      ? this.incrementalContext.store(offsetFromChange(event, position)) as SourceOffset
      : offsetFromChange(event, position);
    const collectionId = mongoDataCollectionId(namespace.database, namespace.collection);
    return augmentSourceRecordKey(new SourceRecord({
      sourcePartition: this.partition,
      sourceOffset,
      topic,
      keySchema: mongoKeySchema(topic),
      key: mongoKey(keyValue, topic),
      valueSchema,
      value,
      timestamp,
    }), this.options.topicNamingStrategy, collectionId);
  }

  private changeStreamOptions(): BSONSerializeOptions & {
    readonly fullDocument: 'off' | 'updateLookup' | 'whenAvailable' | 'required';
    readonly maxAwaitTimeMS: number;
    readonly fullDocumentBeforeChange?: 'whenAvailable' | 'required';
  } {
    const fullDocument = this.options.postImageMode === 'off'
      ? 'off'
      : this.options.postImageMode === 'lookup'
        ? 'updateLookup'
        : this.options.postImageMode === 'post_image'
          ? 'whenAvailable'
          : 'required';
    const fullDocumentBeforeChange = this.options.preImageMode === 'off'
      ? undefined
      : this.options.preImageMode === 'when_available' ? 'whenAvailable' : 'required';
    return {
      ...LOSSLESS_BSON,
      enableUtf8Validation: false,
      fullDocument,
      maxAwaitTimeMS: this.options.maxAwaitTimeMs,
      ...(fullDocumentBeforeChange === undefined ? {} : { fullDocumentBeforeChange }),
    };
  }

  private openChangeStream(options: BSONSerializeOptions & {
    readonly fullDocument: 'off' | 'updateLookup' | 'whenAvailable' | 'required';
    readonly maxAwaitTimeMS: number;
    readonly fullDocumentBeforeChange?: 'whenAvailable' | 'required';
    readonly startAtOperationTime?: Timestamp;
    readonly startAfter?: Document;
  }): ChangeStream<Document, MongoChangeEvent> {
    const client = this.client;
    if (client === null) throw new ConnectDataError('MongoDB source task is not connected');
    const pipeline = this.changeStreamPipeline();
    if (this.options.captureScope === 'database') {
      const signalCollection = this.options.signalDataCollection;
      if (signalCollection !== null && signalCollection.database !== this.options.captureDatabase) {
        return client.watch<Document, MongoChangeEvent>(pipeline, options);
      }
      return client.db(this.options.captureDatabase!).watch<Document, MongoChangeEvent>(pipeline, options);
    }
    if (this.options.captureScope === 'collection') {
      const signalCollection = this.options.signalDataCollection;
      if (signalCollection !== null) {
        return signalCollection.database === this.options.captureDatabase
          ? client.db(this.options.captureDatabase!).watch<Document, MongoChangeEvent>(pipeline, options)
          : client.watch<Document, MongoChangeEvent>(pipeline, options);
      }
      return client.db(this.options.captureDatabase!)
        .collection(this.options.captureCollection!)
        .watch<Document, MongoChangeEvent>(pipeline, options);
    }
    return client.watch<Document, MongoChangeEvent>(pipeline, options);
  }

  private changeStreamPipeline(): Document[] {
    const userPipeline = [...this.options.cursorPipeline];
    const orderedPipeline = this.options.cursorPipelineOrder === 'user_only'
      ? userPipeline
      : this.options.cursorPipelineOrder === 'user_first'
        ? [...userPipeline, ...this.internalChangeStreamPipeline()]
        : [...this.internalChangeStreamPipeline(), ...userPipeline];
    const sizePipeline: Document[] = this.options.cursorOversizeHandlingMode === 'skip'
      ? [{
        $match: {
          $expr: {
            $and: [
              { $lte: [{ $bsonSize: '$fullDocument' }, this.options.cursorOversizeSkipThreshold] },
              { $lte: [{ $bsonSize: '$fullDocumentBeforeChange' }, this.options.cursorOversizeSkipThreshold] },
            ],
          },
        },
      }]
      : [];
    const splitPipeline: Document[] = this.options.cursorOversizeHandlingMode === 'split'
      ? [{ $changeStreamSplitLargeEvent: {} }]
      : [];
    return [...sizePipeline, ...orderedPipeline, ...splitPipeline];
  }

  private internalChangeStreamPipeline(): Document[] {
    const conditions: Document[] = [];
    if (this.options.captureDatabase !== null) conditions.push({ 'ns.db': this.options.captureDatabase });
    if (this.options.captureCollection !== null) conditions.push({ 'ns.coll': this.options.captureCollection });
    if (this.options.databaseInclude !== null) {
      conditions.push(nameFilterCondition('ns.db', this.options.databaseInclude, true));
    }
    if (this.options.databaseExclude !== null) {
      conditions.push(nameFilterCondition('ns.db', this.options.databaseExclude, false));
    }
    const collectionNamespaceExpression = { $concat: ['$ns.db', '.', '$ns.coll'] };
    if (this.options.collectionInclude !== null) {
      conditions.push(collectionNameFilterCondition(collectionNamespaceExpression, this.options.collectionInclude, true));
    }
    if (this.options.collectionExclude !== null) {
      conditions.push(collectionNameFilterCondition(collectionNamespaceExpression, this.options.collectionExclude, false));
    }
    const skippedOperations = new Set(this.options.skippedOperations);
    conditions.push({
      operationType: {
        $in: [
          ...(skippedOperations.has('c') ? [] : ['insert']),
          ...(skippedOperations.has('u') ? [] : ['update', 'replace']),
          ...(skippedOperations.has('d') ? [] : ['delete']),
        ],
      },
    });
    const signalCollection = this.options.signalDataCollection;
    return [{
      $match: {
        $or: [
          { operationType: 'invalidate' },
          { $and: conditions },
          ...(signalCollection === null
            ? []
            : [{ 'ns.db': signalCollection.database, 'ns.coll': signalCollection.collection }]),
        ],
      },
    }];
  }

  private includesDatabase(database: string): boolean {
    if (this.options.captureDatabase !== null && database !== this.options.captureDatabase) return false;
    if (this.options.databaseInclude !== null && !matchesNameFilter(this.options.databaseInclude, database)) return false;
    return this.options.databaseExclude === null || !matchesNameFilter(this.options.databaseExclude, database);
  }

  private includesCollection(database: string, collection: string): boolean {
    if (!this.includesDatabase(database)) return false;
    if (this.options.captureCollection !== null && collection !== this.options.captureCollection) return false;
    const name = database + '.' + collection;
    if (this.options.collectionInclude !== null && !matchesNameFilter(this.options.collectionInclude, name)) return false;
    return this.options.collectionExclude === null || !matchesNameFilter(this.options.collectionExclude, name);
  }

  private topic(namespace: CollectionNamespace): string {
    return this.options.topicNamingStrategy.dataChangeTopic(
      mongoDataCollectionId(namespace.database, namespace.collection),
    );
  }

  private fail(error: Error): void {
    if (this.finished) return;
    this.finished = true;
    this.shutdown.abort(error);
    this.snapshotBatches.fail(error);
    this.changeBatches.fail(error);
    this.context?.raiseError(error);
    void this.changeStream?.close().catch(() => undefined);
    void this.closeClient();
  }

  private finish(): void {
    if (this.finished) return;
    this.finished = true;
    this.snapshotBatches.finish();
    this.changeBatches.finish();
  }

  private async closeClient(): Promise<void> {
    const client = this.client;
    this.client = null;
    if (client !== null) await client.close().catch(() => undefined);
  }
}

class MongoSplitEventHandler {
  private readonly fragments: MongoChangeEvent[] = [];

  handle(event: MongoChangeEvent): MongoChangeEvent | null {
    const split = event.splitEvent;
    if (split == null) {
      if (this.fragments.length > 0) throw new ConnectDataError('MongoDB change stream is missing an event fragment');
      return event;
    }
    const fragment = Number(split.fragment);
    const total = Number(split.of);
    if (!Number.isSafeInteger(fragment) || !Number.isSafeInteger(total) || fragment < 1 || total < 1 || fragment > total) {
      throw new ConnectDataError('MongoDB change stream returned invalid split-event metadata');
    }
    const expectedFragment = this.fragments.length + 1;
    const expectedTotal = this.fragments[0]?.splitEvent?.of;
    if (fragment !== expectedFragment || (expectedTotal !== undefined && total !== Number(expectedTotal))) {
      throw new ConnectDataError('MongoDB change stream returned a missing or out-of-order event fragment');
    }
    this.fragments.push(event);
    if (fragment < total) return null;
    const complete = this.fragments.splice(0);
    return mergeMongoSplitEventFragments(complete);
  }
}

function mergeMongoSplitEventFragments(fragments: readonly MongoChangeEvent[]): MongoChangeEvent {
  const merged: Document = {};
  for (const fragment of fragments) {
    for (const [name, value] of Object.entries(fragment)) {
      if (name === '_id' || name === 'splitEvent' || value === null || value === undefined || Object.hasOwn(merged, name)) continue;
      merged[name] = value;
    }
  }
  const last = fragments.at(-1);
  if (last === undefined) throw new ConnectDataError('MongoDB change stream returned an empty split event');
  merged._id = last._id;
  return merged as MongoChangeEvent;
}

class MongoBatchQueue {
  private readonly queue: (readonly SourceRecord[])[] = [];
  private readonly readers = new Set<() => void>();
  private readonly writers = new Set<() => void>();
  private closed = false;
  private failure: Error | null = null;

  constructor(private readonly maxSize: number) {}

  async push(batch: readonly SourceRecord[], signal: AbortSignal): Promise<boolean> {
    while (true) {
      if (signal.aborted || this.closed || this.failure !== null) return false;
      if (this.queue.length < this.maxSize) {
        this.queue.push(Object.freeze([...batch]));
        this.notify();
        return true;
      }
      await this.wait(this.writers, signal);
    }
  }

  async take(signal: AbortSignal): Promise<readonly SourceRecord[] | null> {
    while (true) {
      if (signal.aborted) return null;
      if (this.failure !== null) throw this.failure;
      const batch = this.queue.shift();
      if (batch !== undefined) {
        this.notify();
        return batch;
      }
      if (this.closed) return null;
      await this.wait(this.readers, signal);
    }
  }

  finish(): void {
    this.closed = true;
    this.notify();
  }

  fail(error: Error): void {
    this.failure = error;
    this.notify();
  }

  private async wait(waiters: Set<() => void>, signal: AbortSignal): Promise<void> {
    await new Promise<void>((resolve) => {
      const wake = () => {
        signal.removeEventListener('abort', wake);
        waiters.delete(wake);
        resolve();
      };
      waiters.add(wake);
      signal.addEventListener('abort', wake, { once: true });
    });
  }

  private notify(): void {
    for (const reader of this.readers) reader();
    for (const writer of this.writers) writer();
  }
}

function normalizeOptions(options: MongoDbSourceConnectorOptions): NormalizedMongoOptions {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new ConnectDataError('MongoDB connector options must be an object');
  }
  if (typeof options.connectionString !== 'string' || options.connectionString.trim().length === 0) {
    throw new ConnectDataError('connectionString must be a non-empty MongoDB connection string');
  }
  if (typeof options.topicPrefix !== 'string' || options.topicPrefix.trim().length === 0) {
    throw new ConnectDataError('topicPrefix must be a non-empty string');
  }
  if ((options.databaseIncludeList?.length ?? 0) > 0 && (options.databaseExcludeList?.length ?? 0) > 0) {
    throw new ConnectDataError('databaseIncludeList and databaseExcludeList are mutually exclusive');
  }
  if ((options.collectionIncludeList?.length ?? 0) > 0 && (options.collectionExcludeList?.length ?? 0) > 0) {
    throw new ConnectDataError('collectionIncludeList and collectionExcludeList are mutually exclusive');
  }
  const captureScope = options.captureScope ?? 'deployment';
  if (!['deployment', 'database', 'collection'].includes(captureScope)) {
    throw new ConnectDataError('captureScope must be deployment, database, or collection');
  }
  if (options.captureTarget !== undefined && typeof options.captureTarget !== 'string') {
    throw new ConnectDataError('captureTarget must be a string');
  }
  let captureDatabase: string | null = null;
  let captureCollection: string | null = null;
  if (captureScope === 'database') {
    if (options.captureTarget === undefined || options.captureTarget.trim().length === 0) {
      throw new ConnectDataError('captureTarget must be a database name when captureScope is database');
    }
    captureDatabase = options.captureTarget;
  } else if (captureScope === 'collection') {
    const target = options.captureTarget ?? '';
    const separator = target.indexOf('.');
    if (target.slice(0, Math.max(separator, 0)).trim().length === 0 || target.slice(separator + 1).trim().length === 0) {
      throw new ConnectDataError('captureTarget must be <databaseName>.<collectionName> when captureScope is collection');
    }
    captureDatabase = target.slice(0, separator);
    captureCollection = target.slice(separator + 1);
  }
  const snapshotMode = options.snapshotMode ?? 'initial';
  if (!['initial', 'never', 'no_data', 'always', 'initial_only', 'when_needed', 'configuration_based', 'custom'].includes(snapshotMode)) {
    throw new ConnectDataError('snapshotMode must be initial, never, no_data, always, initial_only, when_needed, configuration_based, or custom');
  }
  const snapshotFetchSize = options.snapshotFetchSize ?? 1_000;
  const snapshotCollectionFilterOverrides = normalizeSnapshotCollectionFilterOverrides(options.snapshotCollectionFilterOverrides);
  const fieldSelector = MongoFieldSelector.create(options.fieldExcludeList, options.fieldRenames);
  const cursorPipelineOrder = (options.cursorPipelineOrder ?? 'internal_first').trim().toLowerCase() as NormalizedMongoOptions['cursorPipelineOrder'];
  if (!['internal_first', 'user_first', 'user_only'].includes(cursorPipelineOrder)) {
    throw new ConnectDataError('cursorPipelineOrder must be internal_first, user_first, or user_only');
  }
  const cursorPipeline = Object.freeze([...(options.cursorPipeline ?? [])].map((stage) => Object.freeze({ ...stage })));
  const filtersMatchMode = (options.filtersMatchMode ?? 'regex').trim().toLowerCase() as MongoFiltersMatchMode;
  if (filtersMatchMode !== 'regex' && filtersMatchMode !== 'literal') {
    throw new ConnectDataError('filtersMatchMode must be regex or literal');
  }
  const cursorOversizeHandlingMode = (options.cursorOversizeHandlingMode ?? 'fail').trim().toLowerCase() as MongoOversizeHandlingMode;
  const cursorOversizeSkipThreshold = options.cursorOversizeSkipThreshold ?? 0;
  if (!['fail', 'skip', 'split'].includes(cursorOversizeHandlingMode)) {
    throw new ConnectDataError('cursorOversizeHandlingMode must be fail, skip, or split');
  }
  if (!Number.isSafeInteger(cursorOversizeSkipThreshold) || cursorOversizeSkipThreshold < 0 ||
    cursorOversizeSkipThreshold > 2_147_483_647) {
    throw new ConnectDataError('cursorOversizeSkipThreshold must be an integer between 0 and 2147483647');
  }
  if (cursorOversizeHandlingMode === 'skip' && cursorOversizeSkipThreshold <= 0) {
    throw new ConnectDataError('cursorOversizeSkipThreshold must be positive when cursorOversizeHandlingMode is skip');
  }
  const skippedOperations = options.skippedOperations ?? ['t'];
  const allowedSkippedOperations = new Set<MongoSkippedOperation>(['r', 'c', 'u', 'd', 't']);
  if (!Array.isArray(skippedOperations) || skippedOperations.some((operation) => !allowedSkippedOperations.has(operation))) {
    throw new ConnectDataError('skippedOperations must contain only r, c, u, d, or t');
  }
  if (options.captureStartOperationTime !== undefined && typeof options.captureStartOperationTime !== 'bigint') {
    throw new ConnectDataError('captureStartOperationTime must be a bigint');
  }
  const incrementalSnapshotChunkSize = options.incrementalSnapshotChunkSize ?? 1_024;
  const maxBufferedBatches = options.maxBufferedBatches ?? 256;
  const maxAwaitTimeMs = options.maxAwaitTimeMs ?? 1_000;
  if (!Number.isSafeInteger(snapshotFetchSize) || snapshotFetchSize < 1) {
    throw new ConnectDataError('snapshotFetchSize must be a positive safe integer');
  }
  if (!Number.isSafeInteger(incrementalSnapshotChunkSize) || incrementalSnapshotChunkSize < 1) {
    throw new ConnectDataError('incrementalSnapshotChunkSize must be a positive safe integer');
  }
  if (!Number.isSafeInteger(maxBufferedBatches) || maxBufferedBatches < 1) {
    throw new ConnectDataError('maxBufferedBatches must be a positive safe integer');
  }
  if (!Number.isSafeInteger(maxAwaitTimeMs) || maxAwaitTimeMs < 0) {
    throw new ConnectDataError('maxAwaitTimeMs must be a non-negative safe integer');
  }
  const initialDelayMs = options.reconnect?.initialDelayMs ?? 1_000;
  const maxDelayMs = options.reconnect?.maxDelayMs ?? Math.max(30_000, initialDelayMs);
  const maxRetries = options.reconnect?.maxRetries ?? Number.POSITIVE_INFINITY;
  if (!Number.isSafeInteger(initialDelayMs) || initialDelayMs < 0 || !Number.isSafeInteger(maxDelayMs) ||
    maxDelayMs < initialDelayMs || maxDelayMs > 2_147_483_647) {
    throw new ConnectDataError('reconnect delays must satisfy 0 <= initialDelayMs <= maxDelayMs <= 2147483647');
  }
  if (maxRetries !== Number.POSITIVE_INFINITY && (!Number.isSafeInteger(maxRetries) || maxRetries < 0)) {
    throw new ConnectDataError('reconnect.maxRetries must be a non-negative safe integer');
  }
  const legacyFullDocumentBeforeChange = options.fullDocumentBeforeChange ?? 'off';
  if (!['off', 'whenAvailable', 'required'].includes(legacyFullDocumentBeforeChange)) {
    throw new ConnectDataError('fullDocumentBeforeChange must be off, whenAvailable, or required');
  }
  const postImageMode = options.postImageMode ?? 'lookup';
  if (!['off', 'lookup', 'post_image', 'post_image_required'].includes(postImageMode)) {
    throw new ConnectDataError('postImageMode must be off, lookup, post_image, or post_image_required');
  }
  const preImageMode = options.preImageMode ?? (legacyFullDocumentBeforeChange === 'whenAvailable'
    ? 'when_available'
    : legacyFullDocumentBeforeChange);
  if (!['off', 'when_available', 'required'].includes(preImageMode)) {
    throw new ConnectDataError('preImageMode must be off, when_available, or required');
  }
  const jsonSerializationMode = options.jsonSerializationMode ?? 'legacy';
  if (!['legacy', 'strict', 'extended', 'canonical', 'relaxed'].includes(jsonSerializationMode)) {
    throw new ConnectDataError('jsonSerializationMode must be legacy, strict, extended, canonical, or relaxed');
  }
  const incrementalSnapshotWatermarkingStrategy = options.incrementalSnapshotWatermarkingStrategy ?? 'insert_insert';
  if (incrementalSnapshotWatermarkingStrategy !== 'insert_insert' && incrementalSnapshotWatermarkingStrategy !== 'insert_delete') {
    throw new ConnectDataError('incrementalSnapshotWatermarkingStrategy must be insert_insert or insert_delete');
  }
  const signalDataCollection = parseMongoSignalCollection(options.signalDataCollection);
  return Object.freeze({
    connectionString: options.connectionString,
    topicPrefix: options.topicPrefix,
    topicNamingStrategy: options.topicNamingStrategy ?? new DefaultTopicNamingStrategy({ topicPrefix: options.topicPrefix }),
    clientOptions: Object.freeze({ ...(options.clientOptions ?? {}) }),
    databaseInclude: compileMongoNameFilter(options.databaseIncludeList, 'databaseIncludeList', filtersMatchMode),
    databaseExclude: compileMongoNameFilter(options.databaseExcludeList, 'databaseExcludeList', filtersMatchMode),
    collectionInclude: compileMongoNameFilter(options.collectionIncludeList, 'collectionIncludeList', filtersMatchMode),
    collectionExclude: compileMongoNameFilter(options.collectionExcludeList, 'collectionExcludeList', filtersMatchMode),
    fieldSelector,
    cursorPipeline,
    cursorPipelineOrder,
    cursorOversizeHandlingMode,
    cursorOversizeSkipThreshold,
    skippedOperations: Object.freeze([...skippedOperations]),
    filtersMatchMode,
    captureScope,
    captureDatabase,
    captureCollection,
    captureStartPosition: options.captureStartOperationTime === undefined || options.captureStartOperationTime === -1n
      ? null
      : positionFromPackedOperationTime(options.captureStartOperationTime),
    snapshotCollectionFilterOverrides,
    postImageMode,
    preImageMode,
    snapshotMode,
    snapshotter: options.snapshotter ?? createSnapshotterForMode(snapshotMode, options.snapshotterProperties),
    snapshotFetchSize,
    signalDataCollection,
    incrementalSnapshotChunkSize,
    incrementalSnapshotWatermarkingStrategy,
    maxBufferedBatches,
    maxAwaitTimeMs,
    reconnect: Object.freeze({ initialDelayMs, maxDelayMs, maxRetries }),
    jsonSerializationMode,
    tombstonesOnDelete: options.tombstonesOnDelete ?? true,
  });
}

function parseMongoSignalCollection(value: string | undefined): MongoSignalCollection | null {
  if (value === undefined) return null;
  if (typeof value !== 'string') throw new ConnectDataError('signalDataCollection must be a string');
  const identifier = value.trim();
  const separator = identifier.indexOf('.');
  if (separator < 1 || separator === identifier.length - 1) {
    throw new ConnectDataError('signalDataCollection must use <database>.<collection> form');
  }
  return Object.freeze({ database: identifier.slice(0, separator), collection: identifier.slice(separator + 1) });
}

function createMongoIncrementalSnapshotContext(): IncrementalSnapshotContext<string> {
  return new IncrementalSnapshotContext({
    encodeKeys: (keys) => optionalMongodb.BSON.EJSON.stringify(keys, { relaxed: false }),
    decodeKeys: (value) => {
      const parsed = optionalMongodb.BSON.EJSON.parse(value, { relaxed: false }) as unknown;
      if (parsed === null) return null;
      if (!Array.isArray(parsed)) throw new ConnectDataError('MongoDB incremental snapshot key must be an array or null');
      return parsed;
    },
    cloneKeys: (keys) => {
      if (keys === null) return null;
      const parsed = optionalMongodb.BSON.EJSON.parse(optionalMongodb.BSON.EJSON.stringify(keys, { relaxed: false }), { relaxed: false }) as unknown;
      if (!Array.isArray(parsed)) throw new ConnectDataError('MongoDB incremental snapshot key must be an array');
      return Object.freeze(parsed);
    },
  });
}

function parseCollectionIdentifier(identifier: string): MongoSignalCollection {
  const separator = identifier.indexOf('.');
  if (separator < 1 || separator === identifier.length - 1) {
    throw new ConnectDataError(`MongoDB data collection '${identifier}' must use <database>.<collection> form`);
  }
  return Object.freeze({ database: identifier.slice(0, separator), collection: identifier.slice(separator + 1) });
}

function parseMongoFilter(value: string): Document {
  if (value.trim().length === 0) return {};
  let parsed: unknown;
  try {
    parsed = optionalMongodb.BSON.EJSON.parse(value, { relaxed: false }) as unknown;
  } catch (error) {
    throw new ConnectDataError('MongoDB incremental snapshot filter contains invalid Extended JSON', { cause: error });
  }
  if (!isDocument(parsed)) throw new ConnectDataError('MongoDB incremental snapshot filter must be an object');
  return parsed;
}

/** Query operators compare only values of the same BSON type; $expr compares in the order that the _id index has. */
function buildMongoChunkPredicate(condition: Document, startKey: unknown, maximumKey: unknown): Document {
  const predicates: Document[] = [];
  if (startKey !== undefined) predicates.push({ $expr: { $gt: ['$_id', { $literal: startKey }] } });
  if (maximumKey !== undefined) predicates.push({ $expr: { $lte: ['$_id', { $literal: maximumKey }] } });
  if (Object.keys(condition).length > 0) predicates.push(condition);
  if (predicates.length === 0) return {};
  return predicates.length === 1 ? predicates[0]! : { $and: predicates };
}

/** Queries return raw documents because with promoteValues=false the driver does not retry a query after an error with a code. */
function decodeRawDocument(document: Document): Document {
  return optionalMongodb.BSON.deserialize(document as Uint8Array, { ...LOSSLESS_BSON, validation: { utf8: false } });
}

function serializeMongoKey(value: unknown): string {
  return optionalMongodb.BSON.EJSON.stringify(value, { relaxed: false });
}

function compileSnapshotPattern(pattern: string): RegExp {
  try {
    return new RegExp(`^(?:${pattern})$`);
  } catch (error) {
    throw new ConnectDataError(`Invalid MongoDB snapshot data-collection pattern '${pattern}'`, { cause: error });
  }
}

function waitFor(milliseconds: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const done = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', done);
      resolve();
    };
    const timer = setTimeout(done, milliseconds);
    signal.addEventListener('abort', done, { once: true });
  });
}

function compileMongoNameFilter(
  patterns: readonly string[] | undefined,
  name: string,
  mode: MongoFiltersMatchMode,
): MongoNameFilter | null {
  if (patterns === undefined || patterns.length === 0) return null;
  if (!Array.isArray(patterns)) throw new ConnectDataError(name + ' must be a list of strings');
  const values = patterns.map((pattern) => typeof pattern === 'string' ? pattern.trim() : '');
  if (values.some((value) => value.length === 0)) throw new ConnectDataError(name + ' contains an empty value');
  if (mode === 'literal') return Object.freeze({ mode, values: Object.freeze(values) });
  try {
    return Object.freeze({
      mode,
      patterns: Object.freeze(values.map((pattern) => new RegExp('^(?:' + pattern + ')$', 'i'))),
    });
  } catch (error) {
    throw new ConnectDataError(name + ' contains an invalid regular expression', { cause: error });
  }
}

function nameFilterCondition(field: string, filter: MongoNameFilter, included: boolean): Document {
  if (filter.mode === 'literal') return { [field]: { [included ? '$in' : '$nin']: filter.values } };
  const regex = { $regex: combineRegexPatterns(filter.patterns), $options: 'i' };
  return { [field]: included ? regex : { $not: regex } };
}

function collectionNameFilterCondition(
  namespaceExpression: Document,
  filter: MongoNameFilter,
  included: boolean,
): Document {
  if (filter.mode === 'literal') {
    const namespaces = filter.values.map(parseMongoCollectionNamespace);
    return { ns: { [included ? '$in' : '$nin']: namespaces } };
  }
  const regexMatch = {
    $regexMatch: {
      input: namespaceExpression,
      regex: combineRegexPatterns(filter.patterns),
      options: 'i',
    },
  };
  return { $expr: included ? regexMatch : { $not: [regexMatch] } };
}

function parseMongoCollectionNamespace(value: string): Document {
  const separator = value.indexOf('.');
  if (separator <= 0 || separator === value.length - 1) {
    throw new ConnectDataError('Literal collection filters must use database.collection names');
  }
  return { db: value.slice(0, separator), coll: value.slice(separator + 1) };
}

function normalizeSnapshotCollectionFilterOverrides(
  overrides: Readonly<Record<string, Document>> | undefined,
): Readonly<Record<string, Document>> {
  if (overrides === undefined) return Object.freeze({});
  if (typeof overrides !== 'object' || overrides === null || Array.isArray(overrides)) {
    throw new ConnectDataError('snapshotCollectionFilterOverrides must be a collection-to-document map');
  }
  const normalized: Record<string, Document> = {};
  for (const [namespace, filter] of Object.entries(overrides)) {
    parseMongoCollectionNamespace(namespace);
    if (!isPlainMongoDocument(filter)) {
      throw new ConnectDataError(`Snapshot filter for ${namespace} must be a MongoDB document`);
    }
    normalized[namespace] = Object.freeze({ ...filter });
  }
  return Object.freeze(normalized);
}

function isPlainMongoDocument(value: unknown): value is Document {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

function combineRegexPatterns(patterns: readonly RegExp[]): string {
  return patterns.map((pattern) => `(?:${pattern.source})`).join('|');
}

function matchesNameFilter(filter: MongoNameFilter, value: string): boolean {
  return filter.mode === 'literal'
    ? filter.values.includes(value)
    : filter.patterns.some((pattern) => pattern.test(value));
}

function shouldTakeSnapshot(snapshotter: Snapshotter, offset: SourceOffset | null): boolean {
  return snapshotter.shouldSnapshotData(offset !== null, offset !== null && isIncompleteSnapshot(offset));
}

function isIncompleteSnapshot(offset: SourceOffset | null): boolean {
  return offset?.initsync === true;
}

function isUnavailableResumePosition(error: unknown): boolean {
  let current: unknown = error;
  while (typeof current === 'object' && current !== null) {
    const details = current as { readonly code?: unknown; readonly codeName?: unknown; readonly cause?: unknown };
    if (UNAVAILABLE_RESUME_POSITION_CODES.has(Number(details.code)) ||
      details.codeName === 'InvalidResumeToken' || details.codeName === 'ChangeStreamHistoryLost') {
      return true;
    }
    current = details.cause;
  }
  return false;
}

/** CappedPositionLost, InvalidResumeToken, ChangeStreamFatalError ("the resume token was not found") and ChangeStreamHistoryLost. */
const UNAVAILABLE_RESUME_POSITION_CODES = new Set([136, 260, 280, 286]);
/** Server errors of the retryable reads and change streams specifications, and NamespaceNotFound for a database being recreated. */
const TRANSIENT_ERROR_CODES = new Set([
  6, 7, 26, 43, 50, 63, 89, 91, 133, 134, 150, 189, 234, 262, 9001, 10107, 11600, 11602, 13388, 13435, 13436,
]);

function isTransientMongoError(error: unknown): boolean {
  for (let current = error; current instanceof Error; current = current.cause) {
    const { code, errorLabels } = current as { readonly code?: unknown; readonly errorLabels?: unknown };
    const labels = Array.isArray(errorLabels) ? errorLabels as readonly unknown[] : [];
    if (labels.includes('NonResumableChangeStreamError')) return false;
    if (labels.includes('ResumableChangeStreamError') || labels.includes('RetryableWriteError')) return true;
    // The code is a BSON Int32 when the command had promoteValues=false.
    if (TRANSIENT_ERROR_CODES.has(Number(code))) return true;
    if (/^Mongo(?:Network|ServerSelection|PoolCleared|WaitQueueTimeout|OperationTimeout)/.test(current.name)) return true;
  }
  return false;
}

function positionFromOffset(offset: SourceOffset): MongoPosition {
  const encodedToken = offset.resume_token;
  let resumeToken: Document | null = null;
  if (typeof encodedToken === 'string' && encodedToken.length > 0) {
    try {
      resumeToken = optionalMongodb.BSON.deserialize(Buffer.from(encodedToken, 'base64'));
    } catch (error) {
      throw new ConnectDataError('Saved MongoDB resume token is invalid', { cause: error });
    }
  }
  const sec = Number(offset.sec);
  const ord = Number(offset.ord);
  if (resumeToken !== null) {
    return { sec: Number.isSafeInteger(sec) ? sec : 0, ord: Number.isSafeInteger(ord) ? ord : 0, resumeToken };
  }
  if (!Number.isSafeInteger(sec) || sec < 0 || sec > 0xffff_ffff ||
    !Number.isSafeInteger(ord) || ord < -0x8000_0000 || ord > 0xffff_ffff) {
    throw new ConnectDataError('Saved MongoDB offset has neither a resume token nor a valid operation time');
  }
  return { sec, ord, resumeToken: null };
}

function timestampParts(timestamp: Timestamp): { readonly sec: number; readonly ord: number } {
  return Object.freeze({ sec: timestamp.t, ord: timestamp.i });
}

function positionFromPackedOperationTime(value: bigint): MongoPosition {
  const packed = BigInt.asUintN(64, value);
  return Object.freeze({
    sec: Number((packed >> 32n) & 0xffff_ffffn),
    ord: Number(packed & 0xffff_ffffn),
    resumeToken: null,
  });
}

function offsetFromChange(event: MongoChangeEvent, position: { readonly sec: number; readonly ord: number }): SourceOffset {
  const offset: Record<string, unknown> = {
    sec: position.sec,
    ord: position.ord,
    resume_token: encodeToken(event._id),
  };
  if (event.lsid !== undefined) offset.lsid = stringifyMongo(event.lsid, 'legacy');
  const txnNumber = toOptionalBigInt(event.txnNumber);
  if (txnNumber !== null) offset.txnNumber = txnNumber;
  return Object.freeze(offset);
}

function encodeToken(token: Document): string {
  return Buffer.from(optionalMongodb.BSON.serialize(token)).toString('base64');
}

function isDocument(value: unknown): value is Document {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function namespaceOf(value: Document | undefined): CollectionNamespace | null {
  if (value === undefined || typeof value.db !== 'string' || typeof value.coll !== 'string') return null;
  return { database: value.db, collection: value.coll };
}

function operationCode(operation: string | undefined): 'c' | 'u' | 'd' | null {
  switch (operation) {
    case 'insert': return 'c';
    case 'update':
    case 'replace': return 'u';
    case 'delete': return 'd';
    default: return null;
  }
}

function mongoKeySchema(topic: string): Schema {
  return Schema.struct([{ name: 'id', schema: Schema.STRING_SCHEMA }], { name: topic + '.Key' });
}

function mongoKey(value: unknown, topic: string): Struct {
  return new Struct(mongoKeySchema(topic)).put('id', writeMongoJson(value, 'relaxed', { plainLongs: true })).validate();
}

function mongoEnvelopeSchema(topic: string): Schema {
  const optionalString = Schema.primitive('string', { optional: true });
  const optionalLong = Schema.primitive('int64', { optional: true });
  const truncatedArraySchema = Schema.struct([
    { name: 'field', schema: Schema.STRING_SCHEMA },
    { name: 'size', schema: Schema.INT32_SCHEMA },
  ], { name: 'io.debezium.connector.mongodb.changestream.truncatedarray', version: 1 });
  const updatedDescriptionSchema = Schema.struct([
    { name: 'removedFields', schema: Schema.array(Schema.STRING_SCHEMA, { optional: true }) },
    { name: 'updatedFields', schema: JSON_SCHEMA },
    { name: 'truncatedArrays', schema: Schema.array(truncatedArraySchema, { optional: true }) },
  ], { name: 'io.debezium.connector.mongodb.changestream.updatedescription', version: 1, optional: true });
  return Schema.struct([
    { name: 'before', schema: JSON_SCHEMA },
    { name: 'after', schema: JSON_SCHEMA },
    { name: 'updateDescription', schema: updatedDescriptionSchema },
    { name: 'source', schema: MONGO_SOURCE_SCHEMA },
    { name: 'op', schema: optionalString },
    { name: 'ts_ms', schema: optionalLong },
    { name: 'ts_us', schema: optionalLong },
    { name: 'ts_ns', schema: optionalLong },
    { name: 'transaction', schema: transactionBlockSchema() },
  ], { name: topic + '.Envelope', version: 2 });
}

function mongoSourceSchema(): Schema {
  const optionalString = Schema.primitive('string', { optional: true });
  const optionalLong = Schema.primitive('int64', { optional: true });
  const snapshot = Schema.primitive('string', {
    name: 'io.debezium.data.Enum',
    version: 1,
    optional: true,
    defaultValue: 'false',
    parameters: { allowed: 'true,first,first_in_data_collection,last_in_data_collection,last,false,incremental' },
  });
  return Schema.struct([
    { name: 'version', schema: Schema.STRING_SCHEMA },
    { name: 'connector', schema: Schema.STRING_SCHEMA },
    { name: 'name', schema: Schema.STRING_SCHEMA },
    { name: 'ts_ms', schema: Schema.INT64_SCHEMA },
    { name: 'snapshot', schema: snapshot },
    { name: 'db', schema: Schema.STRING_SCHEMA },
    { name: 'sequence', schema: optionalString },
    { name: 'ts_us', schema: optionalLong },
    { name: 'ts_ns', schema: optionalLong },
    { name: 'collection', schema: optionalString },
    { name: 'ord', schema: Schema.INT32_SCHEMA },
    { name: 'lsid', schema: optionalString },
    { name: 'txnNumber', schema: optionalLong },
    { name: 'wallTime', schema: optionalLong },
    { name: 'resume_token', schema: JSON_SCHEMA },
  ], { name: MONGO_SOURCE_SCHEMA_NAME, version: 1 });
}

function mongoSourceStruct(
  options: NormalizedMongoOptions,
  namespace: CollectionNamespace,
  position: MongoPosition,
  timestamp: number,
  snapshot: string | undefined,
  event: MongoChangeEvent | null,
): Struct {
  const source = new Struct(MONGO_SOURCE_SCHEMA)
    .put('version', DEBEZIUM_VERSION)
    .put('connector', MONGO_CONNECTOR_NAME)
    .put('name', options.topicPrefix)
    .put('ts_ms', BigInt(timestamp))
    .put('db', namespace.database)
    .put('collection', namespace.collection)
    .put('ord', position.ord);
  if (snapshot !== undefined) source.put('snapshot', snapshot);
  if (event !== null) {
    if (event.lsid !== undefined) source.put('lsid', stringifyMongo(event.lsid, 'legacy'));
    const txnNumber = toOptionalBigInt(event.txnNumber);
    if (txnNumber !== null) source.put('txnNumber', txnNumber);
    if (event.wallTime instanceof Date) source.put('wallTime', BigInt(event.wallTime.getTime()));
    source.put('resume_token', stringifyMongo(event._id, options.jsonSerializationMode));
  }
  source.put('ts_us', BigInt(timestamp) * 1_000n).put('ts_ns', BigInt(timestamp) * 1_000_000n);
  return source.validate();
}

function updateDescriptionStruct(
  value: Document | undefined,
  mode: MongoJsonMode,
  fieldSelector: MongoFieldSelector,
  namespace: string,
): Struct | null {
  if (value === undefined) return null;
  const schema = mongoEnvelopeSchema('mongo').field('updateDescription')!.schema;
  const fields = Array.isArray(value.removedFields)
    ? value.removedFields.flatMap((field): string[] => {
      if (typeof field !== 'string') return [];
      const transformed = fieldSelector.transformFieldPath(namespace, field);
      return transformed === null ? [] : [transformed];
    })
    : null;
  const updatedFields = isDocument(value.updatedFields)
    ? stringifyMongo(fieldSelector.transformUpdatedFields(namespace, value.updatedFields), mode, true)
    : null;
  const truncated = Array.isArray(value.truncatedArrays)
    ? value.truncatedArrays.flatMap((entry) => {
      if (!isDocument(entry) || typeof entry.field !== 'string') return [];
      const size = Number(entry.newSize);
      if (!Number.isSafeInteger(size)) return [];
      const transformedField = fieldSelector.transformFieldPath(namespace, entry.field);
      if (transformedField === null) return [];
      const itemSchema = schema.field('truncatedArrays')!.schema.valueSchema!;
      return [new Struct(itemSchema).put('field', transformedField).put('size', size).validate()];
    })
    : null;
  return new Struct(schema)
    .put('removedFields', fields)
    .put('updatedFields', updatedFields)
    .put('truncatedArrays', truncated)
    .validate();
}

type MongoJsonStyle = 'strict' | 'relaxed' | 'extended';

/** Writes the JSON text that Debezium's connector for Java writes in the same mode, down to its spacing. */
function stringifyMongo(value: unknown, mode: MongoJsonMode, updatedFields = false): string {
  const legacyUpdate = mode === 'legacy' && updatedFields;
  const style = mode === 'canonical' || mode === 'extended' ? 'extended' : mode === 'relaxed' || legacyUpdate ? 'relaxed' : 'strict';
  return writeMongoJson(value, style, { separator: legacyUpdate ? ', ' : ',' });
}

function writeMongoJson(
  value: unknown,
  style: MongoJsonStyle,
  { separator = ',', plainLongs = false }: { readonly separator?: string; readonly plainLongs?: boolean } = {},
): string {
  const { EJSON } = optionalMongodb.BSON;
  const options = style === 'strict' ? { legacy: true, relaxed: false } : { relaxed: style === 'relaxed' };
  const list = (members: readonly unknown[], write: (member: unknown) => string): string =>
    `[${members.map(write).join(separator)}]`;
  const object = (members: object, write: (member: unknown) => string): string =>
    `{${Object.entries(members).map(([name, member]) => `${writeMongoString(name)}: ${write(member)}`).join(separator)}}`;
  const writeJson = (member: unknown): string => Array.isArray(member) ? list(member, writeJson)
    : typeof member === 'object' && member !== null ? object(member, writeJson)
      : typeof member === 'string' ? writeMongoString(member) : JSON.stringify(member);
  const writeBson = (member: unknown): string => {
    if (typeof member === 'string') return writeMongoString(member);
    if (member === undefined) return writeJson({ $undefined: true });
    if (Array.isArray(member)) return list(member, writeBson);
    if (isPlainMongoDocument(member)) return object(member, writeBson);
    if (member instanceof Date) return writeJson({ $date: mongoJsonDate(member, style) });
    if (member instanceof optionalMongodb.Double) {
      // Java writes NaN and Infinity without quotes by default, which is not JSON.
      if (!Number.isFinite(member.value)) return writeJson({ $numberDouble: String(member.value) });
      return style === 'extended' ? writeJson({ $numberDouble: writeDouble(member.value) }) : writeDouble(member.value);
    }
    if (member instanceof optionalMongodb.DBRef) {
      const { collection, oid, db, fields } = member;
      return object({ $ref: collection, $id: oid, ...(db === undefined ? {} : { $db: db }), ...fields }, writeBson);
    }
    if (member instanceof optionalMongodb.Code && member.scope !== null) {
      return object({ $code: member.code, $scope: member.scope }, writeBson);
    }
    // A Timestamp is a Long, too.
    if (style === 'relaxed' && member instanceof optionalMongodb.Long && !(member instanceof optionalMongodb.Timestamp)) {
      // Java writes a plain number here too, but JSON.parse would change the digits of a large one.
      return plainLongs || Number.isSafeInteger(member.toNumber()) ? member.toString() : writeJson({ $numberLong: member.toString() });
    }
    return writeJson(EJSON.serialize(member, options));
  };
  return writeBson(value);
}

const LAST_MILLISECOND_OF_YEAR_9999 = 253_402_300_799_999;

function mongoJsonDate(date: Date, style: MongoJsonStyle): unknown {
  const milliseconds = date.getTime();
  if (style === 'strict') return milliseconds;
  if (style === 'extended' || milliseconds < 0 || milliseconds > LAST_MILLISECOND_OF_YEAR_9999) {
    return { $numberLong: String(milliseconds) };
  }
  return date.toISOString().replace(/\.?0+Z$/, 'Z');
}

/** Formats a double like Java, which uses an exponent below 0.001 and from 10,000,000. */
function writeDouble(value: number): string {
  if (Object.is(value, -0)) return '-0.0';
  const magnitude = Math.abs(value);
  if (magnitude === 0 || magnitude >= 1e-3 && magnitude < 1e7) return Number.isInteger(value) ? `${value}.0` : String(value);
  const shortest = value.toExponential();
  return (shortest.includes('.') ? shortest : value.toExponential(1)).replace(/e\+?/, 'E');
}

/** What the Java driver writes as an escape: marks, format and control characters, and everything outside the BMP. */
const ESCAPED_BY_JAVA = /[^\p{Lu}\p{Ll}\p{Lt}\p{Lo}\p{N}\p{Zs}\p{P}\p{S}]|[\u{10000}-\u{10FFFF}]/gu;

function writeMongoString(value: string): string {
  const json = JSON.stringify(value);
  if (/^[ -~]*$/.test(json)) return json;
  return json.replace(ESCAPED_BY_JAVA, (character) => Array.from({ length: character.length }, (_, index) =>
    `\\u${character.charCodeAt(index).toString(16).padStart(4, '0')}`).join(''));
}

function toOptionalBigInt(value: unknown): bigint | null {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === 'string' && /^-?\d+$/.test(value)) return BigInt(value);
  if (typeof value === 'object' && value !== null && 'toBigInt' in value) {
    const convert = value.toBigInt;
    if (typeof convert === 'function') return convert.call(value) as bigint;
  }
  return null;
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
