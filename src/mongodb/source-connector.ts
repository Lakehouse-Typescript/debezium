import { EJSON, deserialize, serialize } from 'bson';
import { optionalDependency } from '../core/optional-dependency.js';
import type { MongoClient, Timestamp, ChangeStream, Document, MongoClientOptions } from 'mongodb';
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
import { parseStandardSignalCommand, type DebeziumSignal, type StandardSignalCommand } from '../connect/signals.js';
import { transactionBlockSchema } from '../connect/transaction.js';
import { MongoFieldSelector } from './field-selector.js';
import { createSnapshotterForMode, type Snapshotter, type SnapshotterProperties } from '../connect/snapshotter.js';
import { augmentSourceRecordKey, DefaultTopicNamingStrategy, mongoDataCollectionId, type TopicNamingStrategy } from '../relational/topic-naming-strategy.js';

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
  readonly splitEvent?: { readonly fragment: number; readonly of: number } | null;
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
    return '0.1.0';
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
        if (this.options.snapshotMode === 'when_needed' && previousOffset !== null) {
          try {
            await this.startChangeStream(position);
          } catch (error) {
            if (!isUnavailableResumePosition(error)) throw error;
            await this.closeChangeStream();
            const freshPosition = await this.captureMongoPosition();
            if (this.signal.aborted) return;
            this.startInitialSnapshot(freshPosition);
            return;
          }
        } else {
          await this.startChangeStream(position);
        }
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
    if (parsed === undefined) return;
    if (parsed.action === 'execute-snapshot') {
      if (parsed.type !== 'INCREMENTAL') {
        throw new ConnectDataError('MongoDB signal snapshots support type=INCREMENTAL');
      }
      if (this.options.signalDataCollection === null) {
        throw new ConnectDataError('MongoDB incremental snapshots require signal.data.collection');
      }
      if (parsed.surrogateKey !== null) throw new ConnectDataError('MongoDB incremental snapshots do not support surrogate-key');
      const collections = await this.expandSnapshotCollections(parsed.dataCollections);
      this.incrementalContext.addDataCollectionNamesToSnapshot(
        signal.id,
        collections,
        parsed.additionalConditions,
      );
      this.startPendingIncrementalSnapshot();
      return;
    }
    if (parsed.action === 'stop-snapshot') {
      this.incrementalContext.requestSnapshotStop(parsed.dataCollections);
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
        .find(collectionFilter, { batchSize: this.options.snapshotFetchSize, signal });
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
          pending = { collection, document };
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
    await this.startChangeStream(position);
    this.startPendingIncrementalSnapshot();
  }

  private startInitialSnapshot(position: MongoPosition): void {
    this.snapshotRun = this.runInitialSnapshot(position).catch((error: unknown) => {
      if (!this.signal?.aborted) this.fail(asError(error));
    }).finally(() => this.snapshotBatches.finish());
  }

  private async closeChangeStream(): Promise<void> {
    if (this.abortListener !== null) {
      this.signal?.removeEventListener('abort', this.abortListener);
      this.abortListener = null;
    }
    const stream = this.changeStream;
    this.changeStream = null;
    await stream?.close().catch(() => undefined);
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

  private async startChangeStream(position: MongoPosition, startAfter = false): Promise<void> {
    if (this.signal?.aborted) return;
    this.currentPosition = position;
    const resumeToken = position.resumeToken;
    const options = {
      ...this.changeStreamOptions(),
      ...(resumeToken === null
        ? { startAtOperationTime: new optionalMongodb.Timestamp({ t: position.sec, i: position.ord }) }
        : startAfter ? { startAfter: resumeToken } : { resumeAfter: resumeToken }),
    };
    const stream = this.openChangeStream(options);
    this.changeStream = stream;
    this.abortListener = () => {
      void stream.close().catch(() => undefined);
      this.finish();
    };
    this.signal!.addEventListener('abort', this.abortListener, { once: true });

    const first = await stream.tryNext();
    if (first !== null) {
      const complete = this.splitEventHandler.handle(first);
      if (complete !== null) await this.handleChange(complete);
    }
    this.streamRun = this.consumeChanges(stream).catch((error: unknown) => {
      if (!this.signal?.aborted) this.fail(asError(error));
    });
    this.startPendingIncrementalSnapshot();
  }

  private startPendingIncrementalSnapshot(): void {
    if (this.incrementalSnapshotRun !== null || !this.incrementalContext.snapshotRunning ||
      this.signal === null || this.signal.aborted || this.changeStream === null) return;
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
    while (!signal.aborted && this.incrementalContext.snapshotRunning) {
      this.applySnapshotStopRequests();
      while (this.incrementalContext.snapshotPaused && !signal.aborted && this.incrementalContext.snapshotRunning) {
        await delay(100);
        this.applySnapshotStopRequests();
      }
      if (signal.aborted) return;
      const current = this.incrementalContext.currentDataCollection;
      if (current === null) break;
      const collectionId = parseCollectionIdentifier(current.identifier);
      const collection = this.client!.db(collectionId.database).collection(collectionId.collection);
      const condition = parseMongoFilter(current.additionalCondition);
      const chunkId = this.incrementalContext.startNewChunk();
      this.incrementalWindow.clear();
      this.incrementalChangedKeys.clear();
      this.incrementalWindowCollection = current.identifier;
      await this.emitSnapshotWatermark(chunkId + '-open', 'snapshot-window-open', signal);

      if (this.incrementalContext.maximumKey === null) {
        const maximum = await collection.find(condition, { signal }).sort({ _id: -1 }).limit(1).next();
        if (maximum === null) {
          await this.emitSnapshotWatermark(chunkId + '-close', 'snapshot-window-close', signal);
          this.completeCurrentCollection();
          continue;
        }
        this.incrementalContext.setMaximumKey([maximum._id]);
        this.incrementalContext.setTotalRows(await this.resolveIncrementalSnapshotTotalRows(
          collection,
          condition,
          maximum._id,
        ));
      }

      const maximumKey = this.incrementalContext.maximumKey?.[0];
      const chunkStart = this.incrementalContext.chunkEnd?.[0];
      const predicate = buildMongoChunkPredicate(condition, chunkStart, maximumKey);
      const documents = await collection.find(predicate, { signal })
        .sort({ _id: 1 })
        .limit(this.options.incrementalSnapshotChunkSize)
        .toArray();
      for (const document of documents) {
        const key = serializeMongoKey(document._id);
        if (!this.incrementalChangedKeys.has(key)) this.incrementalWindow.set(key, document);
      }
      const lastKey = documents.at(-1)?._id;
      if (lastKey !== undefined) this.incrementalContext.nextChunkPosition([lastKey]);

      await this.emitSnapshotWatermark(chunkId + '-close', 'snapshot-window-close', signal);
      if (documents.length < this.options.incrementalSnapshotChunkSize) this.completeCurrentCollection();
    }
    if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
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

    this.incrementalWindow.clear();
    this.incrementalChangedKeys.clear();
    this.incrementalWindowCollection = null;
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
    const data = typeof rawData === 'string' ? rawData : JSON.stringify(rawData ?? {});
    const signal: DebeziumSignal = Object.freeze({ id, type, data });
    const command = parseStandardSignalCommand(signal);
    if (command !== null) await this.handleSignal(signal, command);
  }

  private async expandSnapshotCollections(patterns: readonly string[]): Promise<readonly string[]> {
    const available = await this.listSnapshotCollections();
    const result = new Set<string>();
    for (const pattern of patterns) {
      let compiled: RegExp;
      try {
        compiled = new RegExp(`^(?:${pattern})$`);
      } catch (error) {
        throw new ConnectDataError(`Invalid MongoDB snapshot data-collection pattern '${pattern}'`, { cause: error });
      }
      for (const collection of available) {
        const identifier = collection.database + '.' + collection.name;
        if (compiled.test(identifier)) result.add(identifier);
      }
    }
    return Object.freeze([...result]);
  }

  private applySnapshotStopRequests(): void {
    for (const pattern of this.incrementalContext.getDataCollectionsToStop()) {
      let compiled: RegExp;
      try {
        compiled = new RegExp(`^(?:${pattern})$`);
      } catch (error) {
        throw new ConnectDataError(`Invalid MongoDB snapshot stop pattern '${pattern}'`, { cause: error });
      }
      const current = this.incrementalContext.currentDataCollection;
      if (current !== null && compiled.test(current.identifier)) this.incrementalContext.nextDataCollection();
      for (const collection of this.incrementalContext.getDataCollections()) {
        if (compiled.test(collection.identifier)) this.incrementalContext.removeDataCollectionFromSnapshot(collection.identifier);
      }
    }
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

  private async consumeChanges(stream: ChangeStream<Document, MongoChangeEvent>): Promise<void> {
    while (!this.signal?.aborted) {
      const event = await stream.tryNext();
      if (event === null) continue;
      const complete = this.splitEventHandler.handle(event);
      if (complete !== null) await this.handleChange(complete);
    }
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
          if (!this.incrementalChangedKeys.has(serialized) &&
            this.incrementalChangedKeys.size >= this.options.maxBufferedBatches * this.options.snapshotFetchSize) {
            throw new ConnectDataError('MongoDB incremental snapshot exceeded its bounded change-key buffer');
          }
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
    const key = mongoKey(document._id, topic, this.options.jsonSerializationMode);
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
      key: mongoKey(keyValue, topic, this.options.jsonSerializationMode),
      valueSchema,
      value,
      timestamp,
    }), this.options.topicNamingStrategy, collectionId);
  }

  private changeStreamOptions(): {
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
      fullDocument,
      maxAwaitTimeMS: this.options.maxAwaitTimeMs,
      ...(fullDocumentBeforeChange === undefined ? {} : { fullDocumentBeforeChange }),
    };
  }

  private openChangeStream(options: {
    readonly fullDocument: 'off' | 'updateLookup' | 'whenAvailable' | 'required';
    readonly maxAwaitTimeMS: number;
    readonly fullDocumentBeforeChange?: 'whenAvailable' | 'required';
    readonly startAtOperationTime?: Timestamp;
    readonly startAfter?: Document;
    readonly resumeAfter?: Document;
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
    const captureFilter: Document = conditions.length === 0 ? {} : { $and: conditions };
    const signalCollection = this.options.signalDataCollection;
    const collectionFilter = signalCollection === null
      ? captureFilter
      : { $or: [captureFilter, { 'ns.db': signalCollection.database, 'ns.coll': signalCollection.collection }] };
    const skippedOperations = new Set(this.options.skippedOperations);
    const operationTypes = [
      ...(skippedOperations.has('c') ? [] : ['insert']),
      ...(skippedOperations.has('u') ? [] : ['update', 'replace']),
      ...(skippedOperations.has('d') ? [] : ['delete']),
    ];
    return [{
      $match: {
        $and: [
          collectionFilter,
          { operationType: { $in: operationTypes } },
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
    if (!Number.isSafeInteger(split.fragment) || !Number.isSafeInteger(split.of) ||
      split.fragment < 1 || split.of < 1 || split.fragment > split.of) {
      throw new ConnectDataError('MongoDB change stream returned invalid split-event metadata');
    }
    const expectedFragment = this.fragments.length + 1;
    const expectedTotal = this.fragments[0]?.splitEvent?.of;
    if (split.fragment !== expectedFragment || (expectedTotal !== undefined && split.of !== expectedTotal)) {
      throw new ConnectDataError('MongoDB change stream returned a missing or out-of-order event fragment');
    }
    this.fragments.push(event);
    if (split.fragment < split.of) return null;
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
    const parts = options.captureTarget?.split('.') ?? [];
    if (parts.length !== 2 || parts[0]!.trim().length === 0 || parts[1]!.trim().length === 0) {
      throw new ConnectDataError('captureTarget must be <databaseName>.<collectionName> when captureScope is collection');
    }
    captureDatabase = parts[0]!;
    captureCollection = parts[1]!;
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
    encodeKeys: (keys) => EJSON.stringify(keys, { relaxed: false }),
    decodeKeys: (value) => {
      const parsed = EJSON.parse(value, { relaxed: false }) as unknown;
      if (parsed === null) return null;
      if (!Array.isArray(parsed)) throw new ConnectDataError('MongoDB incremental snapshot key must be an array or null');
      return parsed;
    },
    cloneKeys: (keys) => {
      if (keys === null) return null;
      const parsed = EJSON.parse(EJSON.stringify(keys, { relaxed: false }), { relaxed: false }) as unknown;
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
    parsed = EJSON.parse(value, { relaxed: false }) as unknown;
  } catch (error) {
    throw new ConnectDataError('MongoDB incremental snapshot filter contains invalid Extended JSON', { cause: error });
  }
  if (!isDocument(parsed)) throw new ConnectDataError('MongoDB incremental snapshot filter must be an object');
  return parsed;
}

function buildMongoChunkPredicate(condition: Document, startKey: unknown, maximumKey: unknown): Document {
  const predicates: Document[] = [];
  if (startKey !== undefined) predicates.push({ _id: { $gt: startKey } });
  if (maximumKey !== undefined) predicates.push({ _id: { $lte: maximumKey } });
  if (Object.keys(condition).length > 0) predicates.push(condition);
  if (predicates.length === 0) return {};
  return predicates.length === 1 ? predicates[0]! : { $and: predicates };
}

function serializeMongoKey(value: unknown): string {
  return EJSON.stringify(value, { relaxed: false });
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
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
    if (details.code === 260 || details.code === 286 ||
      details.codeName === 'InvalidResumeToken' || details.codeName === 'ChangeStreamHistoryLost') {
      return true;
    }
    current = details.cause;
  }
  return false;
}

function positionFromOffset(offset: SourceOffset): MongoPosition {
  const encodedToken = offset.resume_token;
  let resumeToken: Document | null = null;
  if (typeof encodedToken === 'string' && encodedToken.length > 0) {
    try {
      resumeToken = deserialize(Buffer.from(encodedToken, 'base64'));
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
  return Object.freeze({ sec: timestamp.getHighBitsUnsigned(), ord: timestamp.getLowBits() });
}

function positionFromPackedOperationTime(value: bigint): MongoPosition {
  const packed = BigInt.asUintN(64, value);
  return Object.freeze({
    sec: Number((packed >> 32n) & 0xffff_ffffn),
    ord: Number(BigInt.asIntN(32, packed & 0xffff_ffffn)),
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
  return Buffer.from(serialize(token)).toString('base64');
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

function mongoKey(value: unknown, topic: string, mode: MongoJsonMode): Struct {
  return new Struct(mongoKeySchema(topic)).put('id', stringifyMongo(value, mode)).validate();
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
    .put('version', '0.1.0')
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
      if (!isDocument(entry) || typeof entry.field !== 'string' || !Number.isSafeInteger(entry.newSize)) return [];
      const transformedField = fieldSelector.transformFieldPath(namespace, entry.field);
      if (transformedField === null) return [];
      const itemSchema = schema.field('truncatedArrays')!.schema.valueSchema!;
      return [new Struct(itemSchema).put('field', transformedField).put('size', entry.newSize).validate()];
    })
    : null;
  return new Struct(schema)
    .put('removedFields', fields)
    .put('updatedFields', updatedFields)
    .put('truncatedArrays', truncated)
    .validate();
}

function stringifyMongo(value: unknown, mode: MongoJsonMode, updatedFields = false): string {
  const options = mode === 'legacy'
    ? updatedFields ? { relaxed: true } : { legacy: true, relaxed: false }
    : mode === 'strict'
      ? { legacy: true, relaxed: false }
      : mode === 'canonical' || mode === 'extended'
      ? { relaxed: false }
      : { relaxed: true };
  return EJSON.stringify(value, options);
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
