import { optionalDependency } from '../core/optional-dependency.js';
import type { LogicalReplicationService, ProtocolBuffersPlugin, Pgoutput } from 'pg-logical-replication';
import type { Client, ClientConfig } from 'pg';
import { CheckpointError, DebeziumError, SourceError } from '../core/errors.js';
import { IncrementalSnapshotContext, type IncrementalSnapshotDataCollection } from '../connect/incremental-snapshot.js';
import { decodeJavaSerializedKeyArray } from '../connect/java-object-serialization.js';
import type { SourceOffset } from '../connect/connector.js';
import { parseStandardSignalCommand, rejectUnreadableSignal, warnIgnoredSignal, warnSkippedSnapshot, type DebeziumSignal, type StandardSignalCommand } from '../connect/signals.js';
import {
  assertResolvedStoragePathsDoNotOverlap,
  assertStoragePathsDoNotOverlap,
} from '../core/file-system.js';
import type { Checkpoint, OffsetStore } from '../core/offset-store.js';
import { FileOffsetStore } from '../core/offset-store.js';
import { JsonLinesFileSink, type ChangeEventSink } from '../core/sink.js';
import type { ChangeRecord, JsonObject, PostgresSourceMetadata } from '../core/types.js';
import {
  configurePgClientSession,
  createPgClientConfig,
  DEFAULT_HEARTBEAT_TOPIC_PREFIX,
  normalizePostgresOptions,
  type NormalizedPostgresConnectorOptions,
  type PostgresConnectorOptions,
} from './config.js';
import {
  closeReplicationSlotConnection,
  applyReplicaIdentityOverrides,
  beginPostgresSnapshotTransaction,
  createReplicationSlot,
  dropReplicationSlot,
  loadPublicationPostgresTypeMappings,
  loadPublicationRelationMetadata,
  loadPostgresTableDescription,
  preparePublication,
  replicationSlotMatchesConnector,
  replicationSlotResumeState,
  snapshotPublication,
  loadPublicationTableKeys,
  loadTableKeyColumns,
  loadIncrementalSnapshotTable,
  readIncrementalSnapshotMaximumKey,
  readIncrementalSnapshotPage,
  createPostgresSnapshotTypeOverrides,
  visibleWalPosition,
  type PostgresSnapshotTransaction,
  type PublicationTable,
  type ReplicationSlot,
} from './snapshot.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
import { compareLsns, lsnToBigInt, processingTimestamp, quoteIdentifier, quoteReplicationLiteral } from './protocol.js';
import { createPostgresColumnMatcher } from './column-filter.js';
import { createPostgresTableMatcher } from './table-filter.js';
import type { PostgresConnectorLogger } from './logging.js';
import {
  configureRelationTextParsers,
  createDebeziumPgoutputPlugin,
  parsePostgresStreamParams,
  parsePostgresTextValues,
  type PostgresTypeMappings,
} from './pgoutput.js';
import {
  isTransactionChunk,
  PgoutputRecordBuilder,
  type CommittedBatch,
  type TransactionChunk,
} from './records.js';
import { decodeDecoderbufsMessage } from './decoderbufs.js';

const optionalPgLogicalReplication = optionalDependency<typeof import('pg-logical-replication')>('pg-logical-replication');
const optionalPg = optionalDependency<typeof import('pg')>('pg');

const RECONNECT_BACKOFF_RESET_AFTER_MS = 60_000;
const NON_RETRYABLE_CONNECTION_ERROR_CODES = new Set([
  'CERT_HAS_EXPIRED',
  'CERT_NOT_YET_VALID',
  'CERT_REVOKED',
  'CERT_UNTRUSTED',
  'CRL_HAS_EXPIRED',
  'CRL_NOT_YET_VALID',
  'DEPTH_ZERO_SELF_SIGNED_CERT',
  'ERR_SSL_WRONG_VERSION_NUMBER',
  'ERR_TLS_CERT_ALTNAME_FORMAT',
  'ERR_TLS_CERT_ALTNAME_INVALID',
  'ERR_TLS_DH_PARAM_SIZE',
  'ERR_TLS_INVALID_CONTEXT',
  'ERR_TLS_INVALID_PROTOCOL_METHOD',
  'ERR_TLS_INVALID_PROTOCOL_VERSION',
  'ERR_TLS_PROTOCOL_VERSION_CONFLICT',
  'HOSTNAME_MISMATCH',
  'SELF_SIGNED_CERT_IN_CHAIN',
  'UNABLE_TO_GET_ISSUER_CERT',
  'UNABLE_TO_GET_ISSUER_CERT_LOCALLY',
  'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
]);

interface PostgresSnapshotWatermark {
  readonly xmin: bigint;
  readonly xmax: bigint;
  readonly xip: readonly bigint[];
}

interface PostgresReadOnlySnapshotWindow {
  readonly chunkId: string;
  readonly low: PostgresSnapshotWatermark;
  readonly high: PostgresSnapshotWatermark;
  readonly lastChunk: boolean;
  readonly collection: IncrementalSnapshotDataCollection<string>;
}

export interface PostgresConnectorRunOptions {
  readonly signal?: AbortSignal;
  readonly logger?: PostgresConnectorLogger;
  readonly sourceOffset?: SourceOffset;
}

interface BufferedStreamingBatch {
  readonly batch: CommittedBatch;
  readonly sourceOffset: SourceOffset;
}

function createDebeziumProtocolBuffersPlugin(slotStreamParams: string): ProtocolBuffersPlugin {
  class DebeziumProtocolBuffersPlugin extends optionalPgLogicalReplication.ProtocolBuffersPlugin {
    constructor(private readonly slotStreamParams: string) {
      super();
    }

    override async start(client: Client, slotName: string, lastLsn: string): Promise<any> {
      await configurePgClientSession(client);
      const options = parsePostgresStreamParams(this.slotStreamParams).options.map(
        ([name, value]) => `${quoteIdentifier(name)} ${quoteReplicationLiteral(value)}`,
      );
      const slotOptions = options.length === 0 ? '' : ` (${options.join(', ')})`;
      return await client.query(
        `START_REPLICATION SLOT ${quoteIdentifier(slotName)} LOGICAL ${lastLsn}${slotOptions}`,
      );
    }
  }
  return new DebeziumProtocolBuffersPlugin(slotStreamParams);
}

export class PostgresConnector {
  readonly options: NormalizedPostgresConnectorOptions;
  private readonly offsetStore: OffsetStore;
  private readonly sink: ChangeEventSink<JsonObject>;
  private readonly shutdown = new AbortController();
  private activeService: LogicalReplicationService | null = null;
  private checkpoint: Checkpoint | null = null;
  private tableKeyColumns: ReadonlyMap<string, readonly string[]> = new Map();
  private logger: PostgresConnectorLogger | undefined;
  private started = false;
  private closed = false;
  private serverVersion = 0;
  private systemIdentifier: string | null = null;
  private closeOperation: Promise<void> | null = null;
  private runOperation: Promise<void> | null = null;
  private taskSignal: AbortSignal | null = null;
  private streamingReady = false;
  private streamFailure: ((error: unknown) => void) | null = null;
  /** Runs an operation between the messages of the stream. */
  private streamCallback: ((callback: () => Promise<void>) => Promise<void>) | null = null;
  private incrementalSnapshotConnection: Client | null = null;
  private incrementalSnapshotRun: Promise<void> | null = null;
  private incrementalContext = createPostgresIncrementalSnapshotContext();
  private readonly incrementalWindow = new Map<string, {
    readonly row: JsonObject;
    readonly key: readonly unknown[];
    readonly record: ChangeRecord;
  }>();
  private readonly incrementalChangedKeys = new Set<string>();
  private incrementalWindowCollection: string | null = null;
  private incrementalWindowTable: PublicationTable | null = null;
  private incrementalWindowKeyColumns: readonly string[] = Object.freeze([]);
  private incrementalWindowSignalMetadata: Readonly<Record<string, string>> | null = null;
  private readOnlySnapshotWindow: PostgresReadOnlySnapshotWindow | null = null;
  private readOnlySnapshotPrepared = false;
  private readOnlySnapshotQueued = false;
  private readonly watermarkWaiters = new Map<string, () => void>();
  private signalOperations: Promise<void> = Promise.resolve();
  private streamingBatchFlush: (() => Promise<void>) | null = null;
  private streamingBatchSuspensions = 0;
  private lastSourceOffset: SourceOffset | null = null;
  private lastTransactionId: bigint | null = null;

  constructor(
    options: PostgresConnectorOptions,
    offsetStore: OffsetStore,
    sink: ChangeEventSink<JsonObject>,
  ) {
    this.options = normalizePostgresOptions(options);
    if (offsetStore instanceof FileOffsetStore && sink instanceof JsonLinesFileSink) {
      assertResolvedStoragePathsDoNotOverlap(offsetStore.storagePath, sink.storagePath);
    }
    this.offsetStore = offsetStore;
    this.sink = sink;
  }

  static async open(
    options: PostgresConnectorOptions,
    checkpointPath: string,
    sink: ChangeEventSink<JsonObject>,
  ): Promise<PostgresConnector> {
    if (sink instanceof JsonLinesFileSink) {
      await assertStoragePathsDoNotOverlap(checkpointPath, sink.storagePath);
    }
    const offsetStore = await FileOffsetStore.open(checkpointPath);
    try {
      return new PostgresConnector(options, offsetStore, sink);
    } catch (error) {
      await offsetStore.close();
      throw error;
    }
  }

  async run(runOptions: PostgresConnectorRunOptions = {}): Promise<void> {
    if (this.closed) throw new SourceError('PostgreSQL connector is closed');
    if (this.started) throw new SourceError('PostgreSQL connector can only be run once');
    this.started = true;
    this.logger = runOptions.logger;
    const taskSignal = runOptions.signal === undefined
      ? this.shutdown.signal
      : AbortSignal.any([runOptions.signal, this.shutdown.signal]);
    this.taskSignal = taskSignal;
    this.lastSourceOffset = runOptions.sourceOffset ?? null;
    this.lastTransactionId = parseTransactionId(runOptions.sourceOffset?.txId);
    this.incrementalContext = createPostgresIncrementalSnapshotContext(runOptions.sourceOffset);
    this.log('info', `Starting PostgreSQL capture with ${this.options.snapshotMode} snapshot mode`);
    if (this.options.dropSlotOnStop) {
      this.log('warn', `PostgreSQL replication slot ${this.options.slotName} will be dropped on orderly shutdown`);
    }
    for (const invalid of parsePostgresStreamParams(this.options.slotStreamParams).invalid) {
      this.log('warn', `Ignoring invalid PostgreSQL slot.stream.params entry: ${invalid}`);
    }
    this.runOperation = this.executeRun(taskSignal);
    await this.runOperation;
  }

  handleSignal(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> {
    this.streamingBatchSuspensions += 1;
    const current = this.signalOperations.then(async () => {
      await this.streamingBatchFlush?.();
      await this.processSignal(signal, command);
    }).finally(() => { this.streamingBatchSuspensions -= 1; });
    this.signalOperations = current.catch(() => undefined);
    return current;
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closed = true;
    this.shutdown.abort(new Error('PostgreSQL connector closed'));
    this.closeOperation = this.closeResources();
    return this.closeOperation;
  }

  private async initialize(signal: AbortSignal): Promise<Checkpoint> {
    let checkpoint = await this.offsetStore.load();
    let publicationPrepared = false;
    const capabilities = await validatePostgresCapabilities(
      this.options,
      this.options.slotFailover || checkpoint?.identity.systemIdentifier !== undefined,
    );
    this.serverVersion = capabilities.serverVersion;
    this.systemIdentifier = capabilities.systemIdentifier;
    if (this.options.readOnly && this.serverVersion < 130_000) {
      throw new SourceError('PostgreSQL read.only incremental snapshots require PostgreSQL 13 or later');
    }
    if (
      this.options.pluginName === 'pgoutput' &&
      this.serverVersion < 140_000 &&
      (this.options.messagePrefixIncludeList.length > 0 || this.options.messagePrefixExcludeList.length > 0)
    ) {
      this.log('warn', 'PostgreSQL logical message prefix filters are available with pgoutput on PostgreSQL 14 or later');
    }
    if (checkpoint !== null && !sameIdentity(checkpoint.identity, this.checkpointIdentity())) {
      throw new CheckpointError('Checkpoint belongs to a different PostgreSQL source or output configuration');
    }

    const snapshotInProgress = checkpoint?.snapshotCompleted === false;
    const snapshotData = this.options.snapshotter.shouldSnapshotData(checkpoint !== null, snapshotInProgress);
    const snapshotSchema = this.options.snapshotter.shouldSnapshotSchema(checkpoint !== null, snapshotInProgress);
    const streamsFromSnapshot = this.options.snapshotter.shouldStreamEventsStartingFromSnapshot?.() ?? true;
    if (checkpoint !== null && !streamsFromSnapshot && (snapshotData || snapshotSchema)) {
      const slotState = this.options.offsetMismatchStrategy === 'no_validation'
        ? await replicationSlotResumeState(this.options, null)
        : await replicationSlotResumeState(this.options, checkpoint.lsn);
      if (slotState.state === 'available') {
        if (this.options.offsetMismatchStrategy !== 'no_validation') {
          checkpoint = await this.applyResumePosition(checkpoint, slotState);
        }
        this.checkpoint = checkpoint;
        if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
        await this.prepareCaptureConfiguration();
        if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
        this.log(
          'info',
          `Catching up PostgreSQL replication through the snapshot boundary before taking a ${snapshotData ? 'data and schema' : snapshotSchema ? 'schema' : 'data'} snapshot`,
        );
        return await this.createRecoverySnapshot(
          checkpoint,
          slotState.slotLsn ?? checkpoint.lsn,
          signal,
          snapshotData,
          snapshotSchema,
        );
      }
    }

    if (checkpoint?.snapshotCompleted === true &&
      !this.options.snapshotter.shouldSnapshotData(true, false) &&
      !this.options.snapshotter.shouldSnapshotSchema(true, false)) {
      if (this.options.snapshotMode === 'when-needed') {
        const slotState = await replicationSlotResumeState(this.options, checkpoint.lsn, true);
        if (slotState.state === 'available') {
          checkpoint = await this.applyResumePosition(checkpoint, slotState);
          this.log('info', `Resuming PostgreSQL capture from ${checkpoint.lsn}`);
          if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
          await this.prepareCaptureConfiguration();
          this.tableKeyColumns = await loadPublicationTableKeys(this.options);
          return await this.updateCheckpointIdentity(checkpoint);
        }
        const cause = slotState.state === 'missing'
          ? 'the replication slot is missing'
          : slotState.reason === 'wal-lost'
            ? 'PostgreSQL reports that the required WAL has been lost'
            : 'the replication slot has advanced beyond the saved checkpoint';
        this.log('warn', `The saved PostgreSQL position is unavailable because ${cause}; taking a fresh snapshot`);
        if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
        await this.prepareCaptureConfiguration();
        publicationPrepared = true;
        if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
        if (slotState.state === 'unavailable') await dropReplicationSlot(this.options);
        checkpoint = null;
      } else {
        let slotValidated = false;
        if (this.options.offsetMismatchStrategy !== 'no_validation') {
          const slotState = await replicationSlotResumeState(this.options, checkpoint.lsn);
          if (slotState.state === 'missing') {
            throw new SourceError(
              `Replication slot ${this.options.slotName} is missing; the saved checkpoint can no longer be resumed`,
            );
          }
          if (slotState.state === 'unavailable') {
            throw new SourceError(
              `Replication slot ${this.options.slotName} cannot resume the saved checkpoint because PostgreSQL reports that required WAL has been lost`,
            );
          }
          checkpoint = await this.applyResumePosition(checkpoint, slotState);
          slotValidated = true;
        }
        this.log('info', `Resuming PostgreSQL capture from ${checkpoint.lsn}`);
        if (!slotValidated && !await replicationSlotMatchesConnector(this.options)) {
          throw new SourceError(
            `Replication slot ${this.options.slotName} is missing; the saved checkpoint can no longer be resumed`,
          );
        }
        if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
        await this.prepareCaptureConfiguration();
        this.tableKeyColumns = await loadPublicationTableKeys(this.options);
        return await this.updateCheckpointIdentity(checkpoint);
      }
    }

    let existingSlotLsn: string | null = null;
    if (checkpoint === null) {
      if (this.options.snapshotMode === 'when-needed') {
        const slotState = await replicationSlotResumeState(this.options, null);
        if (slotState.state !== 'missing') {
          this.log('info', `Replacing inactive PostgreSQL slot ${this.options.slotName} because no checkpoint is available`);
          if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
          if (!publicationPrepared) await this.prepareCaptureConfiguration();
          publicationPrepared = true;
          if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
          await dropReplicationSlot(this.options);
        }
      } else if (await replicationSlotMatchesConnector(this.options)) {
        // A connector that was killed during its first snapshot leaves its slot behind.
        const slotState = await replicationSlotResumeState(this.options, null);
        if (slotState.state === 'available') existingSlotLsn = slotState.slotLsn ?? null;
        if (existingSlotLsn === null) {
          throw new SourceError(`PostgreSQL reports no position for replication slot ${this.options.slotName}`);
        }
        this.log('warn', `PostgreSQL slot ${this.options.slotName} exists, but no position is saved; ` +
          (snapshotData ? 'taking a new snapshot and streaming from there' : `streaming from the position of the slot, ${existingSlotLsn}`));
      }
    } else {
      if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
      await this.prepareCaptureConfiguration();
      publicationPrepared = true;
      if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
      await dropReplicationSlot(this.options);
    }

    if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
    if (!publicationPrepared) await this.prepareCaptureConfiguration();
    const captureTarget = this.options.pluginName === 'pgoutput'
      ? `publication ${this.options.publicationName}`
      : 'configured PostgreSQL tables';
    if (snapshotData || snapshotSchema) {
      this.log('info', `Taking an initial snapshot from ${captureTarget}`);
      checkpoint = await this.createSnapshot(signal, snapshotData, snapshotSchema, existingSlotLsn);
      this.log('info', 'Initial snapshot completed');
    } else {
      this.log('info', `Starting without a snapshot from ${captureTarget}`);
      this.tableKeyColumns = await loadPublicationTableKeys(this.options);
      checkpoint = await this.createStreamingCheckpoint(existingSlotLsn);
    }
    return checkpoint;
  }

  private async prepareCaptureConfiguration(): Promise<void> {
    await preparePublication(this.options);
    const failures = await applyReplicaIdentityOverrides(this.options);
    for (const failure of failures) {
      this.log('warn', `Could not set PostgreSQL replica identity for ${failure.table}: ${failure.message}`);
    }
  }

  private async executeRun(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return;
    if (!this.options.snapshotter.shouldStream() &&
      !this.options.snapshotter.shouldSnapshotData(false, false) &&
      !this.options.snapshotter.shouldSnapshotSchema(false, false)) return;
    try {
      this.checkpoint = await this.initializeWithRetry(signal);
      if (this.checkpoint === null) return;
      if (!this.options.snapshotter.shouldStream()) {
        this.log('info', `Initial-only snapshot saved at ${this.checkpoint.lsn}; the next run will resume streaming`);
        return;
      }
      await this.stream(signal);
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }

  private async initializeWithRetry(signal: AbortSignal): Promise<Checkpoint | null> {
    let retries = 0;
    while (!signal.aborted) {
      try {
        return await this.initialize(signal);
      } catch (error) {
        if (signal.aborted) return null;
        if (!isRetryableSourceError(error)) throw error;
        if (retries >= this.options.reconnect.maxRetries) {
          throw new SourceError(`PostgreSQL startup stopped after ${retries} retries`, { cause: error });
        }
        const delay = reconnectDelay(retries, this.options.reconnect.initialDelayMs, this.options.reconnect.maxDelayMs);
        this.log('warn', `PostgreSQL startup failed with a retryable error (${describeError(error)}); retrying in ${delay} ms`);
        retries += 1;
        await wait(delay, signal);
      }
    }
    return null;
  }

  private async createSnapshot(
    signal: AbortSignal,
    snapshotData = true,
    snapshotSchema = true,
    existingSlotLsn: string | null = null,
  ): Promise<Checkpoint> {
    let transaction: PostgresSnapshotTransaction | undefined;
    try {
      if (this.options.snapshotDelayMs > 0) {
        this.log('info', `Waiting ${this.options.snapshotDelayMs} ms before starting PostgreSQL snapshot`);
        await wait(this.options.snapshotDelayMs, signal);
        if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
      }
      const exportsSnapshot = this.options.snapshotIsolationMode === 'serializable' ||
        this.options.snapshotIsolationMode === 'repeatable-read';
      let slot: ReplicationSlot;
      if (existingSlotLsn === null) {
        slot = await createReplicationSlot(this.options, exportsSnapshot, this.serverVersion);
      } else {
        // Without a data snapshot, the slot is the only source of the changes since its position.
        const position = snapshotData ? await visibleWalPosition(this.options, this.serverVersion, signal) : existingSlotLsn;
        slot = { consistentPoint: position, snapshotName: null };
        transaction = await beginPostgresSnapshotTransaction(this.options, this.serverVersion, signal);
      }
      const startingCheckpoint = this.makeCheckpoint(slot.consistentPoint, false);
      try {
        await this.offsetStore.save(startingCheckpoint);
      } catch (error) {
        await closeReplicationSlotConnection(slot);
        if (existingSlotLsn === null) await dropReplicationSlot(this.options).catch(() => undefined);
        throw error;
      }

      this.tableKeyColumns = await snapshotPublication(
        this.options,
        slot,
        this.sink,
        signal,
        this.logger,
        snapshotData,
        snapshotSchema,
        transaction,
      );
      const completedCheckpoint = { ...startingCheckpoint, snapshotCompleted: true };
      await this.offsetStore.save(completedCheckpoint);
      this.options.snapshotter.snapshotCompleted?.();
      return completedCheckpoint;
    } catch (error) {
      this.options.snapshotter.snapshotAborted?.();
      throw error;
    } finally {
      await transaction?.finish(false).catch(() => undefined);
    }
  }

  private async createRecoverySnapshot(
    checkpoint: Checkpoint,
    slotLsn: string,
    signal: AbortSignal,
    snapshotData: boolean,
    snapshotSchema: boolean,
  ): Promise<Checkpoint> {
    if (this.options.snapshotDelayMs > 0) {
      this.log('info', `Waiting ${this.options.snapshotDelayMs} ms before starting PostgreSQL snapshot`);
      await wait(this.options.snapshotDelayMs, signal);
      if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
    }
    const transaction = await beginPostgresSnapshotTransaction(this.options, this.serverVersion, signal);
    let snapshotStarted = false;
    try {
      await this.stream(signal, transaction.stoppingLsn);
      if (signal.aborted) throw signal.reason ?? new Error('Capture was stopped');
      const durableCheckpoint = this.checkpoint ?? checkpoint;
      const startingCheckpoint = { ...durableCheckpoint, snapshotCompleted: false };
      await this.offsetStore.save(startingCheckpoint);
      this.checkpoint = startingCheckpoint;
      snapshotStarted = true;
      this.tableKeyColumns = await snapshotPublication(
        this.options,
        { consistentPoint: slotLsn, snapshotName: null },
        this.sink,
        signal,
        this.logger,
        snapshotData,
        snapshotSchema,
        transaction,
      );
      const completedCheckpoint = { ...startingCheckpoint, snapshotCompleted: true };
      await this.offsetStore.save(completedCheckpoint);
      this.checkpoint = completedCheckpoint;
      this.options.snapshotter.snapshotCompleted?.();
      this.log('info', 'PostgreSQL recovery snapshot completed');
      return completedCheckpoint;
    } catch (error) {
      if (snapshotStarted) this.options.snapshotter.snapshotAborted?.();
      throw error;
    } finally {
      await transaction.finish(false).catch(() => undefined);
    }
  }

  private async createStreamingCheckpoint(existingSlotLsn: string | null): Promise<Checkpoint> {
    if (existingSlotLsn !== null) {
      const checkpoint = this.makeCheckpoint(existingSlotLsn, true);
      await this.offsetStore.save(checkpoint);
      return checkpoint;
    }
    const slot = await createReplicationSlot(this.options, false, this.serverVersion);
    const checkpoint = this.makeCheckpoint(slot.consistentPoint, true);
    try {
      await this.offsetStore.save(checkpoint);
    } catch (error) {
      await closeReplicationSlotConnection(slot);
      await dropReplicationSlot(this.options).catch(() => undefined);
      throw error;
    }
    await closeReplicationSlotConnection(slot);
    return checkpoint;
  }

  private async stream(signal: AbortSignal, stopAtLsn?: string): Promise<void> {
    let streamRetries = 0;
    let slotRetries = 0;
    while (!signal.aborted) {
      const checkpoint = this.checkpoint;
      if (checkpoint === null) throw new SourceError('PostgreSQL connector has no checkpoint');
      if (stopAtLsn !== undefined && compareLsns(checkpoint.lsn, stopAtLsn) >= 0) return;
      const attempt: StreamAttempt = { subscriptionRequested: false, startedAt: null };
      try {
        await this.streamOnce(checkpoint, signal, attempt, stopAtLsn);
        if (signal.aborted) return;
        if (stopAtLsn !== undefined && this.checkpoint !== null &&
          compareLsns(this.checkpoint.lsn, stopAtLsn) >= 0) return;
        throw new Error('PostgreSQL replication stream ended unexpectedly');
      } catch (error) {
        if (signal.aborted) return;
        if (await this.refreshWhenNeededSlotBeforeStreaming(checkpoint, error, attempt, signal)) {
          streamRetries = 0;
          slotRetries = 0;
          continue;
        }
        if (error instanceof DebeziumError && !isRetryableSourceError(error)) throw error;
        if (!isRetryableReplicationError(error)) {
          throw new SourceError('PostgreSQL rejected the replication connection with a non-retryable error', {
            cause: error,
          });
        }
        if (attempt.startedAt !== null && Date.now() - attempt.startedAt >= RECONNECT_BACKOFF_RESET_AFTER_MS) {
          streamRetries = 0;
          this.log('info', 'Reconnect backoff reset after a healthy minute of streaming');
        }
        let delay: number;
        if (attempt.startedAt === null) {
          if (slotRetries >= this.options.slotMaxRetries) {
            throw new SourceError(`PostgreSQL replication slot connection stopped after ${slotRetries} retries`, { cause: error });
          }
          delay = this.options.slotRetryDelayMs;
          slotRetries += 1;
        } else {
          slotRetries = 0;
          if (streamRetries >= this.options.reconnect.maxRetries) {
            throw new SourceError(`PostgreSQL replication stopped after ${streamRetries} retries`, { cause: error });
          }
          delay = reconnectDelay(
            streamRetries,
            this.options.reconnect.initialDelayMs,
            this.options.reconnect.maxDelayMs,
          );
          streamRetries += 1;
        }
        const reason = describeError(error);
        this.log('warn', `PostgreSQL replication stopped with a retryable error (${reason}); retrying in ${delay} ms`);
        await wait(delay, signal);
      }
    }
  }

  private async streamOnce(
    checkpoint: Checkpoint,
    signal: AbortSignal,
    attempt: StreamAttempt,
    stopAtLsn?: string,
  ): Promise<void> {
    if (signal.aborted) return;
    const metadataClient: { current: Client | null } = { current: null };
    let metadataFailure: Error | null = null;
    let onMetadataFailure: ((error: unknown) => void) | undefined;
    const getMetadataClient = async (): Promise<Client> => {
      if (metadataClient.current !== null) return metadataClient.current;
      metadataClient.current = new optionalPg.Client(createPgClientConfig(this.options.connection));
      // An idle pg client emits connection failures outside query promises.
      metadataClient.current.on('error', (error) => {
        metadataFailure = error;
        onMetadataFailure?.(error);
      });
      await metadataClient.current.connect();
      await configurePgClientSession(metadataClient.current);
      return metadataClient.current;
    };
    let typeMappings: PostgresTypeMappings;
    try {
      typeMappings = await loadPublicationPostgresTypeMappings(
        await getMetadataClient(),
        this.options,
      );
      if (metadataFailure !== null) throw metadataFailure;
    } catch (error) {
      await metadataClient.current?.end().catch(() => undefined);
      throw error;
    }
    const durableLsn = (): string | undefined => this.checkpoint?.lsn;
    class DurableReplicationService extends optionalPgLogicalReplication.LogicalReplicationService {
      override acknowledge(lsn: string, ping = false): Promise<boolean> {
        const checkpointLsn = durableLsn();
        if (checkpointLsn === undefined) return Promise.resolve(false);
        return super.acknowledge(compareLsns(lsn, checkpointLsn) > 0 ? checkpointLsn : lsn, ping);
      }
    }
    const service = new DurableReplicationService(createPgClientConfig(this.options.connection), {
      acknowledge: {
        auto: false,
        timeoutSeconds: this.options.lsnFlushMode === 'connector_and_driver'
          ? Math.max(1, Math.ceil(this.options.statusUpdateIntervalMs / 1_000))
          : 0,
      },
      flowControl: { enabled: true },
    });
    const supportsLogicalMessages = this.serverVersion >= 140_000;
    const pluginOptions: Pgoutput.Options = {
      protoVersion: 1,
      publicationNames: [this.options.publicationName],
      messages: supportsLogicalMessages,
    };
    const tableKeyColumns = new Map(this.tableKeyColumns);
    const typeMappingsByRelation = new Map<string, PostgresTypeMappings>();
    const decoderbufsRelations = new Map<string, Promise<Pgoutput.MessageRelation | null>>();
    const builder = new PgoutputRecordBuilder(this.options, checkpoint.lsn, tableKeyColumns, typeMappings);
    this.activeService = service;
    service.once('start', () => {
      attempt.startedAt = Date.now();
      this.log('info', `PostgreSQL replication streaming from ${checkpoint.lsn}`);
      this.streamingReady = true;
      this.startPendingIncrementalSnapshot();
    });
    let firstFailure: unknown;
    let hasFailure = false;
    let reachedStoppingLsn = false;
    const pendingCallbacks = new Set<Promise<void>>();
    let callbackQueue = Promise.resolve();
    let rejectFailure: (error: unknown) => void = () => undefined;
    const failure = new Promise<never>((_resolve, reject) => {
      rejectFailure = reject;
    });
    const fail = (error: unknown): void => {
      if (hasFailure) return;
      hasFailure = true;
      this.streamingReady = false;
      firstFailure = error;
      rejectFailure(error);
      void service.stop().catch(() => undefined);
    };
    onMetadataFailure = (error) => fail(new SourceError('PostgreSQL metadata connection failed', { cause: error }));
    if (metadataFailure !== null) onMetadataFailure(metadataFailure);
    let statusUpdateInFlight = false;
    let statusUpdateTimer: ReturnType<typeof setInterval> | null = null;
    service.on('start', () => {
      if (statusUpdateTimer !== null || this.options.lsnFlushMode !== 'connector') return;
      statusUpdateTimer = setInterval(() => {
        const durableLsn = this.checkpoint?.lsn;
        if (durableLsn === undefined || signal.aborted || service.isStop() || statusUpdateInFlight) return;
        statusUpdateInFlight = true;
        void this.flushReplicationLsn(service, durableLsn, true)
          .catch((error: unknown) => fail(new SourceError('PostgreSQL replication status update failed', { cause: error })))
          .finally(() => { statusUpdateInFlight = false; });
      }, this.options.statusUpdateIntervalMs);
      statusUpdateTimer.unref?.();
    });
    this.streamFailure = fail;
    const pgoutputPlugin = this.options.pluginName === 'pgoutput'
      ? createDebeziumPgoutputPlugin(
        pluginOptions,
        this.options.unavailableValuePlaceholder,
        (error) => fail(new SourceError('Could not parse a PostgreSQL logical replication message', { cause: error })),
        this.options.hstoreHandlingMode,
        this.options.binaryHandlingMode,
        this.options.intervalHandlingMode,
        this.options.decimalHandlingMode,
        this.options.moneyFractionDigits,
        this.options.pgoutputDataFormat,
        this.options.pgoutputOrigin,
        supportsLogicalMessages,
        this.options.slotStreamParams,
      )
      : null;
    const plugin = pgoutputPlugin ?? createDebeziumProtocolBuffersPlugin(this.options.slotStreamParams);
    const trackCallback = (callback: () => Promise<void>): Promise<void> => {
      const operation = callbackQueue.then(async () => {
        if (hasFailure) return;
        await callback();
      });
      callbackQueue = operation.catch((error: unknown) => {
        fail(error);
      });
      pendingCallbacks.add(operation);
      void operation.then(
        () => pendingCallbacks.delete(operation),
        () => pendingCallbacks.delete(operation),
      );
      return operation;
    };
    this.streamCallback = trackCallback;
    let buffered: BufferedStreamingBatch[] = [];
    let bufferedBytes = 0;
    let batchTimer: ReturnType<typeof setTimeout> | null = null;
    const flushBatch = async (): Promise<void> => {
      if (batchTimer !== null) clearTimeout(batchTimer);
      batchTimer = null;
      if (buffered.length === 0) return;
      const batches = buffered;
      buffered = [];
      bufferedBytes = 0;
      await this.persistStreamingBatches(batches, service);
    };
    const flushFromSignal = (): Promise<void> => trackCallback(flushBatch);
    if (this.options.streamingBatchSize > 1) this.streamingBatchFlush = flushFromSignal;
    const acceptBatch = async (batch: CommittedBatch): Promise<void> => {
      if (this.options.streamingBatchSize === 1) {
        await this.persistAndAcknowledge(batch, service);
        return;
      }
      const bytes = batch.bufferedBytes;
      const canBatch = bytes !== undefined && bytes <= this.options.streamingBatchMaxBytes && !this.options.readOnly &&
        this.streamingBatchSuspensions === 0 && !this.incrementalContext.snapshotRunning &&
        this.incrementalSnapshotRun === null && this.incrementalWindowCollection === null &&
        (this.options.signalDataCollections.length === 0 ||
          !batch.records.some((record) => this.signalFromRecord(record) !== null));
      if (!canBatch) {
        await flushBatch();
        await this.persistAndAcknowledge(batch, service);
        return;
      }
      const previousLsn = buffered.at(-1)?.batch.lsn ?? this.checkpoint?.lsn;
      if (previousLsn === undefined || compareLsns(batch.lsn, previousLsn) < 0) {
        throw new SourceError(`PostgreSQL returned an older LSN ${batch.lsn} after ${previousLsn ?? 'no checkpoint'}`);
      }
      if (bufferedBytes + bytes > this.options.streamingBatchMaxBytes) await flushBatch();
      if (batch.txId !== undefined) this.lastTransactionId = BigInt(batch.txId);
      buffered.push({ batch, sourceOffset: this.sourceOffsetFor(batch.lsn, 'false') });
      bufferedBytes += bytes;
      if (buffered.length >= this.options.streamingBatchSize) {
        await flushBatch();
      } else if (batchTimer === null) {
        batchTimer = setTimeout(() => {
          batchTimer = null;
          void trackCallback(flushBatch).catch(() => undefined);
        }, this.options.streamingBatchIntervalMs);
        batchTimer.unref?.();
      }
    };
    let lastProgressLogAt = 0;
    const reportProgress = (lsn: string): void => {
      const now = Date.now();
      if (now - lastProgressLogAt < 60_000) return;
      lastProgressLogAt = now;
      this.log('info', `PostgreSQL replication is healthy through durable LSN ${lsn}`);
    };
    service.on('error', (error) => {
      if (!reachedStoppingLsn) fail(error);
    });
    let idleLsn: string | null = null;
    let heartbeatInFlight = false;
    let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
    const sendHeartbeat = async (): Promise<void> => {
      await this.runHeartbeatAction(getMetadataClient);
      // A position between transactions is safe to confirm, which lets PostgreSQL drop WAL of other tables.
      if (builder.inTransaction) return;
      await flushBatch();
      const durable = this.checkpoint?.lsn;
      if (durable === undefined) return;
      const heartbeat = builder.takeHeartbeat();
      if (heartbeat === null) return;
      const lsn = idleLsn !== null && compareLsns(idleLsn, durable) > 0 ? idleLsn : durable;
      await this.persistAndAcknowledge({ records: [heartbeat], lsn }, service);
    };
    service.on('start', () => {
      if (heartbeatTimer !== null || this.options.heartbeatIntervalMs === 0 || stopAtLsn !== undefined) return;
      heartbeatTimer = setInterval(() => {
        if (heartbeatInFlight || signal.aborted || service.isStop()) return;
        heartbeatInFlight = true;
        void trackCallback(sendHeartbeat).catch(() => undefined).finally(() => { heartbeatInFlight = false; });
      }, this.options.heartbeatIntervalMs);
      heartbeatTimer.unref?.();
    });
    service.on('data', (frameLsn: string, sourceMessage: unknown) => trackCallback(async () => {
      try {
        const message = this.options.pluginName === 'decoderbufs'
          ? await decodeDecoderbufsMessage(
            sourceMessage,
            frameLsn,
            async (schema, table, refresh = false) => {
              const identity = JSON.stringify([schema, table]);
              if (refresh) decoderbufsRelations.delete(identity);
              let relation = decoderbufsRelations.get(identity);
              if (relation === undefined) {
                relation = (async () => {
                  const client = await getMetadataClient();
                  const loaded = await loadPublicationRelationMetadata(
                    client,
                    this.options,
                    schema,
                    table,
                  );
                  if (loaded === null) return null;
                  let keys = tableKeyColumns.get(identity);
                  if (keys === undefined) {
                    keys = await loadTableKeyColumns(
                      client,
                      schema,
                      table,
                      loaded.columns.map((column) => column.name),
                    );
                    tableKeyColumns.set(identity, keys);
                    this.tableKeyColumns = tableKeyColumns;
                  }
                  const described = { ...loaded, keyColumns: [...keys] };
                  builder.describeRelation(described, await loadPostgresTableDescription(
                    client,
                    this.options,
                    schema,
                    table,
                    loaded.columns.map((column) => column.typeOid),
                  ));
                  return described;
                })();
                decoderbufsRelations.set(identity, relation);
              }
              return await relation;
            },
            this.options,
            typeMappings,
          )
          : sourceMessage as Pgoutput.Message;
        if (message === null) return;
        if (message.tag === 'relation') {
          const relation = message;
          const client = await getMetadataClient();
          const description = await loadPostgresTableDescription(
            client,
            this.options,
            relation.schema,
            relation.name,
            relation.columns.map((column) => column.typeOid),
          );
          const relationTypeMappings = description.typeMappings;
          typeMappingsByRelation.set(JSON.stringify([relation.schema, relation.name]), relationTypeMappings);
          configureRelationTextParsers(
            relation,
            relationTypeMappings,
            this.options.hstoreHandlingMode,
            this.options.binaryHandlingMode,
            this.options.intervalHandlingMode,
            this.options.decimalHandlingMode,
            this.options.moneyFractionDigits,
          );
          const keys = await loadTableKeyColumns(
            client,
            relation.schema,
            relation.name,
            relation.columns.map((column) => column.name),
          );
          tableKeyColumns.set(JSON.stringify([relation.schema, relation.name]), keys);
          this.tableKeyColumns = tableKeyColumns;
          builder.describeRelation(relation, description);
        }
        if (message.tag === 'insert' || message.tag === 'update' || message.tag === 'delete') {
          const relationIdentity = JSON.stringify([message.relation.schema, message.relation.name]);
          const relationTypeMappings = typeMappingsByRelation.get(relationIdentity) ?? typeMappings;
          if (pgoutputPlugin !== null) {
            parsePostgresTextValues(message);
            pgoutputPlugin.reparseBinaryValues(message, relationTypeMappings);
          }
        }
        const action = builder.process(frameLsn, message);
        if (action === null) return;
        if (isTransactionChunk(action)) {
          await flushBatch();
          await this.deliverChunk(action);
          return;
        }
        await acceptBatch(action);
        reportProgress(this.checkpoint?.lsn ?? checkpoint.lsn);
        if (stopAtLsn !== undefined && compareLsns(action.lsn, stopAtLsn) >= 0) {
          await flushBatch();
          reachedStoppingLsn = true;
          void service.stop().catch(() => undefined);
        }
      } catch (error) {
        fail(error);
      }
    }));
    service.on('heartbeat', (lsn, _timestamp, shouldRespond) => trackCallback(async () => {
      if (stopAtLsn !== undefined && compareLsns(lsn, stopAtLsn) >= 0) {
        await flushBatch();
        reachedStoppingLsn = true;
        void service.stop().catch(() => undefined);
        return;
      }
      if (!builder.inTransaction) idleLsn = lsn;
      const durableLsn = this.checkpoint?.lsn;
      if (durableLsn === undefined) return;
      reportProgress(durableLsn);
      try {
        await this.advanceReadOnlySnapshotOnHeartbeat();
        if (shouldRespond && this.options.lsnFlushMode !== 'manual') {
          await this.flushReplicationLsn(service, durableLsn, true);
        }
      } catch (error) {
        fail(error);
      }
    }));

    const stop = stopOnAbort(signal, service);
    let subscription: Promise<'stopped'> | null = null;
    try {
      attempt.subscriptionRequested = true;
      subscription = service.subscribe(plugin, this.options.slotName, checkpoint.lsn).then(() => {
        if (signal.aborted) return 'stopped' as const;
        if (reachedStoppingLsn) return 'stopped' as const;
        if (hasFailure) throw firstFailure;
        throw new Error('PostgreSQL replication stream ended unexpectedly');
      });
      const outcome = await Promise.race([subscription, failure, stop.promise]);
      if (outcome === 'stopped') return;
    } finally {
      onMetadataFailure = undefined;
      if (batchTimer !== null) clearTimeout(batchTimer);
      if (this.streamingBatchFlush === flushFromSignal) this.streamingBatchFlush = null;
      if (statusUpdateTimer !== null) clearInterval(statusUpdateTimer);
      if (heartbeatTimer !== null) clearInterval(heartbeatTimer);
      stop.cleanup();
      await service.destroy().catch(() => undefined);
      await subscription?.catch(() => undefined);
      await Promise.allSettled([...pendingCallbacks]);
      await metadataClient.current?.end().catch(() => undefined);
      this.streamingReady = false;
      if (this.streamFailure === fail) this.streamFailure = null;
      if (this.streamCallback === trackCallback) this.streamCallback = null;
      if (this.activeService === service) this.activeService = null;
    }
  }

  private async refreshWhenNeededSlotBeforeStreaming(
    checkpoint: Checkpoint,
    error: unknown,
    attempt: StreamAttempt,
    signal: AbortSignal,
  ): Promise<boolean> {
    if (this.options.snapshotMode !== 'when-needed' || !attempt.subscriptionRequested ||
      attempt.startedAt !== null || !isReplicationSlotStartError(error)) return false;

    const slotState = await replicationSlotResumeState(this.options, checkpoint.lsn);
    if (slotState.state === 'available') {
      const resumedCheckpoint = await this.applyResumePosition(checkpoint, slotState);
      if (resumedCheckpoint.lsn !== checkpoint.lsn) {
        this.checkpoint = resumedCheckpoint;
        return true;
      }
      return false;
    }
    const reason = slotState.state === 'missing'
      ? 'the replication slot is missing'
      : slotState.reason === 'wal-lost'
        ? 'PostgreSQL reports that the required WAL has been lost'
        : 'the replication slot has advanced beyond the saved checkpoint';
    this.log('warn', `The PostgreSQL replication start was rejected because ${reason}; taking a fresh snapshot`);
    this.checkpoint = await this.initializeWithRetry(signal);
    return true;
  }

  private async applyResumePosition(
    checkpoint: Checkpoint,
    slotState: Extract<Awaited<ReturnType<typeof replicationSlotResumeState>>, { readonly state: 'available' }>,
  ): Promise<Checkpoint> {
    if (slotState.slotAdvance === 'unsupported') {
      this.log('info', 'PostgreSQL does not support pg_replication_slot_advance(); resuming from the saved offset');
    } else if (slotState.slotAdvance === 'forbidden') {
      this.log('warn', 'PostgreSQL denied pg_replication_slot_advance(); resuming from the saved offset');
    }
    if (slotState.resumeLsn === undefined || slotState.resumeLsn === checkpoint.lsn) return checkpoint;
    const updated = { ...checkpoint, lsn: slotState.resumeLsn };
    await this.offsetStore.save(updated);
    this.log('info', `Reconciled PostgreSQL resume position to ${updated.lsn}`);
    return updated;
  }

  private async persistStreamingBatches(
    batches: readonly BufferedStreamingBatch[],
    service: LogicalReplicationService,
  ): Promise<void> {
    const current = this.checkpoint;
    const last = batches.at(-1);
    if (current === null || last === undefined) throw new SourceError('PostgreSQL connector has no checkpoint or batch');
    if (compareLsns(last.batch.lsn, current.lsn) < 0) {
      throw new SourceError(`PostgreSQL returned an older LSN ${last.batch.lsn} after ${current.lsn}`);
    }
    const records: ChangeRecord[] = [];
    const sourceOffsets: SourceOffset[] = [];
    for (const { batch, sourceOffset } of batches) {
      for (const record of batch.records) {
        records.push(record);
        sourceOffsets.push(sourceOffset);
      }
    }
    // Filtered transactions can advance the checkpoint without delivering a record.
    const sourceOffset = sourceOffsets.at(-1);
    if (sourceOffset !== undefined) {
      await this.sink.writeBatch(records, { sourceOffset, sourceOffsets });
    }
    const checkpoint = { ...current, lsn: last.batch.lsn };
    await this.offsetStore.save(checkpoint);
    this.checkpoint = checkpoint;
    this.lastSourceOffset = last.sourceOffset;
    if (this.options.lsnFlushMode !== 'manual') {
      await this.flushReplicationLsn(service, last.batch.lsn);
    }
  }

  private async persistAndAcknowledge(
    batch: CommittedBatch,
    service: LogicalReplicationService,
  ): Promise<void> {
    const current = this.checkpoint;
    if (current === null) throw new SourceError('PostgreSQL connector has no checkpoint');
    if (compareLsns(batch.lsn, current.lsn) < 0) {
      throw new SourceError(`PostgreSQL returned an older LSN ${batch.lsn} after ${current.lsn}`);
    }
    const chunksReady = await this.deliver(batch.records, batch.txId, () => this.sourceOffsetFor(batch.lsn, 'false'));
    const checkpoint = { ...current, lsn: batch.lsn };
    await this.offsetStore.save(checkpoint);
    this.checkpoint = checkpoint;
    this.lastSourceOffset = this.sourceOffsetFor(batch.lsn, 'false');
    if (this.options.lsnFlushMode !== 'manual') {
      await this.flushReplicationLsn(service, batch.lsn);
    }
    if (chunksReady) this.continueReadOnlySnapshot(BigInt(batch.txId!));
  }

  private async runHeartbeatAction(getClient: () => Promise<Client>): Promise<void> {
    const query = this.options.heartbeatActionQuery;
    if (query === null) return;
    const client = await getClient();
    try {
      await client.query(query);
    } catch (error) {
      if (isRetryableReplicationError(error)) throw error;
      this.log('warn', `PostgreSQL rejected the heartbeat action query (${describeError(error)})`);
    }
  }

  /**
   * Delivers part of a transaction that is still being read. The position stays at the last commit, so a restart
   * before the transaction ends delivers it again from its first event.
   */
  private async deliverChunk(chunk: TransactionChunk): Promise<void> {
    const current = this.checkpoint;
    if (current === null) throw new SourceError('PostgreSQL connector has no checkpoint');
    await this.deliver(chunk.records, chunk.txId, () => this.sourceOffsetFor(current.lsn, 'false'));
  }

  private async deliver(
    records: readonly ChangeRecord[],
    txId: number | undefined,
    currentOffset: () => SourceOffset,
  ): Promise<boolean> {
    let chunksReady = false;
    const pending: ChangeRecord[] = [];
    const snapshotEvents: ChangeRecord[] = [];
    const flush = async (): Promise<void> => {
      if (pending.length === 0) return;
      const sourceOffset = currentOffset();
      await this.sink.writeBatch(pending.splice(0), { sourceOffset });
      this.lastSourceOffset = sourceOffset;
    };
    if (txId !== undefined) this.lastTransactionId = BigInt(txId);
    for (const record of records) {
      if (!this.options.readOnly) this.deduplicateIncrementalWindow(record);
      const signal = this.signalFromRecord(record);
      if (signal === null) {
        pending.push(record);
        if (this.options.readOnly) snapshotEvents.push(record);
        continue;
      }
      await flush();
      await this.processTableSignal(signal.signal, currentOffset());
      if (signal.emitRecord) {
        pending.push(record);
        if (this.options.readOnly) snapshotEvents.push(record);
      }
    }
    if (this.options.readOnly) {
      await this.incrementalSnapshotRun;
      if (txId !== undefined) {
        chunksReady = await this.processReadOnlySnapshotTransaction(BigInt(txId), snapshotEvents, currentOffset());
      }
    }
    await flush();
    return chunksReady;
  }

  private async flushReplicationLsn(
    service: LogicalReplicationService,
    lsn: string,
    ping = false,
  ): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let timedOut = false;
    const timeout = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        timedOut = true;
        reject(new SourceError(`PostgreSQL LSN flush for ${lsn} exceeded ${this.options.lsnFlushTimeoutMs} ms`));
      }, this.options.lsnFlushTimeoutMs);
      timer.unref?.();
    });
    try {
      await Promise.race([service.acknowledge(lsn, ping), timeout]);
    } catch (error) {
      if (!timedOut) throw error;
      if (this.options.lsnFlushTimeoutAction === 'fail') throw error;
      if (this.options.lsnFlushTimeoutAction === 'warn') {
        this.log('warn', `PostgreSQL LSN flush for ${lsn} timed out after ${this.options.lsnFlushTimeoutMs} ms`);
      }
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  private sourceOffsetFor(lsn: string, snapshot: 'false' | 'incremental', row?: number): SourceOffset {
    const offset: Record<string, unknown> = {
      lsn: lsnToBigInt(lsn),
      lsn_proc: lsnToBigInt(lsn),
      lsn_commit: lsnToBigInt(lsn),
      snapshot,
      ...(this.lastTransactionId === null ? {} : { txId: this.lastTransactionId }),
      ...(row === undefined ? {} : { row }),
    };
    return this.incrementalContext.snapshotRunning
      ? this.incrementalContext.store(offset) as SourceOffset
      : Object.freeze(offset);
  }

  private signalFromRecord(record: ChangeRecord): { readonly signal: DebeziumSignal; readonly emitRecord: boolean } | null {
    const value = record.value;
    if (!isRecord(value) || !isRecord(value.source)) return null;
    const schema = value.source.schema;
    const table = value.source.table;
    if (typeof schema !== 'string' || typeof table !== 'string' ||
      !this.options.signalDataCollections.some((collection) => collection.schema === schema && collection.table === table)) {
      return null;
    }
    const emitRecord = createPostgresTableMatcher(this.options)(schema, table);
    const operation = value.op;
    const row = operation === 'd'
      ? isRecord(value.before) ? value.before : null
      : isRecord(value.after) ? value.after : null;
    if (row === null || typeof row.id !== 'string' || typeof row.type !== 'string') return null;
    const data = typeof row.data === 'string'
      ? row.data
      : row.data === undefined || row.data === null ? '{}' : JSON.stringify(row.data);
    if (operation === 'd' && row.type === 'snapshot-window-open' && row.id.endsWith('-open')) {
      const id = `${row.id.slice(0, -'-open'.length)}-close`;
      const metadata = parseSignalMetadata(data);
      return {
        signal: Object.freeze({
          id,
          type: 'snapshot-window-close',
          data: JSON.stringify({ ...metadata, closeWindowTimestamp: new Date().toISOString() }),
        }),
        emitRecord,
      };
    }
    if (operation !== 'c' && operation !== 'u') return null;
    return {
      signal: Object.freeze({ id: row.id, type: row.type, data }),
      emitRecord,
    };
  }

  /** Anyone who can write a signal row could stop the capture if mistakes in it were errors. */
  private async processTableSignal(signal: DebeziumSignal, sourceOffset: SourceOffset): Promise<void> {
    const command = parseStandardSignalCommand(signal) ?? undefined;
    if (command?.action === 'snapshot-window-open' || command?.action === 'snapshot-window-close') {
      await this.processSignal(signal, command, sourceOffset);
      return;
    }
    try {
      await this.processSignal(signal, command, sourceOffset);
    } catch (error) {
      warnIgnoredSignal(signal, error);
    }
  }

  private async processSignal(
    signal: DebeziumSignal,
    command?: StandardSignalCommand,
    sourceOffset: SourceOffset | null = this.lastSourceOffset,
  ): Promise<void> {
    const parsed = command ?? parseStandardSignalCommand(signal) ?? undefined;
    if (parsed === undefined) return rejectUnreadableSignal(signal);
    if (parsed.action === 'execute-snapshot') {
      if (parsed.type !== 'INCREMENTAL') {
        throw new SourceError('PostgreSQL signal snapshots support type=INCREMENTAL');
      }
      if (this.options.signalDataCollections.length === 0 && !this.options.readOnly) {
        throw new SourceError('PostgreSQL incremental snapshots require signal.data.collection');
      }
      const collections = this.expandSnapshotCollections(parsed.dataCollections);
      if (collections.length === 0) {
        throw new SourceError('The PostgreSQL incremental snapshot signal did not match captured tables');
      }
      this.incrementalContext.addDataCollectionNamesToSnapshot(
        signal.id,
        collections,
        parsed.additionalConditions,
        parsed.surrogateKey ?? '',
      );
      this.startPendingIncrementalSnapshot();
      return;
    }
    if (parsed.action === 'stop-snapshot') {
      for (const pattern of parsed.dataCollections ?? []) compileSnapshotPattern(pattern);
      this.incrementalContext.requestSnapshotStop(parsed.dataCollections);
      if (this.incrementalSnapshotRun === null) this.applySnapshotStopRequests();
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
    if (parsed.action === 'snapshot-window-open') {
      if (this.incrementalContext.openWindow(signal.id)) {
        this.incrementalWindow.clear();
        this.incrementalChangedKeys.clear();
      }
      this.watermarkWaiters.get(signal.id)?.();
      return;
    }
    if (parsed.action === 'snapshot-window-close') {
      await this.processSnapshotWindowClose(signal.id, sourceOffset);
    }
  }

  private startPendingIncrementalSnapshot(): void {
    if (!this.streamingReady || this.incrementalSnapshotRun !== null ||
      this.readOnlySnapshotWindow !== null ||
      !this.incrementalContext.snapshotRunning || this.incrementalContext.snapshotPaused ||
      this.taskSignal === null || this.taskSignal.aborted || this.closed) return;
    let tracked: Promise<void>;
    tracked = this.runIncrementalSnapshot().catch((error: unknown) => {
      if (this.taskSignal?.aborted) return;
      this.log('warn', `PostgreSQL incremental snapshot failed: ${describeError(error)}`);
      const failure = new SourceError('PostgreSQL incremental snapshot failed', { cause: error });
      this.streamFailure?.(failure);
    }).finally(() => {
      if (this.incrementalSnapshotRun === tracked) this.incrementalSnapshotRun = null;
      if (!this.taskSignal?.aborted && this.incrementalContext.snapshotRunning &&
        !this.incrementalContext.snapshotPaused && !this.options.readOnly) this.startPendingIncrementalSnapshot();
    });
    this.incrementalSnapshotRun = tracked;
  }

  private async runIncrementalSnapshot(): Promise<void> {
    const signal = this.taskSignal;
    if (signal === null) return;
    const client = new optionalPg.Client({
      ...createPgClientConfig(this.options.connection),
      types: createPostgresSnapshotTypeOverrides(),
    });
    // A connection lost while the chunk waits for the stream also fails the next query.
    client.on('error', () => undefined);
    this.incrementalSnapshotConnection = client;
    try {
      await client.connect();
      await configurePgClientSession(client);
      if (this.options.readOnly && !this.readOnlySnapshotPrepared) {
        this.lastTransactionId = await readCurrentPostgresTransactionId(client) ?? this.lastTransactionId;
        this.readOnlySnapshotPrepared = true;
      }
      let definitionReloaded = false;
      while (!signal.aborted && !this.closed && this.incrementalContext.snapshotRunning &&
        !this.incrementalContext.snapshotPaused && this.readOnlySnapshotWindow === null) {
        const current = this.incrementalContext.currentDataCollection;
        if (current === null) break;
        try {
          await this.readIncrementalSnapshotChunk(client, current, signal);
        } catch (error) {
          if (signal.aborted || this.closed) return;
          this.clearIncrementalWindow();
          const state = postgresSqlState(error);
          if ((state === '42P01' || state === '42703') && !definitionReloaded) {
            // The table or a column was dropped after its definition was read, which the next attempt finds out.
            definitionReloaded = true;
            continue;
          }
          if (!this.incrementalContext.beforeFirstRow || isRetryableReplicationError(error)) throw error;
          warnSkippedSnapshot(current.identifier, error);
          this.completeSnapshotCollection(current);
        }
        definitionReloaded = false;
      }
      if (!this.incrementalContext.snapshotRunning) this.incrementalContext.unsetCorrelationId();
    } finally {
      if (this.incrementalSnapshotConnection === client) this.incrementalSnapshotConnection = null;
      await client.end().catch(() => undefined);
    }
  }

  /** Reads one chunk and waits until the stream has passed it. In read-only mode the stream finishes the chunk later. */
  private async readIncrementalSnapshotChunk(
    client: Client,
    current: IncrementalSnapshotDataCollection<string>,
    signal: AbortSignal,
  ): Promise<void> {
    const identifier = parsePostgresTableIdentifier(current.identifier);
    const prepared = await this.prepareIncrementalSnapshotChunk(client, current, identifier);
    if (prepared === null) {
      this.completeSnapshotCollection(current);
      return;
    }
    const { table, keyColumns, chunkId, readOnlyLow, maximumKey } = prepared;
    this.incrementalWindowCollection = formatPostgresTableIdentifier(identifier.schema, identifier.table);
    this.incrementalWindowTable = table;
    this.incrementalWindowKeyColumns = keyColumns;
    this.incrementalWindow.clear();
    this.incrementalChangedKeys.clear();

    if (!this.options.readOnly) {
      await this.emitSnapshotWatermark(`${chunkId}-open`, 'snapshot-window-open', current, client, signal);
      if (signal.aborted || this.closed) return;
    }
    const timestamp = processingTimestamp();
    const snapshotSource: PostgresSourceMetadata = {
      version: DEBEZIUM_VERSION,
      connector: 'postgresql',
      name: this.options.topicPrefix,
      ts_ms: timestamp.ts_ms,
      ts_us: timestamp.ts_us,
      ts_ns: timestamp.ts_ns,
      snapshot: 'incremental',
      db: this.options.connection.database,
      sequence: null,
      schema: identifier.schema,
      table: identifier.table,
      txId: null,
      lsn: null,
      xmin: null,
      origin: null,
      origin_lsn: null,
    };
    const page = await readIncrementalSnapshotPage(
      client,
      this.options,
      table,
      keyColumns,
      current.additionalCondition,
      this.incrementalContext.chunkEnd,
      maximumKey,
      snapshotSource,
      createPostgresColumnMatcher(this.options.columnIncludeList, this.options.columnExcludeList),
    );
    for (let index = 0; index < page.rows.length; index++) {
      const row = page.rows[index]!;
      const databaseKey = page.keys[index]!;
      const key = keyColumns.map((column) => lookupPostgresRowValue(row, column));
      if (key.some((value) => value === undefined || value === null)) {
        throw new SourceError(`PostgreSQL incremental snapshot row from '${current.identifier}' is missing a key value`);
      }
      const keyId = serializePostgresSnapshotKey(key);
      if (!this.incrementalChangedKeys.has(keyId)) {
        this.incrementalWindow.set(keyId, { row, key: databaseKey, record: page.records[index]! });
      }
    }
    const lastKey = page.keys.at(-1) ?? null;
    const lastChunk = page.rows.length < this.options.incrementalSnapshotChunkSize ||
      lastKey !== null && serializePostgresSnapshotKey(lastKey) === serializePostgresSnapshotKey(maximumKey);
    // The position moves only after the last query of the chunk, so that a lost connection reads the chunk again.
    if (this.options.readOnly) {
      if (page.rows.length === 0) {
        this.completeSnapshotCollection(current);
        return;
      }
      const high = await readCurrentPostgresSnapshot(client);
      this.incrementalContext.nextChunkPosition(lastKey);
      this.readOnlySnapshotWindow = { chunkId, low: readOnlyLow!, high, collection: current, lastChunk };
      return;
    }
    await this.emitSnapshotWatermark(`${chunkId}-close`, 'snapshot-window-close', current, client, signal);
    if (signal.aborted || this.closed) return;
    this.applySnapshotStopRequests();
    if (this.incrementalContext.currentDataCollection !== current) return;
    this.incrementalContext.nextChunkPosition(lastKey);
    if (lastChunk) this.completeSnapshotCollection(current);
  }

  /** Reads what a chunk needs before its first row. Resolves to null when the table has no rows left to read. */
  private async prepareIncrementalSnapshotChunk(
    client: Client,
    current: IncrementalSnapshotDataCollection<string>,
    identifier: { readonly schema: string; readonly table: string },
  ) {
    const table = await loadIncrementalSnapshotTable(client, this.options, identifier.schema, identifier.table);
    if (table === null) {
      warnSkippedSnapshot(current.identifier, 'the table is not in the publication');
      return null;
    }
    const publishedColumns = table.snapshotColumns ?? table.attnames ?? [];
    const knownKeys = this.tableKeyColumns.get(JSON.stringify([identifier.schema, identifier.table]));
    const primaryKeyColumns = knownKeys === undefined || knownKeys.length === 0
      ? await loadTableKeyColumns(client, identifier.schema, identifier.table, publishedColumns)
      : knownKeys;
    const keyColumns = resolvePostgresIncrementalKeyColumns(
      primaryKeyColumns,
      publishedColumns,
      current.surrogateKey,
      current.identifier,
    );
    const chunkId = this.incrementalContext.startNewChunk();
    const readOnlyLow = this.options.readOnly ? await readCurrentPostgresSnapshot(client) : null;
    const maximumKey = this.incrementalContext.maximumKey ??
      await readIncrementalSnapshotMaximumKey(client, table, keyColumns, current.additionalCondition);
    if (maximumKey === null) return null;
    this.incrementalContext.setMaximumKey(maximumKey);
    return { table, keyColumns, chunkId, readOnlyLow, maximumKey };
  }

  private async emitSnapshotWatermark(
    id: string,
    type: 'snapshot-window-open' | 'snapshot-window-close',
    current: IncrementalSnapshotDataCollection<string>,
    client: Client,
    signal: AbortSignal,
  ): Promise<void> {
    const collection = this.options.signalDataCollections[0];
    if (collection === undefined) throw new SourceError('PostgreSQL incremental snapshots require signal.data.collection');
    const waitForEvent = this.waitForWatermark(id, signal);
    try {
      if (type === 'snapshot-window-close' && this.options.incrementalSnapshotWatermarkingStrategy === 'insert_delete') {
        const openId = id.slice(0, -'-close'.length) + '-open';
        await client.query(
          `DELETE FROM ${quoteIdentifier(collection.schema)}.${quoteIdentifier(collection.table)} WHERE ${quoteIdentifier('id')} = $1`,
          [openId],
        );
      } else {
        await client.query(
          `INSERT INTO ${quoteIdentifier(collection.schema)}.${quoteIdentifier(collection.table)} ` +
          `(${quoteIdentifier('id')}, ${quoteIdentifier('type')}, ${quoteIdentifier('data')}) VALUES ($1, $2, $3)`,
          [id, type, this.snapshotWatermarkData(type, current)],
        );
      }
      await waitForEvent;
    } catch (error) {
      this.watermarkWaiters.get(id)?.();
      throw error;
    }
  }

  private snapshotWatermarkData(
    type: 'snapshot-window-open' | 'snapshot-window-close',
    current: IncrementalSnapshotDataCollection<string>,
  ): string {
    if (type === 'snapshot-window-open') {
      const metadata: Record<string, string> = { openWindowTimestamp: new Date().toISOString() };
      if (current.correlationId !== null) metadata.correlationId = current.correlationId;
      metadata.dataCollectionId = current.identifier;
      this.incrementalWindowSignalMetadata = Object.freeze(metadata);
      return JSON.stringify(metadata);
    }
    return JSON.stringify({
      ...(this.incrementalWindowSignalMetadata ?? {}),
      closeWindowTimestamp: new Date().toISOString(),
    });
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

  private async processSnapshotWindowClose(id: string, sourceOffset: SourceOffset | null): Promise<void> {
    if (!this.incrementalContext.closeWindow(id)) {
      this.watermarkWaiters.get(id)?.();
      return;
    }
    const baseOffset = sourceOffset ?? this.lastSourceOffset;
    let rowIndex = 0;
    if (baseOffset !== null && this.incrementalWindowTable !== null) {
      for (const [keyId, entry] of this.incrementalWindow) {
        this.incrementalContext.sendEvent(entry.key);
        const sourceOffsetForRow = this.incrementalContext.snapshotRunning
          ? this.incrementalContext.store({ ...baseOffset, snapshot: 'incremental', row: rowIndex }) as SourceOffset
          : Object.freeze({ ...baseOffset, snapshot: 'incremental', row: rowIndex });
        await this.sink.writeBatch([entry.record], { sourceOffset: sourceOffsetForRow });
        this.lastSourceOffset = sourceOffsetForRow;
        rowIndex++;
        this.incrementalWindow.delete(keyId);
      }
    }
    this.clearIncrementalWindow();
    this.watermarkWaiters.get(id)?.();
  }

  private clearIncrementalWindow(): void {
    this.incrementalWindow.clear();
    this.incrementalChangedKeys.clear();
    this.incrementalWindowCollection = null;
    this.incrementalWindowTable = null;
    this.incrementalWindowKeyColumns = Object.freeze([]);
    this.incrementalWindowSignalMetadata = null;
  }

  /** Resolves to true when chunks can be read without waiting for another transaction. */
  private async processReadOnlySnapshotTransaction(
    transactionId: bigint,
    records: readonly ChangeRecord[],
    sourceOffset: SourceOffset | null,
  ): Promise<boolean> {
    const window = this.readOnlySnapshotWindow;
    if (window === null || this.incrementalContext.currentChunkId !== window.chunkId) return false;
    const isPastLowWatermark = transactionId >= window.low.xmin;
    if (!this.incrementalContext.deduplicationNeeded && isPastLowWatermark) {
      this.incrementalContext.openWindow(window.chunkId);
    }

    const closeAt = window.high.xmax > window.low.xmax ? window.high.xmax : window.low.xmax;
    if (transactionId >= closeAt) {
      await this.finishReadOnlySnapshotChunk(window, sourceOffset);
      return false;
    }

    if (!this.incrementalContext.deduplicationNeeded && !isPastLowWatermark) {
      await this.finishReadOnlySnapshotChunk(window, sourceOffset);
      return true;
    }

    for (const record of records) this.deduplicateIncrementalWindow(record);
    return transactionId <= window.high.xmin;
  }

  private async finishReadOnlySnapshotChunk(
    window: PostgresReadOnlySnapshotWindow,
    sourceOffset: SourceOffset | null,
  ): Promise<void> {
    const baseOffset = sourceOffset ?? this.lastSourceOffset ??
      (this.checkpoint === null ? null : this.sourceOffsetFor(this.checkpoint.lsn, 'false'));
    await this.processSnapshotWindowClose(window.chunkId, baseOffset);
    this.readOnlySnapshotWindow = null;
    this.applySnapshotStopRequests();
    if (window.lastChunk) this.completeSnapshotCollection(window.collection);
    this.startPendingIncrementalSnapshot();
  }

  /** Finishes chunks while no transaction is assigned that the stream has yet to deliver. */
  private continueReadOnlySnapshot(transactionId: bigint): void {
    if (this.readOnlySnapshotQueued || this.streamCallback === null) return;
    this.readOnlySnapshotQueued = true;
    let more = false;
    // Each chunk is a callback of its own, so changes and signals that arrive meanwhile do not wait for the whole table.
    void this.streamCallback(async () => {
      await this.incrementalSnapshotRun;
      const window = this.readOnlySnapshotWindow;
      if (window === null || !this.incrementalContext.snapshotRunning || transactionId !== this.lastTransactionId ||
        transactionId > window.high.xmin || this.taskSignal?.aborted || this.closed) return;
      await this.finishReadOnlySnapshotChunk(window, null);
      if (this.checkpoint !== null) await this.offsetStore.save(this.checkpoint);
      await this.incrementalSnapshotRun;
      const next = this.readOnlySnapshotWindow;
      more = next !== null && samePostgresSnapshot(window.low, next.low) && samePostgresSnapshot(window.high, next.high);
    }).catch(() => undefined).finally(() => {
      this.readOnlySnapshotQueued = false;
      if (more) this.continueReadOnlySnapshot(transactionId);
    });
  }

  private async advanceReadOnlySnapshotOnHeartbeat(): Promise<void> {
    if (!this.options.readOnly || !this.incrementalContext.snapshotRunning ||
      this.lastTransactionId === null || this.taskSignal?.aborted || this.closed) return;
    await this.incrementalSnapshotRun;
    const window = this.readOnlySnapshotWindow;
    if (window === null) return;
    const offset = this.lastSourceOffset ??
      (this.checkpoint === null ? null : this.sourceOffsetFor(this.checkpoint.lsn, 'false'));
    const chunksReady = await this.processReadOnlySnapshotTransaction(this.lastTransactionId, [], offset);
    if (this.readOnlySnapshotWindow !== window && this.checkpoint !== null) await this.offsetStore.save(this.checkpoint);
    if (chunksReady) this.continueReadOnlySnapshot(this.lastTransactionId);
  }

  private deduplicateIncrementalWindow(record: ChangeRecord): void {
    if (!this.incrementalContext.deduplicationNeeded || this.incrementalWindowCollection === null ||
      this.incrementalWindowKeyColumns.length === 0) return;
    const value = record.value;
    if (!isRecord(value) || !isRecord(value.source) ||
      formatPostgresTableIdentifier(String(value.source.schema ?? ''), String(value.source.table ?? '')) !==
        this.incrementalWindowCollection) return;
    for (const row of [isRecord(value.before) ? value.before : null, isRecord(value.after) ? value.after : null]) {
      if (row === null) continue;
      const key = this.incrementalWindowKeyColumns.map((column) => lookupPostgresRowValue(row, column));
      if (key.some((entry) => entry === undefined || entry === null)) continue;
      const keyId = serializePostgresSnapshotKey(key);
      this.incrementalChangedKeys.add(keyId);
      this.incrementalWindow.delete(keyId);
    }
  }

  private expandSnapshotCollections(patterns: readonly string[]): readonly string[] {
    const matches = patterns.map(compileSnapshotPattern);
    const included = createPostgresTableMatcher(this.options);
    const result: string[] = [];
    for (const identity of this.tableKeyColumns.keys()) {
      const [schema, table] = JSON.parse(identity) as [string, string];
      const identifier = formatPostgresTableIdentifier(schema, table);
      if (included(schema, table) && matches.some((pattern) => pattern.test(identifier))) result.push(identifier);
    }
    return Object.freeze(result.sort());
  }

  private applySnapshotStopRequests(): void {
    this.incrementalContext.applySnapshotStops();
    const window = this.readOnlySnapshotWindow;
    if (window !== null && this.incrementalContext.currentDataCollection !== window.collection) {
      // No transaction would close the window of a stopped table, and an open window keeps the next table from starting.
      this.readOnlySnapshotWindow = null;
      this.clearIncrementalWindow();
      this.startPendingIncrementalSnapshot();
    }
    this.finishSnapshotIfDone();
  }

  private completeSnapshotCollection(
    collection: IncrementalSnapshotDataCollection<string>,
  ): void {
    this.applySnapshotStopRequests();
    if (this.incrementalContext.currentDataCollection === collection) this.incrementalContext.nextDataCollection();
    this.finishSnapshotIfDone();
  }

  private finishSnapshotIfDone(): void {
    if (this.incrementalContext.snapshotRunning) return;
    this.incrementalContext.unsetCorrelationId();
    this.readOnlySnapshotPrepared = false;
  }

  private makeCheckpoint(lsn: string, snapshotCompleted: boolean): Checkpoint {
    return {
      version: 1,
      identity: this.checkpointIdentity(),
      lsn,
      snapshotCompleted,
    };
  }

  private checkpointIdentity(): Checkpoint['identity'] {
    const sinkIdentity = this.sink.checkpointIdentity ?? null;
    if (sinkIdentity !== null && (typeof sinkIdentity !== 'string' || sinkIdentity.length === 0)) {
      throw new SourceError('Sink checkpointIdentity must be a non-empty string');
    }
    return {
      ...this.options.identity,
      ...(this.systemIdentifier === null ? {} : { systemIdentifier: this.systemIdentifier }),
      sinkIdentity,
    };
  }

  private async updateCheckpointIdentity(checkpoint: Checkpoint): Promise<Checkpoint> {
    if (this.systemIdentifier === null || checkpoint.identity.systemIdentifier === this.systemIdentifier) {
      return checkpoint;
    }
    const updated = { ...checkpoint, identity: this.checkpointIdentity() };
    await this.offsetStore.save(updated);
    return updated;
  }

  private async closeResources(): Promise<void> {
    for (const complete of this.watermarkWaiters.values()) complete();
    this.watermarkWaiters.clear();
    await this.incrementalSnapshotRun?.catch(() => undefined);
    await this.incrementalSnapshotConnection?.end().catch(() => undefined);
    await this.runOperation?.catch(() => undefined);
    if (this.started && this.options.dropSlotOnStop) {
      try {
        await dropReplicationSlot(this.options);
      } catch (error) {
        this.log('warn', `Could not drop PostgreSQL replication slot ${this.options.slotName} on shutdown: ${describeError(error)}`);
      }
    }
    const results = await Promise.allSettled([
      this.sink.close(),
      this.offsetStore.close(),
    ]);
    const errors = results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []);
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close PostgreSQL connector resources');
  }

  private log(level: 'info' | 'warn', message: string): void {
    this.logger?.({ level, message });
  }
}

function createPostgresIncrementalSnapshotContext(
  offset?: SourceOffset,
): IncrementalSnapshotContext<string> {
  const options = {
    encodeKeys: encodePostgresSnapshotKeys,
    decodeKeys: decodePostgresSnapshotKeys,
    cloneKeys: (keys: readonly unknown[] | null): readonly unknown[] | null =>
      keys === null ? null : decodePostgresSnapshotKeys(encodePostgresSnapshotKeys(keys)),
  };
  return offset === undefined
    ? new IncrementalSnapshotContext(options)
    : IncrementalSnapshotContext.load(offset, options);
}

function encodePostgresSnapshotKeys(keys: readonly unknown[] | null): string {
  return JSON.stringify(keys === null ? null : keys.map(encodePostgresSnapshotKeyValue));
}

function decodePostgresSnapshotKeys(value: string): readonly unknown[] | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    if (/^aced0005/i.test(value)) return decodeJavaSerializedKeyArray(value);
    throw new SourceError('PostgreSQL incremental snapshot key contains invalid JSON', { cause: error });
  }
  if (parsed === null) return null;
  if (!Array.isArray(parsed)) throw new SourceError('PostgreSQL incremental snapshot key must be an array or null');
  return Object.freeze(parsed.map(decodePostgresSnapshotKeyValue));
}

function encodePostgresSnapshotKeyValue(value: unknown): unknown {
  if (typeof value === 'bigint') return { $postgres: 'bigint', value: value.toString() };
  if (value instanceof Date) return { $postgres: 'date', value: value.toISOString() };
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return { $postgres: 'bytes', value: Buffer.from(value).toString('base64') };
  }
  if (Array.isArray(value)) return value.map(encodePostgresSnapshotKeyValue);
  if (typeof value === 'object' && value !== null) {
    const result: Record<string, unknown> = {};
    for (const name of Object.keys(value).sort()) {
      result[name] = encodePostgresSnapshotKeyValue((value as Record<string, unknown>)[name]);
    }
    return result;
  }
  return value;
}

function decodePostgresSnapshotKeyValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(decodePostgresSnapshotKeyValue);
  if (!isRecord(value)) return value;
  if (value.$postgres === 'bigint' && typeof value.value === 'string' && /^-?\d+$/.test(value.value)) {
    return BigInt(value.value);
  }
  if (value.$postgres === 'date' && typeof value.value === 'string') {
    const date = new Date(value.value);
    if (Number.isFinite(date.getTime())) return date;
  }
  if (value.$postgres === 'bytes' && typeof value.value === 'string') {
    return Buffer.from(value.value, 'base64');
  }
  const result: Record<string, unknown> = {};
  for (const [name, entry] of Object.entries(value)) result[name] = decodePostgresSnapshotKeyValue(entry);
  return result;
}

function serializePostgresSnapshotKey(values: readonly unknown[]): string {
  return JSON.stringify(values.map(encodePostgresSnapshotKeyValue));
}

function parsePostgresTableIdentifier(identifier: string): { readonly schema: string; readonly table: string } {
  const parts: string[] = [];
  let part = '';
  let quoted = false;
  for (let index = 0; index < identifier.length; index++) {
    const character = identifier[index]!;
    if (character === '"') {
      if (quoted && identifier[index + 1] === '"') {
        part += '"';
        index++;
      } else {
        quoted = !quoted;
      }
    } else if (character === '.' && !quoted) {
      parts.push(part.trim());
      part = '';
    } else {
      part += character;
    }
  }
  if (quoted) throw new SourceError(`PostgreSQL incremental snapshot table '${identifier}' has an unterminated quoted identifier`);
  parts.push(part.trim());
  if (parts.length !== 2 || parts.some((name) => name.length === 0)) {
    throw new SourceError(`PostgreSQL incremental snapshot table '${identifier}' must use <schema>.<table> form`);
  }
  return Object.freeze({ schema: parts[0]!, table: parts[1]! });
}

function formatPostgresTableIdentifier(schema: string, table: string): string {
  const quotePart = (part: string): string => part.includes('.') || part.includes('"')
    ? `"${part.replaceAll('"', '""')}"`
    : part;
  return `${quotePart(schema)}.${quotePart(table)}`;
}

function resolvePostgresIncrementalKeyColumns(
  primaryKey: readonly string[],
  publishedColumns: readonly string[],
  surrogateKey: string,
  identifier: string,
): readonly string[] {
  const requested = surrogateKey.trim().length === 0
    ? primaryKey
    : surrogateKey.split(',').map((column) => unquotePostgresIdentifier(column.trim())).filter(Boolean);
  if (requested.length === 0) {
    throw new SourceError(`PostgreSQL incremental snapshots require a primary or surrogate key for '${identifier}'`);
  }
  for (const column of requested) {
    if (!publishedColumns.includes(column)) {
      throw new SourceError(`Incremental snapshot key column '${column}' is not published for '${identifier}'`);
    }
  }
  return Object.freeze([...requested]);
}

function unquotePostgresIdentifier(identifier: string): string {
  return identifier.startsWith('"') && identifier.endsWith('"')
    ? identifier.slice(1, -1).replaceAll('""', '"')
    : identifier;
}

function lookupPostgresRowValue(row: Readonly<Record<string, unknown>>, column: string): unknown {
  if (Object.hasOwn(row, column)) return row[column];
  const match = Object.keys(row).find((name) => name.toLowerCase() === column.toLowerCase());
  return match === undefined ? undefined : row[match];
}

function parseSignalMetadata(value: string): Record<string, string> {
  try {
    const parsed: unknown = JSON.parse(value);
    if (!isRecord(parsed)) return {};
    return Object.fromEntries(Object.entries(parsed).filter((entry): entry is [string, string] =>
      typeof entry[1] === 'string'));
  } catch {
    return {};
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

interface StreamAttempt {
  subscriptionRequested: boolean;
  startedAt: number | null;
}

async function wait(milliseconds: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || milliseconds === 0) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(done, milliseconds);
    signal.addEventListener('abort', done, { once: true });
    function done(): void {
      clearTimeout(timer);
      signal.removeEventListener('abort', done);
      resolve();
    }
  });
}

interface AbortStop {
  readonly promise: Promise<'stopped'>;
  cleanup(): void;
}

function stopOnAbort(
  signal: AbortSignal,
  service: LogicalReplicationService,
): AbortStop {
  if (signal.aborted) {
    void service.stop().catch(() => undefined);
    return { promise: Promise.resolve('stopped'), cleanup() {} };
  }
  let resolveStop: (() => void) | null = null;
  const promise = new Promise<'stopped'>((resolve) => {
    resolveStop = () => resolve('stopped');
  });
  const onAbort = (): void => {
    void service.stop().catch(() => undefined);
    resolveStop?.();
  };
  signal.addEventListener('abort', onAbort, { once: true });
  return {
    promise,
    cleanup: () => signal.removeEventListener('abort', onAbort),
  };
}

async function validatePostgresCapabilities(
  options: NormalizedPostgresConnectorOptions,
  readSystemIdentifier: boolean,
): Promise<{ serverVersion: number; systemIdentifier: string | null }> {
  const connectionConfig = createPgClientConfig(options.connection);
  const client = readSystemIdentifier
    ? new optionalPg.Client({ ...connectionConfig, replication: 'database' } as ClientConfig & { replication: 'database' })
    : new optionalPg.Client(connectionConfig);
  try {
    await client.connect();
    const result = await client.query<{ server_version_num: string }>('SHOW server_version_num');
    const versionText = result.rows[0]?.server_version_num;
    if (typeof versionText !== 'string' || !/^\d+$/.test(versionText)) {
      throw new SourceError('PostgreSQL did not return a valid server_version_num');
    }
    const version = Number(versionText);
    const unsupportedOptions: string[] = [];
    if (options.pluginName === 'pgoutput' && version < 100_000) {
      unsupportedOptions.push('pgoutput requires PostgreSQL 10 or later');
    }
    if (options.pluginName === 'decoderbufs' && version < 90_400) {
      unsupportedOptions.push('decoderbufs requires PostgreSQL 9.4 or later');
    }
    if (options.pluginName === 'pgoutput' && options.pgoutputDataFormat === 'binary' && version < 140_000) {
      unsupportedOptions.push('pgoutputDataFormat "binary" requires PostgreSQL 14 or later');
    }
    if (options.pluginName === 'pgoutput' && options.pgoutputOrigin === 'none' && version < 160_000) {
      unsupportedOptions.push('pgoutputOrigin "none" requires PostgreSQL 16 or later');
    }
    if (options.pluginName === 'decoderbufs' && options.pgoutputDataFormat === 'binary') {
      unsupportedOptions.push('pgoutputDataFormat is only available with plugin.name "pgoutput"');
    }
    if (options.pluginName === 'decoderbufs' && options.pgoutputOrigin === 'none') {
      unsupportedOptions.push('pgoutputOrigin is only available with plugin.name "pgoutput"');
    }
    if (options.pluginName === 'decoderbufs' &&
      (options.messagePrefixIncludeList.length > 0 || options.messagePrefixExcludeList.length > 0)) {
      unsupportedOptions.push('logical decoding message prefix filters are only available with plugin.name "pgoutput"');
    }
    if (options.slotFailover && version < 170_000) {
      unsupportedOptions.push('slotFailover requires PostgreSQL 17 or later');
    }
    if (unsupportedOptions.length > 0) {
      throw new SourceError(`${unsupportedOptions.join('; ')} (server_version_num is ${versionText})`);
    }
    const encodingResult = await client.query<{ server_encoding: string }>('SHOW server_encoding');
    const serverEncoding = encodingResult.rows[0]?.server_encoding;
    if (typeof serverEncoding !== 'string' || serverEncoding.toUpperCase() !== 'UTF8') {
      throw new SourceError(
        `PostgreSQL server_encoding must be UTF8 for change capture (server_encoding is ${String(serverEncoding)})`,
      );
    }
    await configurePgClientSession(client);
    const walLevelResult = await client.query<{ wal_level: string }>('SHOW wal_level');
    const walLevel = walLevelResult.rows[0]?.wal_level;
    const walLevelSupportsLogicalDecoding = walLevel === 'logical' ||
      (version >= 190_000 && walLevel === 'replica');
    if (!walLevelSupportsLogicalDecoding) {
      throw new SourceError(
        `PostgreSQL wal_level must be logical for logical change capture (wal_level is ${String(walLevel)})`,
      );
    }
    if (readSystemIdentifier) {
      const result = await client.query<{ in_recovery: boolean }>(
        'SELECT pg_is_in_recovery() AS in_recovery',
      );
      if (result.rows[0]?.in_recovery !== false) {
        throw new SourceError('Failover-enabled capture requires a PostgreSQL primary server');
      }
    }
    if (readSystemIdentifier) {
      const result = await client.query<{ systemid: string }>('IDENTIFY_SYSTEM');
      const identifier = result.rows[0]?.systemid;
      if (typeof identifier !== 'string' || !/^\d+$/.test(identifier)) {
        throw new SourceError('PostgreSQL did not return a valid system identifier');
      }
      return { serverVersion: version, systemIdentifier: identifier };
    }
    return { serverVersion: version, systemIdentifier: null };
  } catch (error) {
    if (error instanceof SourceError) throw error;
    throw new SourceError('Could not validate PostgreSQL capabilities for the configured options', {
      cause: error,
    });
  } finally {
    await client.end().catch(() => undefined);
  }
}

async function readCurrentPostgresSnapshot(client: Client): Promise<PostgresSnapshotWatermark> {
  const result = await client.query<{ readonly snapshot: string }>(
    'SELECT pg_current_snapshot()::text AS snapshot',
  );
  const value = result.rows[0]?.snapshot;
  if (value === undefined) throw new SourceError('PostgreSQL did not return a current transaction snapshot');
  const match = /^(\d+):(\d+):(\d*(?:,\d+)*)$/.exec(value);
  if (match === null) throw new SourceError(`PostgreSQL returned an invalid transaction snapshot '${value}'`);
  const xip = match[3]!.length === 0 ? [] : match[3]!.split(',').map((txid) => BigInt(txid));
  return { xmin: BigInt(match[1]!), xmax: BigInt(match[2]!), xip };
}

async function readCurrentPostgresTransactionId(client: Client): Promise<bigint | null> {
  const result = await client.query<{ readonly txid: string | null }>(
    "SELECT CASE WHEN pg_is_in_recovery() THEN NULL::xid8 ELSE pg_current_xact_id() END::text AS txid",
  );
  const value = result.rows[0]?.txid;
  return value === null || value === undefined ? null : BigInt(value);
}

function samePostgresSnapshot(left: PostgresSnapshotWatermark, right: PostgresSnapshotWatermark): boolean {
  if (left.xmin !== right.xmin || left.xmax !== right.xmax || left.xip.length !== right.xip.length) return false;
  const rightTransactions = new Set(right.xip);
  return left.xip.every((transactionId) => rightTransactions.has(transactionId));
}

function parseTransactionId(value: unknown): bigint | null {
  if (typeof value !== 'bigint' && typeof value !== 'number' && typeof value !== 'string') return null;
  try {
    const transactionId = BigInt(value);
    return transactionId < 0n ? null : transactionId;
  } catch {
    return null;
  }
}

function sameIdentity(left: Checkpoint['identity'], right: Checkpoint['identity']): boolean {
  const sameSource = left.systemIdentifier !== undefined && right.systemIdentifier !== undefined
    ? left.systemIdentifier === right.systemIdentifier
    : left.host === right.host && left.port === right.port;
  return sameSource &&
    left.database === right.database &&
    left.slotName === right.slotName &&
    left.publicationName === right.publicationName &&
    (left.pluginName ?? 'pgoutput') === (right.pluginName ?? 'pgoutput') &&
    (left.publicationAutoCreateMode ?? 'disabled') === right.publicationAutoCreateMode &&
    (left.publishViaPartitionRoot ?? false) === right.publishViaPartitionRoot &&
    left.topicPrefix === right.topicPrefix &&
    (left.snapshotIsolationMode ?? 'repeatable-read') === right.snapshotIsolationMode &&
    (left.readOnly ?? false) === right.readOnly &&
    JSON.stringify(left.schemaIncludeList ?? []) === JSON.stringify(right.schemaIncludeList ?? []) &&
    JSON.stringify(left.schemaExcludeList ?? []) === JSON.stringify(right.schemaExcludeList ?? []) &&
    left.messageKeyColumns === right.messageKeyColumns &&
    JSON.stringify(left.skippedOperations ?? []) === JSON.stringify(right.skippedOperations ?? []) &&
    JSON.stringify(left.tableIncludeList ?? []) === JSON.stringify(right.tableIncludeList) &&
    JSON.stringify(left.tableExcludeList ?? []) === JSON.stringify(right.tableExcludeList) &&
    JSON.stringify(left.snapshotIncludeCollectionList ?? []) ===
      JSON.stringify(right.snapshotIncludeCollectionList) &&
    JSON.stringify(left.columnIncludeList ?? []) === JSON.stringify(right.columnIncludeList) &&
    JSON.stringify(left.columnExcludeList ?? []) === JSON.stringify(right.columnExcludeList) &&
    (left.skipMessagesWithoutChange ?? false) === right.skipMessagesWithoutChange &&
    JSON.stringify(left.messagePrefixIncludeList ?? []) === JSON.stringify(right.messagePrefixIncludeList) &&
    JSON.stringify(left.messagePrefixExcludeList ?? []) === JSON.stringify(right.messagePrefixExcludeList) &&
    JSON.stringify(left.signalDataCollectionList ?? []) === JSON.stringify(right.signalDataCollectionList) &&
    (left.incrementalSnapshotChunkSize ?? 1024) === right.incrementalSnapshotChunkSize &&
    (left.incrementalSnapshotWatermarkingStrategy ?? 'insert_insert') === right.incrementalSnapshotWatermarkingStrategy &&
    left.tombstonesOnDelete === right.tombstonesOnDelete &&
    left.provideTransactionMetadata === right.provideTransactionMetadata &&
    (left.hstoreHandlingMode ?? 'raw') === right.hstoreHandlingMode &&
    (left.binaryHandlingMode ?? 'bytes') === right.binaryHandlingMode &&
    (left.pgoutputDataFormat ?? 'text') === right.pgoutputDataFormat &&
    (left.pgoutputOrigin ?? 'any') === right.pgoutputOrigin &&
    (left.intervalHandlingMode ?? 'numeric') === right.intervalHandlingMode &&
    (left.decimalHandlingMode ?? 'precise') === right.decimalHandlingMode &&
    (left.moneyFractionDigits ?? 2) === right.moneyFractionDigits &&
    (left.heartbeatTopicPrefix ?? DEFAULT_HEARTBEAT_TOPIC_PREFIX) === right.heartbeatTopicPrefix &&
    (left.unavailableValuePlaceholder ?? '__debezium_unavailable_value') ===
      right.unavailableValuePlaceholder &&
    (left.sinkIdentity ?? null) === right.sinkIdentity;
}

function compileSnapshotPattern(pattern: string): RegExp {
  try {
    return new RegExp(`^(?:${pattern})$`, 'i');
  } catch (error) {
    throw new SourceError(`Invalid PostgreSQL incremental snapshot data-collection pattern '${pattern}'`, { cause: error });
  }
}

function isRetryableReplicationError(error: unknown): boolean {
  if (hasNonRetryableConnectionErrorCode(error)) return false;
  const sqlState = postgresSqlState(error);
  if (sqlState !== null) return isRetryablePostgresSqlState(sqlState);
  return hasTransientNetworkErrorCode(error) || hasRetryableDisconnectMessage(error);
}

function isReplicationSlotStartError(error: unknown): boolean {
  const sqlState = postgresSqlState(error);
  return sqlState === '42704' || sqlState === '55000' || sqlState === '58P01';
}

function isRetryableSourceError(error: unknown): boolean {
  if (!(error instanceof SourceError) || error.cause === undefined) return false;
  if (hasNonRetryableConnectionErrorCode(error.cause)) return false;
  const sqlState = postgresSqlState(error.cause);
  if (sqlState !== null) return isRetryablePostgresSqlState(sqlState);
  return hasTransientNetworkErrorCode(error.cause) || hasRetryableDisconnectMessage(error.cause);
}

/** Errors that pg and pg-logical-replication raise for a lost connection without setting a code. */
const RETRYABLE_DISCONNECT_MESSAGES = new Set([
  'Connection terminated',
  'Connection terminated unexpectedly',
  'Connection terminated due to connection timeout',
  'Client has encountered a connection error and is not queryable',
  'Client was closed and is not queryable',
  'timeout expired',
  'PostgreSQL replication stream ended unexpectedly',
]);

function hasRetryableDisconnectMessage(error: unknown): boolean {
  const seen = new Set<Error>();
  let current = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    if (RETRYABLE_DISCONNECT_MESSAGES.has(current.message)) return true;
    current = current.cause;
  }
  return false;
}

function isRetryablePostgresSqlState(sqlState: string): boolean {
  if (sqlState.startsWith('08')) return sqlState !== '08P01';
  // 55006 means another connection, often a dying predecessor of this one, still holds the replication slot.
  return ['40001', '40P01', '55006', '57P01', '57P02', '57P03', '57P05', '53300'].includes(sqlState);
}

const TRANSIENT_NETWORK_ERROR_CODES = new Set([
  'ECONNABORTED',
  'ECONNREFUSED',
  'ECONNRESET',
  'EHOSTUNREACH',
  'EPIPE',
  'ETIMEDOUT',
  'EAI_AGAIN',
  'ENETUNREACH',
]);

function hasTransientNetworkErrorCode(error: unknown): boolean {
  const seen = new Set<Error>();
  let current = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    const code = 'code' in current && typeof current.code === 'string'
      ? current.code.toUpperCase()
      : null;
    if (code !== null && TRANSIENT_NETWORK_ERROR_CODES.has(code)) return true;
    current = current.cause;
  }
  return false;
}

function reconnectDelay(retries: number, initialDelayMs: number, maxDelayMs: number): number {
  return Math.min(initialDelayMs * (2 ** Math.min(retries, 30)), maxDelayMs);
}

function hasNonRetryableConnectionErrorCode(error: unknown): boolean {
  const seen = new Set<Error>();
  let current = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    const code = 'code' in current && typeof current.code === 'string'
      ? current.code.toUpperCase()
      : null;
    if (code !== null && NON_RETRYABLE_CONNECTION_ERROR_CODES.has(code)) return true;
    current = current.cause;
  }
  return false;
}

/** SQLSTATE classes start with a digit or one of these pairs, which keeps Node codes such as EPIPE out. */
const SQL_STATE_PATTERN = /^(?:\d[0-9A-Z]|F0|HV|P0|XX)[0-9A-Z]{3}$/i;

function postgresSqlState(error: unknown): string | null {
  const seen = new Set<Error>();
  let current = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    const code = 'code' in current ? current.code : undefined;
    if (typeof code === 'string' && SQL_STATE_PATTERN.test(code)) return code.toUpperCase();
    current = current.cause;
  }
  return null;
}

function describeError(error: unknown): string {
  const messages: string[] = [];
  const codes = new Set<string>();
  const seen = new Set<Error>();
  let current = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    if (current.message.length > 0) messages.push(current.message);
    if ('code' in current && typeof current.code === 'string') codes.add(current.code);
    current = current.cause;
  }
  const message = messages.join(': ') || String(error);
  return codes.size === 0 ? message : `${message} (${[...codes].join(', ')})`;
}
