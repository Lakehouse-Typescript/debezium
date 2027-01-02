/// <reference lib="esnext.disposable" preserve="true" />
import { Buffer } from 'node:buffer';
import { readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { optionalDependency } from '../core/optional-dependency.js';
import type { Client, ClientConfig, QueryResult, QueryResultRow } from 'pg';
import { Kafka, type Consumer } from 'kafkajs';
import { ConnectDataError } from '../connect/data.js';
import { parseConnectJson, stringifyConnectJson } from '../connect/converter.js';
import type { ConnectorConfig, SourceConnector, SourceConnectorContext, SourceTask, SourceTaskContext } from '../connect/connector.js';
import { Schema, Struct } from '../connect/data.js';
import { SourceRecord } from '../connect/record.js';
import { eventTimestampValues } from '../connect/timestamp.js';
import { compileWholeValueRegex } from '../core/regex.js';
import { buildCockroachChangefeedQuery, cockroachSinkTopicName, cockroachSinkTopicPrefix, cockroachTableKey, type CockroachTableId } from './changefeed.js';
import {
  assertReusableCockroachChangefeed,
  descriptionCursor,
  findReusableCockroachChangefeed,
  type CockroachChangefeedJob,
} from './changefeed-jobs.js';
import {
  normalizeCockroachDbConnectorOptions,
  type CockroachDbConnectorOptions,
  type CockroachDbConnectionOptions,
  type NormalizedCockroachDbConnectorOptions,
} from './config.js';
import {
  buildCockroachTableSchemas,
  cockroachCommitTimestamp,
  compareCockroachHlc,
  createCockroachSourceRecords,
  isCockroachHlc,
  isCockroachResolvedValue,
  parseCockroachChangefeedJson,
  parseCockroachTimestamp,
  type CockroachColumnDefinition,
  type CockroachTableDefinition,
  type CockroachTableSchemas,
} from './records.js';

const optionalPg = optionalDependency<typeof import('pg')>('pg');

interface TableColumnRow {
  readonly table_schema: string;
  readonly table_name: string;
  readonly column_name: string;
  readonly data_type: string;
  readonly udt_name: string;
  readonly is_nullable: string;
  readonly numeric_scale: number | string | null;
  readonly ordinal_position: number | string;
}

interface PrimaryKeyRow {
  readonly table_schema: string;
  readonly table_name: string;
  readonly column_name: string;
  readonly ordinal_position: number | string;
}

interface ChangefeedJobStatusRow {
  readonly job_id: string | number;
  readonly status: string;
  readonly error: string | null;
}

interface KafkaPosition {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;
}

interface OffsetState {
  readonly [key: string]: unknown;
}

const OFFSET_CURSOR_KEY = 'offset.cursor';
const OFFSET_TIMESTAMP_KEY = 'offset.timestamp';
const SNAPSHOT_COMPLETED_KEY = 'snapshot_completed';
const CONSUMER_OFFSET_PREFIX = 'consumer.offset.';
const MAX_DEDUP_CACHE_SIZE = 10_000;
const MAX_QUEUED_RECORDS = 10_000;
const MAX_WAITING_ROWS = 1_000;
const MAX_CHANGEFEED_RETRIES = 5;
const MAX_METADATA_RETRIES = 5;
const MAX_RETRY_DELAY_MS = 30_000;
const IDLE_OFFSET_INTERVAL_MS = 10_000;
const JOB_CHECK_INTERVAL_MS = 10_000;
const KAFKA_HEARTBEAT_INTERVAL_MS = 3_000;
const CURSOR_ERROR = /do the targets exist at the specified cursor time|must be after replica gc threshold/i;
const HEARTBEAT_SCHEMA = Schema.struct([
  { name: 'ts_ms', schema: Schema.primitive('int64') },
], { name: 'io.debezium.connector.common.Heartbeat', version: 1 });
const HEARTBEAT_KEY_SCHEMA = Schema.struct([
  { name: 'serverName', schema: Schema.STRING_SCHEMA },
], { name: 'io.debezium.connector.common.ServerNameKey', version: 1 });

export class CockroachDbSourceConnector implements SourceConnector {
  readonly options: NormalizedCockroachDbConnectorOptions;
  private task: CockroachDbSourceTask | null = null;
  private started = false;

  constructor(options: CockroachDbConnectorOptions) {
    this.options = normalizeCockroachDbConnectorOptions(options);
  }

  version(): string {
    return '3.7.1.Final';
  }

  taskFactory(): { create(): SourceTask } {
    return {
      create: () => {
        if (this.task !== null) throw new ConnectDataError('CockroachDB source connector creates one task');
        this.task = new CockroachDbSourceTask(this.options);
        return this.task;
      },
    };
  }

  start(_config: ConnectorConfig, _context: SourceConnectorContext): void {
    if (this.started) throw new ConnectDataError('CockroachDB source connector can only start once');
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

class CockroachDbSourceTask implements SourceTask {
  private readonly queue = new SourceRecordQueue();
  private readonly tables = new Map<string, CockroachTableSchemas>();
  private readonly definitions = new Map<string, CockroachTableDefinition>();
  private readonly knownColumns = new Map<string, Map<string, CockroachColumnDefinition>>();
  private readonly rowSchemas = new Map<string, Map<string, CockroachTableSchemas>>();
  private readonly kafkaTopics = new Map<string, CockroachTableId>();
  private readonly emittedVersions = new Map<string, string>();
  private readonly scanTimestamps = new Map<string, string>();
  /** True from the decision to scan again until the timestamp of the new scan is known. */
  private scanPending = false;
  private readonly partitionResolved = new Map<string, string | null>();
  private readonly changefeedJobs = new Map<string, readonly CockroachTableId[]>();
  private readonly stopController = new AbortController();
  private capturedTables: readonly CockroachTableId[] = [];
  private heldBack: readonly SourceRecord[] = [];
  private currentMessage: Promise<void> = Promise.resolve();
  private client: Client | null = null;
  private metadataClient: Client | null = null;
  private kafka: Kafka | null = null;
  private kafkaConsumer: Consumer | null = null;
  private context: SourceTaskContext | null = null;
  private offsets: OffsetState = {};
  private sourceTimestampNanos = 0n;
  private snapshotCompleted = false;
  private snapshotDataEnabled = false;
  private streamEnabled = true;
  private finished = false;
  private stopped = false;
  private lastHeartbeatAt = 0;
  private lastIdleOffsetAt = 0;
  private savedOffsets: OffsetState | null = null;
  private deliveredOffset: OffsetState | null = null;
  private pushedRecords = 0;
  private polledRecords = 0;
  private deliveredRecords = 0;
  private startOperation: Promise<void> | null = null;

  constructor(private readonly options: NormalizedCockroachDbConnectorOptions) {}

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.context !== null) throw new ConnectDataError('CockroachDB source task can only start once');
    this.context = context;
    const partition = { server: this.options.topicPrefix };
    const stored = await context.offsets.getOffset(partition);
    this.offsets = stored === null ? {} : stored as OffsetState;
    const hasStoredPosition = stored !== null;
    const storedTimestampMs = stored === null
      ? BigInt(Date.now())
      : offsetInteger(this.offsets[OFFSET_TIMESTAMP_KEY]);
    this.sourceTimestampNanos = storedTimestampMs * 1_000_000n;
    const snapshotWasInProgress = hasStoredPosition && !isSnapshotCompleted(this.offsets[SNAPSHOT_COMPLETED_KEY]);
    this.snapshotDataEnabled = this.options.snapshotter.shouldSnapshotData(hasStoredPosition, snapshotWasInProgress);
    this.streamEnabled = this.options.snapshotter.shouldStream();
    this.snapshotCompleted = !this.snapshotDataEnabled;
    // A new snapshot after a finished one reads the current rows, not those at the stored cursor.
    const storedCursor = hasStoredPosition && !snapshotWasInProgress && this.snapshotDataEnabled ? 'now' : this.readCursor();
    this.offsets = Object.freeze({
      ...this.offsets,
      [OFFSET_CURSOR_KEY]: storedCursor ?? this.options.initialCursor,
      [OFFSET_TIMESTAMP_KEY]: storedTimestampMs,
      [SNAPSHOT_COMPLETED_KEY]: this.snapshotCompleted ? 'true' : 'false',
    });
    if (!this.streamEnabled && this.snapshotCompleted) {
      this.finished = true;
      this.queue.finish();
      return;
    }
    try {
      this.metadataClient = await this.connectClient();
      for (const [key, table] of await this.loadTables()) {
        this.applyDefinition(key, table);
        this.kafkaTopics.set(cockroachSinkTopicName(this.options, table), table);
      }
      this.capturedTables = Object.freeze([...this.tables.values()].map(({ table }) => table));
      if (this.tables.size === 0) throw new ConnectDataError('CockroachDB connector table filters selected no tables');
      if (!this.snapshotDataEnabled && !this.streamEnabled) {
        this.finishCapture();
        return;
      }
      this.startOperation = this.runCapture();
      void this.startOperation.catch((error: unknown) => this.fail(error));
    } catch (error) {
      await this.closeTransports();
      throw error;
    }
  }

  async poll(): Promise<readonly SourceRecord[] | null> {
    if (this.context === null) throw new ConnectDataError('CockroachDB source task has not started');
    const records = await this.queue.take(this.context.signal);
    this.polledRecords += records?.length ?? 0;
    return records;
  }

  commitRecord(record: SourceRecord): void {
    this.deliveredOffset = record.sourceOffset;
  }

  async commit(): Promise<void> {
    this.deliveredRecords = this.polledRecords;
    if (this.deliveredOffset !== null) await this.commitConsumerOffsets(this.deliveredOffset);
  }

  isFinished(): boolean {
    return this.finished;
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    this.finished = true;
    this.stopController.abort();
    this.queue.finish();
    await this.closeTransports();
    await this.startOperation?.catch(() => undefined);
  }

  private async connectClient(): Promise<Client> {
    const client = new optionalPg.Client(toClientConfig(this.options.connection, this.options.connectionTimeoutMs));
    // Without a listener, a connection that breaks while it is idle ends the process.
    client.on('error', () => undefined);
    try {
      await client.connect();
    } catch (error) {
      void client.end().catch(() => undefined);
      throw error;
    }
    if (this.stopped) {
      void client.end().catch(() => undefined);
      throw new ConnectDataError('CockroachDB source task stopped while it opened a connection');
    }
    return client;
  }

  private async queryMetadata<R extends QueryResultRow>(text: string, values: readonly unknown[] = []): Promise<QueryResult<R>> {
    for (let attempt = 1; ; attempt++) {
      try {
        this.metadataClient ??= await this.connectClient();
        return await this.metadataClient.query<R>(text, [...values]);
      } catch (error) {
        if (this.stopped || !isConnectionError(error)) throw error;
        const client = this.metadataClient;
        this.metadataClient = null;
        await client?.end().catch(() => undefined);
        if (attempt >= MAX_METADATA_RETRIES) throw error;
        await this.pause(retryDelay(attempt));
      }
    }
  }

  private async pause(milliseconds: number): Promise<void> {
    await delay(milliseconds, undefined, { signal: this.stopController.signal }).catch(() => undefined);
  }

  private async loadTables(): Promise<ReadonlyMap<string, CockroachTableDefinition>> {
    const columns = await this.queryMetadata<TableColumnRow>(
      `SELECT columns.table_schema, columns.table_name, columns.column_name, columns.data_type, columns.udt_name,
              columns.is_nullable, columns.numeric_scale, columns.ordinal_position
       FROM information_schema.columns AS columns
       JOIN information_schema.tables AS tables
         ON tables.table_catalog = columns.table_catalog
        AND tables.table_schema = columns.table_schema
        AND tables.table_name = columns.table_name
       WHERE columns.table_catalog = $1 AND tables.table_type = 'BASE TABLE'
         AND columns.table_schema NOT IN ('information_schema', 'pg_catalog', 'crdb_internal', 'pg_extension')
       ORDER BY columns.table_schema, columns.table_name, columns.ordinal_position`,
      [this.options.connection.database],
    );
    const keys = await this.queryMetadata<PrimaryKeyRow>(
      `SELECT constraints.table_schema, constraints.table_name, keys.column_name, keys.ordinal_position
       FROM information_schema.table_constraints AS constraints
       JOIN information_schema.key_column_usage AS keys
         ON keys.constraint_catalog = constraints.constraint_catalog
        AND keys.constraint_schema = constraints.constraint_schema
        AND keys.constraint_name = constraints.constraint_name
        AND keys.table_schema = constraints.table_schema
        AND keys.table_name = constraints.table_name
       WHERE constraints.table_catalog = $1 AND constraints.constraint_type = 'PRIMARY KEY'
       ORDER BY constraints.table_schema, constraints.table_name, keys.ordinal_position`,
      [this.options.connection.database],
    );
    const keyColumns = new Map<string, string[]>();
    for (const row of keys.rows) {
      const tableKey = `${this.options.connection.database}.${row.table_schema}.${row.table_name}`;
      const names = keyColumns.get(tableKey) ?? [];
      names.push(row.column_name);
      keyColumns.set(tableKey, names);
    }
    const groups = new Map<string, { readonly id: CockroachTableId; readonly columns: CockroachColumnDefinition[] }>();
    for (const row of columns.rows) {
      const id: CockroachTableId = {
        database: this.options.connection.database,
        schema: row.table_schema,
        table: row.table_name,
      };
      if (!this.matchesTable(id)) continue;
      const key = cockroachTableKey(id);
      let group = groups.get(key);
      if (group === undefined) {
        group = { id, columns: [] };
        groups.set(key, group);
      }
      group.columns.push(Object.freeze({
        name: row.column_name,
        typeName: row.data_type,
        userDefinedTypeName: normalizeUdtName(row.udt_name, row.data_type),
        nullable: row.is_nullable === 'YES',
        ...(row.numeric_scale === null ? {} : { numericScale: Number(row.numeric_scale) }),
      }));
    }
    const loaded = new Map<string, CockroachTableDefinition>();
    for (const [key, group] of groups) {
      loaded.set(key, Object.freeze({
        ...group.id,
        columns: Object.freeze(group.columns),
        primaryKey: Object.freeze(keyColumns.get(key) ?? []),
        valueColumnNames: Object.freeze(group.columns
          .filter((column) => this.matchesColumn(group.id, column.name))
          .map((column) => column.name)),
      }));
    }
    return loaded;
  }

  private matchesTable(table: CockroachTableId): boolean {
    const fullName = cockroachTableKey(table);
    const tableMatches = (patterns: readonly string[] | undefined, value: string): boolean =>
      patterns === undefined || patterns.length === 0 || patterns.some((pattern) => compileWholeValueRegex(pattern).test(value));
    const schemaIncluded = tableMatches(this.options.schemaIncludeList, table.schema);
    const schemaExcluded = this.options.schemaExcludeList?.some((pattern) => compileWholeValueRegex(pattern).test(table.schema)) ?? false;
    const tableIncluded = tableMatches(this.options.tableIncludeList, fullName);
    const tableExcluded = this.options.tableExcludeList?.some((pattern) => compileWholeValueRegex(pattern).test(fullName)) ?? false;
    return schemaIncluded && !schemaExcluded && tableIncluded && !tableExcluded;
  }

  private matchesColumn(table: CockroachTableId, column: string): boolean {
    const patternsMatch = (patterns: readonly string[] | undefined): boolean =>
      patterns === undefined || patterns.length === 0 || patterns.some((pattern) =>
        compileWholeValueRegex(pattern).test(`${cockroachTableKey(table)}.${column}`));
    const excluded = this.options.columnExcludeList?.some((pattern) =>
      compileWholeValueRegex(pattern).test(`${cockroachTableKey(table)}.${column}`)) ?? false;
    return patternsMatch(this.options.columnIncludeList) && !excluded;
  }

  private async runCapture(): Promise<void> {
    if (this.options.sinkType === 'sinkless') await this.runSinklessChangefeed();
    else await this.runKafkaChangefeeds();
  }

  /** Fixes the time at which a new capture starts, so that a restart or a reconnect continues from there. */
  private async resolveStartCursor(): Promise<string> {
    const cursor = this.readCursor();
    if (cursor !== null && hasPriorCursor(cursor)) return cursor;
    const position = await this.readCurrentPosition();
    this.moveCursor(position);
    return position;
  }

  private async readCurrentPosition(): Promise<string> {
    // cluster_logical_timestamp() fails where a role or database defaults to READ COMMITTED.
    await this.queryMetadata("SET default_transaction_isolation = 'serializable'");
    const result = await this.queryMetadata<{ readonly position: string }>(
      'SELECT cluster_logical_timestamp()::STRING AS position',
    );
    const position = result.rows[0]?.position;
    if (position === undefined || !isCockroachHlc(position)) {
      throw new ConnectDataError('CockroachDB did not return its current logical timestamp');
    }
    return position;
  }

  private moveCursor(cursor: string): void {
    const timestamp = parseCockroachTimestamp(cursor)!;
    this.sourceTimestampNanos = timestamp.epochSeconds * 1_000_000_000n + BigInt(timestamp.nanoseconds);
    this.offsets = Object.freeze({
      ...this.offsets,
      [OFFSET_CURSOR_KEY]: cursor,
      [OFFSET_TIMESTAMP_KEY]: eventTimestampValues(timestamp).milliseconds,
    });
  }

  private rememberScanTimestamp(tables: readonly CockroachTableId[], cursor: string | null): void {
    if (!this.snapshotDataEnabled || this.snapshotCompleted) return;
    this.scanPending = false;
    for (const table of tables) {
      const key = cockroachTableKey(table);
      if (isCockroachHlc(cursor)) this.scanTimestamps.set(key, cursor);
      else this.scanTimestamps.delete(key);
    }
  }

  private async runSinklessChangefeed(): Promise<void> {
    let failures = 0;
    while (!this.stopped) {
      const resumed = hasPriorCursor(this.readCursor());
      let cursor: string | null = null;
      try {
        cursor = await this.resolveStartCursor();
        if (!this.snapshotDataEnabled) await this.saveIdleOffset(true);
        await this.consumeSinklessChangefeed(cursor);
        return;
      } catch (error) {
        if (this.stopped) return;
        await this.closeSinklessClient();
        if (resumed && this.shouldRecoverFromInvalidCursor(error, cursor)) {
          this.beginInitialScanRecovery();
          continue;
        }
        failures = this.readCursor() === cursor ? failures + 1 : 1;
        if (!isConnectionError(error) && !(isRetriableChangefeedError(error) && failures <= MAX_CHANGEFEED_RETRIES)) throw error;
        await this.pause(retryDelay(failures));
      }
    }
  }

  private async consumeSinklessChangefeed(cursor: string): Promise<void> {
    const client = await this.connectClient();
    this.client = client;
    this.rememberScanTimestamp(this.capturedTables, cursor);
    const query = new optionalPg.Query(buildCockroachChangefeedQuery(
      this.options,
      this.capturedTables,
      cursor,
      this.snapshotCompleted,
      this.initialScanMode(),
    ));
    const { stream } = client.connection;
    await new Promise<void>((resolve, reject) => {
      let waitingRows = 0;
      let processing = Promise.resolve();
      query.on('row', (row: Record<string, unknown>) => {
        waitingRows += 1;
        if (waitingRows >= MAX_WAITING_ROWS) stream.pause();
        processing = processing.then(async () => {
          await this.queue.waitForSpace();
          if (this.stopped) return;
          await this.processMessage(row.key, row.value, null, null, row.topic ?? row.table);
          waitingRows -= 1;
          if (waitingRows <= MAX_WAITING_ROWS / 2 && stream.isPaused()) stream.resume();
        });
        processing.catch(reject);
      });
      query.on('error', (error: Error) => {
        processing.then(() => reject(error), reject);
      });
      query.on('end', () => {
        processing.then(resolve, reject);
      });
      client.query(query);
    });
    if (this.stopped) return;
    if (this.streamEnabled) throw new CockroachChangefeedEndedError();
    await this.finishInitialScan();
  }

  private async runKafkaChangefeeds(): Promise<void> {
    await this.openKafkaChangefeeds();
    if (this.stopped) return;
    await this.startKafkaConsumer();
    // A job that cannot start, such as one with an expired cursor, fails right after its creation.
    let interval = 1_000;
    while (!this.stopped && !this.finished) {
      await this.pause(interval);
      if (this.streamEnabled) interval = JOB_CHECK_INTERVAL_MS;
      if (this.stopped || this.finished) return;
      if (await this.checkChangefeedJobs() && await this.kafkaScanWasRead()) {
        await this.currentMessage;
        await this.finishInitialScan();
      }
    }
  }

  private async openKafkaChangefeeds(): Promise<void> {
    const prefix = cockroachSinkTopicPrefix(this.options);
    const jobs = await this.listChangefeedJobs();
    const uncovered: CockroachTableId[] = [];
    const reusedCursors: (string | null)[] = [];
    for (const table of this.capturedTables) {
      const job = findReusableCockroachChangefeed(jobs, [table], prefix);
      if (job === null) {
        uncovered.push(table);
        continue;
      }
      assertReusableCockroachChangefeed(job, table, prefix, this.options.includeDiff);
      const jobId = String(job.job_id);
      this.changefeedJobs.set(jobId, [...this.changefeedJobs.get(jobId) ?? [], table]);
      const cursor = descriptionCursor(job.description);
      this.rememberScanTimestamp([table], cursor);
      reusedCursors.push(cursor);
    }
    if (uncovered.length > 0) {
      const resumed = hasPriorCursor(this.readCursor());
      // A reused changefeed may still have to deliver changes from before the current time.
      const cursor = resumed || reusedCursors.length === 0
        ? await this.resolveStartCursor()
        : await this.readCurrentPosition();
      for (const group of partitionTables(uncovered, this.options.maxTablesPerChangefeed)) {
        await this.createKafkaChangefeed(group, resumed ? this.readCursor()! : cursor, resumed);
      }
    }
    if (!hasPriorCursor(this.readCursor()) && reusedCursors.every((cursor) => isCockroachHlc(cursor))) {
      const [first, ...rest] = reusedCursors as string[];
      this.moveCursor(rest.reduce((lowest, cursor) => compareCockroachHlc(cursor, lowest) < 0 ? cursor : lowest, first!));
    }
    if (!this.snapshotDataEnabled) await this.saveIdleOffset(true);
  }

  private async createKafkaChangefeed(tables: readonly CockroachTableId[], cursor: string, resumed: boolean): Promise<void> {
    this.rememberScanTimestamp(tables, cursor);
    const statement = buildCockroachChangefeedQuery(
      this.options, tables, cursor, this.snapshotCompleted, this.initialScanMode(),
    );
    try {
      this.metadataClient ??= await this.connectClient();
      const result = await this.metadataClient.query<{ readonly job_id: string | number }>(statement);
      const jobId = result.rows[0]?.job_id;
      if (jobId !== undefined) this.changefeedJobs.set(String(jobId), tables);
    } catch (error) {
      if (!resumed || !this.shouldRecoverFromInvalidCursor(error, cursor)) throw redactSinkUri(error, this.options.sinkUri);
      this.beginInitialScanRecovery();
      await this.createKafkaChangefeed(tables, await this.resolveStartCursor(), false);
    }
  }

  private async startKafkaConsumer(): Promise<void> {
    const ssl = kafkaConsumerTls(this.options);
    const kafka = new Kafka({
      clientId: this.options.kafkaGroupId ?? `${this.options.topicPrefix}-cockroachdb`,
      brokers: kafkaBrokers(this.options),
      ...(ssl === undefined ? {} : { ssl }),
    });
    this.kafka = kafka;
    const consumer = kafka.consumer({ groupId: this.options.kafkaGroupId ?? `${this.options.topicPrefix}-cockroachdb` });
    this.kafkaConsumer = consumer;
    await consumer.connect();
    if (this.stopped) return consumer.disconnect();
    await consumer.subscribe({ topics: [...this.kafkaTopics.keys()], fromBeginning: this.options.kafkaAutoOffsetReset === 'earliest' });
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
      const assigned = new Set<string>();
      for (const [topic, partitions] of Object.entries(payload.memberAssignment)) {
        for (const partition of partitions) {
          const positionKey = `${topic}:${partition}`;
          assigned.add(positionKey);
          if (!this.partitionResolved.has(positionKey)) this.partitionResolved.set(positionKey, null);
          const committed = this.readConsumerOffset(positionKey);
          if (committed !== null) {
            consumer.seek({ topic, partition, offset: (committed + 1n).toString() });
          }
        }
      }
      for (const positionKey of this.partitionResolved.keys()) {
        if (!assigned.has(positionKey)) this.partitionResolved.delete(positionKey);
      }
    });
    // KafkaJS restarts after temporary failures by itself and stays silent after all others.
    consumer.on(consumer.events.CRASH, ({ payload }) => {
      if (!payload.restart) this.fail(payload.error);
    });
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        while (this.queue.isFull() && !this.finished) {
          await Promise.race([
            this.queue.waitForSpace(),
            delay(KAFKA_HEARTBEAT_INTERVAL_MS, undefined, { ref: false }),
          ]);
          await heartbeat();
        }
        if (this.stopped || this.finished) return;
        try {
          this.currentMessage = this.processMessage(
            message.key,
            message.value,
            { topic, partition, offset: message.offset },
            `${topic}:${partition}`,
            topic,
          );
          await this.currentMessage;
        } catch (error) {
          this.fail(error);
        }
      },
    });
    if (this.stopped || this.finished) await consumer.disconnect();
  }

  private async listChangefeedJobs(): Promise<readonly CockroachChangefeedJob[]> {
    try {
      const result = await this.queryMetadata<CockroachChangefeedJob & QueryResultRow>(
        "SELECT job_id, status, description FROM [SHOW CHANGEFEED JOBS] " +
        "WHERE status IN ('running', 'paused', 'pause-requested')",
      );
      return result.rows;
    } catch (error) {
      throw new ConnectDataError(
        'CockroachDB changefeed jobs could not be listed, so the connector cannot tell whether its changefeed already runs',
        { cause: error },
      );
    }
  }

  /** Fails when a changefeed job stopped, and returns whether all jobs finished their initial scan. */
  private async checkChangefeedJobs(): Promise<boolean> {
    const jobIds = [...this.changefeedJobs.keys()].filter((jobId) => /^\d+$/.test(jobId));
    if (jobIds.length === 0) return false;
    let rows: readonly ChangefeedJobStatusRow[];
    try {
      ({ rows } = await this.queryMetadata<ChangefeedJobStatusRow & QueryResultRow>(
        `SELECT job_id, status, error FROM [SHOW CHANGEFEED JOBS] WHERE job_id IN (${jobIds.join(', ')})`,
      ));
    } catch (error) {
      // The changefeed can keep writing to Kafka while this connection is down.
      if (isConnectionError(error)) return false;
      throw error;
    }
    let succeeded = 0;
    for (const { job_id: jobId, status, error: message } of rows) {
      if (status === 'succeeded' && !this.streamEnabled) {
        succeeded += 1;
        continue;
      }
      if (!['succeeded', 'failed', 'canceled', 'cancel-requested', 'reverting', 'revert-failed'].includes(status)) continue;
      const detail = message === null || message.length === 0 ? '' : `: ${message}`;
      const error = redactSinkUri(
        new ConnectDataError(`CockroachDB changefeed job ${jobId} has status '${status}'${detail}`),
        this.options.sinkUri,
      );
      if (!this.shouldRecoverFromInvalidCursor(error, this.readCursor())) throw error;
      const tables = this.changefeedJobs.get(String(jobId))!;
      this.changefeedJobs.delete(String(jobId));
      this.beginInitialScanRecovery();
      await this.createKafkaChangefeed(tables, await this.resolveStartCursor(), false);
    }
    return succeeded === jobIds.length;
  }

  private async kafkaScanWasRead(): Promise<boolean> {
    const admin = this.kafka!.admin();
    await admin.connect();
    try {
      for (const topic of this.kafkaTopics.keys()) {
        for (const { partition, low, high } of await admin.fetchTopicOffsets(topic)) {
          const read = this.readConsumerOffset(`${topic}:${partition}`);
          if (BigInt(high) > BigInt(low) && (read === null || read + 1n < BigInt(high))) return false;
        }
      }
      return true;
    } finally {
      await admin.disconnect().catch(() => undefined);
    }
  }

  /** Marks the last row of a snapshot without streaming, so that a restart does not repeat the snapshot. */
  private async finishInitialScan(): Promise<void> {
    this.snapshotCompleted = true;
    this.offsets = Object.freeze({ ...this.offsets, [SNAPSHOT_COMPLETED_KEY]: 'true' });
    const last = this.heldBack.map((record) => new SourceRecord({ ...record, sourceOffset: this.offsets }));
    this.heldBack = [];
    if (last.length > 0) this.push(last);
    else if (this.options.heartbeatIntervalMs > 0) this.push([this.createHeartbeatRecord()]);
    else await this.saveIdleOffset(true);
    this.finishCapture();
  }

  private shouldRecoverFromInvalidCursor(error: unknown, cursor: string | null): boolean {
    if (!hasPriorCursor(cursor)) return false;
    // An unfinished scan starts again unless the cursor that it needs was configured by the user.
    const canScanAgain = !this.snapshotCompleted && cursor !== this.options.initialCursor;
    if (!canScanAgain && !this.options.snapshotter.shouldSnapshotOnDataError()) return false;
    const pending: unknown[] = [error];
    const seen = new Set<object>();
    while (pending.length > 0) {
      const current = pending.pop();
      if (current instanceof Error) {
        if (seen.has(current)) continue;
        seen.add(current);
        if (CURSOR_ERROR.test(current.message)) return true;
        if (current.cause !== undefined) pending.push(current.cause);
      } else if (typeof current === 'object' && current !== null) {
        if (seen.has(current)) continue;
        seen.add(current);
        const message = Reflect.get(current, 'message');
        if (typeof message === 'string' && CURSOR_ERROR.test(message)) return true;
        const cause = Reflect.get(current, 'cause');
        if (cause !== undefined) pending.push(cause);
      }
    }
    return false;
  }

  private beginInitialScanRecovery(): void {
    this.snapshotDataEnabled = true;
    this.snapshotCompleted = false;
    this.scanPending = true;
    this.offsets = Object.freeze({
      ...this.offsets,
      [OFFSET_CURSOR_KEY]: null,
      [SNAPSHOT_COMPLETED_KEY]: 'false',
    });
  }

  private initialScanMode(): 'yes' | 'no' | 'only' {
    if (!this.snapshotDataEnabled || this.snapshotCompleted) return 'no';
    return this.streamEnabled ? 'yes' : 'only';
  }

  private async processMessage(
    keyValue: unknown,
    valueValue: unknown,
    kafkaPosition: KafkaPosition | null,
    positionKey: string | null,
    topicValue: unknown,
  ): Promise<void> {
    if (kafkaPosition !== null && positionKey !== null) {
      const processed = this.readConsumerOffset(positionKey);
      if (processed !== null && BigInt(kafkaPosition.offset) <= processed) return;
    }
    if (valueValue === null || valueValue === undefined) return;
    const valueJson = asText(valueValue);
    const value = parseCockroachChangefeedJson(valueJson);
    const payload = isRecord(value.payload) ? value.payload : value;
    if (isCockroachResolvedValue(value) && typeof payload.resolved === 'string') {
      await this.acceptResolvedTimestamp(payload.resolved, kafkaPosition, positionKey);
      return;
    }
    const table = this.resolveTable(topicValue, payload);
    const tableKey = cockroachTableKey(table);
    const key = keyValue ?? payload.key;
    const keyJson = key === null || key === undefined ? null : asText(key);
    const commitTimestamp = cockroachCommitTimestamp(payload);
    const rowId = isCockroachHlc(commitTimestamp) && keyJson !== null ? stringifyConnectJson([tableKey, keyJson]) : null;
    if (rowId !== null) {
      // CockroachDB can repeat changes, always from an earlier version of a row up to the newest one.
      const emitted = this.emittedVersions.get(rowId);
      if (emitted !== undefined && compareCockroachHlc(commitTimestamp!, emitted) <= 0) {
        this.offsetForMessage(kafkaPosition, positionKey);
        return;
      }
    }
    const commitTimes = commitTimestamp === null ? null : eventTimestampValues(parseCockroachTimestamp(commitTimestamp)!);
    const precedingSourceOffset = this.offsets;
    const offset = this.offsetForMessage(kafkaPosition, positionKey);
    const cursor = this.readCursor();
    const createRecords = (schemas: CockroachTableSchemas): readonly SourceRecord[] =>
      createCockroachSourceRecords(schemas, keyJson, value, {
        sourcePartition: { server: this.options.topicPrefix },
        sourceOffset: offset,
        precedingSourceOffset,
        topicPrefix: this.options.topicPrefix,
        resolvedTimestamp: hasPriorCursor(cursor) ? cursor : null,
        sourceTimestampMs: commitTimes?.milliseconds ?? this.readTimestampMs(),
        sourceTimestampNanos: commitTimes?.nanoseconds ?? this.sourceTimestampNanos,
        tombstonesOnDelete: this.options.tombstonesOnDelete,
        includeCommitTimestamp: this.options.includeUpdated,
        ...(this.isScanRow(tableKey, payload, commitTimestamp, positionKey) ? { operation: 'r' as const } : {}),
      });
    let records: readonly SourceRecord[];
    try {
      records = createRecords(await this.schemasForRow(tableKey, keyJson, payload));
    } catch (error) {
      if (!(error instanceof ConnectDataError)) throw error;
      // The type of a column can change without a change of the column names.
      await this.refreshSchemas();
      records = createRecords(await this.schemasForRow(tableKey, keyJson, payload));
    }
    if (this.streamEnabled) this.push(records);
    else {
      this.push(this.heldBack);
      this.heldBack = records;
    }
    if (rowId !== null) {
      this.emittedVersions.delete(rowId);
      this.emittedVersions.set(rowId, commitTimestamp!);
      if (this.emittedVersions.size > MAX_DEDUP_CACHE_SIZE) {
        this.emittedVersions.delete(this.emittedVersions.keys().next().value!);
      }
    }
  }

  private push(records: readonly SourceRecord[]): void {
    this.pushedRecords += records.length;
    for (const record of records) this.queue.push(record);
  }

  private isScanRow(
    tableKey: string,
    payload: Readonly<Record<string, unknown>>,
    commitTimestamp: string | null,
    positionKey: string | null,
  ): boolean {
    if (!this.snapshotDataEnabled || this.snapshotCompleted || payload.op === 'd' || payload.after === null) return false;
    const scanTimestamp = this.scanTimestamps.get(tableKey);
    if (isCockroachHlc(commitTimestamp) && scanTimestamp !== undefined) {
      return compareCockroachHlc(commitTimestamp, scanTimestamp) <= 0;
    }
    return positionKey === null || (this.partitionResolved.get(positionKey) ?? null) === null;
  }

  private async acceptResolvedTimestamp(
    resolved: string,
    kafkaPosition: KafkaPosition | null,
    positionKey: string | null,
  ): Promise<void> {
    let cursor: string | null = resolved;
    if (positionKey !== null) {
      const previous = this.partitionResolved.get(positionKey) ?? null;
      if (previous === null || compareCockroachHlc(resolved, previous) > 0) this.partitionResolved.set(positionKey, resolved);
      cursor = this.lowestResolvedTimestamp();
    }
    this.offsetForMessage(kafkaPosition, positionKey);
    // Kafka can still deliver timestamps of the changefeed that is being replaced.
    if (this.scanPending) return;
    if (cursor === null || [...this.scanTimestamps.values()].some((scan) => compareCockroachHlc(cursor, scan) < 0)) return;
    this.snapshotCompleted = true;
    this.offsets = Object.freeze({ ...this.offsets, [SNAPSHOT_COMPLETED_KEY]: 'true' });
    const current = this.readCursor();
    if (!isCockroachHlc(current) || compareCockroachHlc(cursor, current) > 0) this.moveCursor(cursor);
    const now = Date.now();
    if (this.options.heartbeatIntervalMs > 0 && now - this.lastHeartbeatAt >= this.options.heartbeatIntervalMs) {
      this.lastHeartbeatAt = now;
      this.push([this.createHeartbeatRecord()]);
    }
    await this.saveIdleOffset(false);
  }

  /** Every partition can lag behind the others, so only the lowest timestamp covers all changes. */
  private lowestResolvedTimestamp(): string | null {
    let lowest: string | null = null;
    for (const resolved of this.partitionResolved.values()) {
      if (resolved === null) return null;
      if (lowest === null || compareCockroachHlc(resolved, lowest) < 0) lowest = resolved;
    }
    return lowest;
  }

  /** Saves progress that no record carries, so that quiet tables do not leave an expired cursor behind. */
  private async saveIdleOffset(immediately: boolean): Promise<void> {
    const store = this.context?.sourceOffsets;
    if (store === undefined || this.offsets === this.savedOffsets || this.pushedRecords !== this.deliveredRecords ||
      !hasPriorCursor(this.readCursor())) return;
    const now = Date.now();
    if (!immediately && now - this.lastIdleOffsetAt < IDLE_OFFSET_INTERVAL_MS) return;
    this.lastIdleOffsetAt = now;
    const offsets = this.offsets;
    await store.commitBatch([{ partition: { server: this.options.topicPrefix }, offset: offsets }]);
    this.savedOffsets = offsets;
    await this.commitConsumerOffsets(offsets);
  }

  private async commitConsumerOffsets(offsets: OffsetState): Promise<void> {
    const consumer = this.kafkaConsumer;
    if (consumer === null || !this.options.kafkaConsumerOffsetCommitEnabled) return;
    const positions = Object.entries(offsets).flatMap(([name, value]) => {
      if (!name.startsWith(CONSUMER_OFFSET_PREFIX)) return [];
      const separator = name.lastIndexOf(':');
      return [{
        topic: name.slice(CONSUMER_OFFSET_PREFIX.length, separator),
        partition: Number(name.slice(separator + 1)),
        offset: (offsetInteger(value) + 1n).toString(),
      }];
    });
    // The group offsets only serve lag monitoring; the connector resumes from its own offsets.
    if (positions.length > 0) await consumer.commitOffsets(positions).catch(() => undefined);
  }

  /** Describes the columns that a row contains, which can differ from the current table during a schema change. */
  private async schemasForRow(
    tableKey: string,
    keyJson: string | null,
    payload: Readonly<Record<string, unknown>>,
  ): Promise<CockroachTableSchemas> {
    const current = this.tables.get(tableKey)!;
    const row = isRecord(payload.after) ? payload.after : isRecord(payload.before) ? payload.before : null;
    const rowNames = row === null ? null : Object.keys(row);
    const keyNames = cockroachKeyNames(keyJson);
    if (hasRowShape(current.table, rowNames, keyNames)) return current;
    const shape = stringifyConnectJson([rowNames, keyNames]);
    const known = this.rowSchemas.get(tableKey)?.get(shape);
    if (known !== undefined) return known;
    await this.refreshSchemas();
    const refreshed = this.tables.get(tableKey)!;
    if (hasRowShape(refreshed.table, rowNames, keyNames)) return refreshed;
    const definition = this.definitions.get(tableKey) ?? refreshed.table;
    const columns = this.knownColumns.get(tableKey) ??
      new Map(definition.columns.map((column) => [column.name, column] as const));
    const primaryKey = keyNames === null ? definition.primaryKey : [
      ...definition.primaryKey.filter((name) => keyNames.includes(name)),
      ...keyNames.filter((name) => !definition.primaryKey.includes(name)),
    ];
    const valueNames = rowNames ?? definition.columns.map((column) => column.name);
    const schemas = buildCockroachTableSchemas(Object.freeze({
      ...definition,
      columns: Object.freeze([...columns.values()].filter(({ name }) => valueNames.includes(name) || primaryKey.includes(name))),
      primaryKey: Object.freeze(primaryKey),
      valueColumnNames: Object.freeze(valueNames.filter((name) => this.matchesColumn(definition, name))),
    }));
    const shapes = this.rowSchemas.get(tableKey) ?? new Map<string, CockroachTableSchemas>();
    this.rowSchemas.set(tableKey, shapes.set(shape, schemas));
    this.tables.set(tableKey, schemas);
    return schemas;
  }

  private async refreshSchemas(): Promise<void> {
    for (const [key, table] of await this.loadTables()) {
      if (this.tables.has(key)) this.applyDefinition(key, table);
    }
  }

  private applyDefinition(key: string, table: CockroachTableDefinition): void {
    if (isDeepStrictEqual(this.definitions.get(key), table)) return;
    const columns = new Map(table.columns.map((column) => [column.name, column]));
    // Rows from before a column was dropped can still arrive.
    for (const [name, column] of this.knownColumns.get(key) ?? []) if (!columns.has(name)) columns.set(name, column);
    this.definitions.set(key, table);
    this.knownColumns.set(key, columns);
    this.rowSchemas.delete(key);
    this.tables.set(key, buildCockroachTableSchemas(table));
  }

  private resolveTable(topicValue: unknown, value: Readonly<Record<string, unknown>>): CockroachTableId {
    const topic = typeof topicValue === 'string' ? topicValue : null;
    const direct = topic === null ? undefined : this.kafkaTopics.get(topic);
    if (direct !== undefined) return direct;
    const source = isRecord(value.source) ? value.source : value;
    const schema = source.schema_name ?? source.schema ?? source.table_schema;
    const tableName = source.table_name ?? source.table;
    const database = source.database_name ?? source.db ?? source.database ?? this.options.connection.database;
    if (typeof schema === 'string' && typeof tableName === 'string' && typeof database === 'string') {
      const table = this.tables.get(`${database}.${schema}.${tableName}`)?.table;
      if (table !== undefined) return table;
    }
    if (topic !== null) {
      const withoutPrefix = topic.startsWith(`${this.options.topicPrefix}.`)
        ? topic.slice(this.options.topicPrefix.length + 1)
        : topic;
      for (const { table } of this.tables.values()) {
        if (withoutPrefix === cockroachTableKey(table) || withoutPrefix === `${table.schema}.${table.table}`) return table;
      }
      const matches = [...this.tables.values()].filter(({ table }) => withoutPrefix === table.table);
      if (matches.length === 1) return matches[0]!.table;
    }
    throw new ConnectDataError(`CockroachDB changefeed row belongs to no captured table: ${topic ?? 'unnamed table'}`);
  }

  private offsetForMessage(
    kafkaPosition: KafkaPosition | null,
    positionKey: string | null,
  ): OffsetState {
    this.offsets = Object.freeze({
      ...this.offsets,
      [SNAPSHOT_COMPLETED_KEY]: this.snapshotCompleted ? 'true' : 'false',
      ...(kafkaPosition === null || positionKey === null ? {} : {
        [`${CONSUMER_OFFSET_PREFIX}${positionKey}`]: BigInt(kafkaPosition.offset),
      }),
    });
    return this.offsets;
  }

  private createHeartbeatRecord(): SourceRecord {
    const timestamp = Date.now();
    const value = new Struct(HEARTBEAT_SCHEMA).put('ts_ms', BigInt(timestamp));
    return new SourceRecord({
      sourcePartition: { server: this.options.topicPrefix },
      sourceOffset: this.offsets,
      topic: `__debezium-heartbeat.${this.options.topicPrefix}`,
      keySchema: HEARTBEAT_KEY_SCHEMA,
      key: new Struct(HEARTBEAT_KEY_SCHEMA).put('serverName', this.options.topicPrefix),
      valueSchema: HEARTBEAT_SCHEMA,
      value,
      timestamp,
    });
  }

  private readCursor(): string | null {
    const cursor = this.offsets[OFFSET_CURSOR_KEY];
    return typeof cursor === 'string' ? cursor : null;
  }

  private readTimestampMs(): bigint {
    return offsetInteger(this.offsets[OFFSET_TIMESTAMP_KEY]);
  }

  private readConsumerOffset(positionKey: string): bigint | null {
    const value = this.offsets[`${CONSUMER_OFFSET_PREFIX}${positionKey}`];
    return value === undefined || value === null ? null : offsetInteger(value);
  }

  private fail(error: unknown): void {
    if (this.stopped || this.finished) return;
    this.finished = true;
    this.stopController.abort();
    this.queue.fail(error instanceof Error ? redactSinkUri(error, this.options.sinkUri) : new Error(String(error)));
    void this.closeTransports();
  }

  private finishCapture(): void {
    this.finished = true;
    this.queue.finish();
  }

  private async closeSinklessClient(): Promise<void> {
    const client = this.client;
    this.client = null;
    if (client !== null) await client.end().catch(() => undefined);
  }

  private async closeTransports(): Promise<void> {
    const consumer = this.kafkaConsumer;
    this.kafkaConsumer = null;
    if (consumer !== null) {
      await consumer.stop().catch(() => undefined);
      await consumer.disconnect().catch(() => undefined);
    }
    await this.closeSinklessClient();
    const metadataClient = this.metadataClient;
    this.metadataClient = null;
    if (metadataClient !== null) await metadataClient.end().catch(() => undefined);
  }
}

class SourceRecordQueue {
  private readonly records: SourceRecord[] = [];
  private readonly waiters: Array<{
    readonly resolve: (record: SourceRecord | null) => void;
    readonly reject: (error: Error) => void;
    readonly signal: AbortSignal;
    readonly onAbort: () => void;
  }> = [];
  private readonly spaceWaiters: Array<() => void> = [];
  private error: Error | null = null;
  private closed = false;

  isFull(): boolean {
    return !this.closed && this.records.length >= MAX_QUEUED_RECORDS;
  }

  async waitForSpace(): Promise<void> {
    while (this.isFull()) await new Promise<void>((resolve) => this.spaceWaiters.push(resolve));
  }

  private releaseSpaceWaiters(): void {
    for (const resolve of this.spaceWaiters.splice(0)) resolve();
  }

  push(...records: readonly SourceRecord[]): void {
    if (this.closed || this.error !== null) return;
    for (const record of records) {
      const waiter = this.waiters.shift();
      if (waiter === undefined) this.records.push(record);
      else {
        waiter.signal.removeEventListener('abort', waiter.onAbort);
        waiter.resolve(record);
      }
    }
  }

  take(signal: AbortSignal): Promise<readonly SourceRecord[] | null> {
    if (this.records.length > 0) {
      const records = Object.freeze(this.records.splice(0, 100));
      this.releaseSpaceWaiters();
      return Promise.resolve(records);
    }
    if (this.error !== null) return Promise.reject(this.error);
    if (this.closed || signal.aborted) return Promise.resolve(null);
    return new Promise((resolve, reject) => {
      const onAbort = (): void => {
        const index = this.waiters.findIndex((waiter) => waiter.onAbort === onAbort);
        if (index >= 0) this.waiters.splice(index, 1);
        resolve(null);
      };
      this.waiters.push({
        resolve: (record) => resolve(record === null ? null : Object.freeze([record])),
        reject,
        signal,
        onAbort,
      });
      signal.addEventListener('abort', onAbort, { once: true });
    });
  }

  finish(): void {
    this.closed = true;
    this.releaseSpaceWaiters();
    if (this.records.length > 0) return;
    for (const waiter of this.waiters.splice(0)) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
      waiter.resolve(null);
    }
  }

  fail(error: Error): void {
    this.error = error;
    this.closed = true;
    this.records.length = 0;
    this.releaseSpaceWaiters();
    for (const waiter of this.waiters.splice(0)) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
      waiter.reject(error);
    }
  }
}

function toClientConfig(connection: CockroachDbConnectionOptions, timeoutMs: number): ClientConfig {
  return {
    host: connection.host,
    port: connection.port ?? 26257,
    database: connection.database,
    user: connection.user,
    password: connection.password,
    ssl: connection.ssl,
    connectionTimeoutMillis: timeoutMs,
    application_name: 'debezium-typescript-cockroachdb',
    types: {
      getTypeParser: (oid, format) => oid === 114 || oid === 3802
        ? (value: string) => value
        : optionalPg.types.getTypeParser(oid, format),
    },
  };
}

function kafkaBrokers(options: NormalizedCockroachDbConnectorOptions): string[] {
  const configured = options.kafkaBootstrapServers?.trim();
  if (configured !== undefined && configured.length > 0) {
    const brokers = configured.split(',').map((broker) => broker.trim()).filter((broker) => broker.length > 0);
    if (brokers.length > 0) return brokers;
  }
  const uri = options.sinkUri;
  if (uri === undefined) throw new ConnectDataError('Kafka changefeed requires a sink URI or explicit bootstrap servers');
  const authority = uri.replace(/^[a-z][a-z0-9+.-]*:\/\//i, '').split(/[/?#]/, 1)[0];
  const broker = authority?.split('@').at(-1);
  if (broker === undefined || broker.length === 0) throw new ConnectDataError('Could not derive Kafka brokers from cockroachdb.changefeed.sink.uri');
  return broker.split(',').map((item) => item.trim()).filter((item) => item.length > 0);
}

function kafkaConsumerTls(options: NormalizedCockroachDbConnectorOptions): {
  readonly ca?: string;
  readonly cert?: string;
  readonly key?: string;
} | undefined {
  const ca = options.sinkTlsCaCertFile === undefined ? undefined : readFileSync(options.sinkTlsCaCertFile, 'utf8');
  const cert = options.sinkTlsClientCertFile === undefined ? undefined : readFileSync(options.sinkTlsClientCertFile, 'utf8');
  const key = options.sinkTlsClientKeyFile === undefined ? undefined : readFileSync(options.sinkTlsClientKeyFile, 'utf8');
  if (ca === undefined && cert === undefined && key === undefined) return undefined;
  return {
    ...(ca === undefined ? {} : { ca }),
    ...(cert === undefined ? {} : { cert }),
    ...(key === undefined ? {} : { key }),
  };
}

function normalizeUdtName(udtName: string, dataType: string): string {
  if (udtName.startsWith('_')) return `${dataType}[]`;
  if (udtName === 'vector') return 'vector';
  if (udtName === 'bool') return 'boolean';
  if (udtName === 'int2') return 'smallint';
  if (udtName === 'int4') return 'integer';
  if (udtName === 'int8') return 'bigint';
  if (udtName === 'float4') return 'real';
  if (udtName === 'float8') return 'double precision';
  if (udtName === 'bytea') return 'bytea';
  return dataType;
}

function asText(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  if (value === undefined || value === null) return '';
  return stringifyConnectJson(value);
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}

function offsetInteger(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === 'string' && /^-?\d+$/.test(value)) return BigInt(value);
  return 0n;
}

function isSnapshotCompleted(value: unknown): boolean {
  return value === true || value === 'true';
}

function partitionTables(tables: readonly CockroachTableId[], maxTablesPerChangefeed: number): CockroachTableId[][] {
  if (maxTablesPerChangefeed <= 0 || tables.length <= maxTablesPerChangefeed) return [[...tables]];
  const groups: CockroachTableId[][] = [];
  for (let index = 0; index < tables.length; index += maxTablesPerChangefeed) {
    groups.push(tables.slice(index, index + maxTablesPerChangefeed));
  }
  return groups;
}

function hasPriorCursor(cursor: string | null): boolean {
  return cursor !== null && cursor.length > 0 && cursor !== 'initial' && cursor !== 'now';
}

class CockroachChangefeedEndedError extends ConnectDataError {
  constructor() {
    super('CockroachDB sinkless changefeed ended before the task was stopped');
  }
}

function retryDelay(attempt: number): number {
  return Math.min(1_000 * 2 ** (attempt - 1), MAX_RETRY_DELAY_MS);
}

function isConnectionError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const code = (error as { readonly code?: unknown }).code;
  if (typeof code === 'string') {
    return /^(?:08...|57P01|57P02|57P03|40001|40003|40P01)$/.test(code) ||
      ['ECONNRESET', 'ECONNREFUSED', 'ECONNABORTED', 'EPIPE', 'ETIMEDOUT', 'EHOSTUNREACH', 'ENETUNREACH', 'EAI_AGAIN', 'ENOTFOUND']
        .includes(code);
  }
  return /^(?:Connection terminated|timeout expired|Client has encountered a connection error)/.test(error.message);
}

/** Tells errors that can disappear from those that need a change to the statement, the login, or the data. */
function isRetriableChangefeedError(error: unknown): boolean {
  if (error instanceof CockroachChangefeedEndedError) return true;
  if (!(error instanceof Error)) return false;
  const code = (error as { readonly code?: unknown }).code;
  return typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code) && !/^(?:0A|22|28|3D|42)/.test(code) &&
    !CURSOR_ERROR.test(error.message);
}

function cockroachKeyNames(keyJson: string | null): readonly string[] | null {
  if (keyJson === null) return null;
  const parsed = parseConnectJson(Buffer.from(keyJson, 'utf8'));
  if (!isRecord(parsed)) return null;
  const key = isRecord(parsed.schema) && isRecord(parsed.payload) ? parsed.payload : parsed;
  return Object.keys(key);
}

function hasRowShape(
  table: CockroachTableDefinition,
  rowNames: readonly string[] | null,
  keyNames: readonly string[] | null,
): boolean {
  if (keyNames !== null && !sameNames(keyNames, table.primaryKey)) return false;
  return rowNames === null || sameNames(rowNames, table.columns.map((column) => column.name));
}

function sameNames(first: readonly string[], second: readonly string[]): boolean {
  return first.length === second.length && first.every((name) => second.includes(name));
}

function redactSinkUri(error: unknown, sinkUri: string | undefined): Error {
  const source = error instanceof Error ? error : new Error(String(error));
  if (sinkUri === undefined) return source;
  const escaped = sinkUri.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const statementUri = new RegExp(`${escaped}(?:[?&]topic_prefix=[^'\\s]*)?`, 'g');
  return new ConnectDataError(source.message.replace(statementUri, '[redacted sink URI]'), { cause: source });
}
