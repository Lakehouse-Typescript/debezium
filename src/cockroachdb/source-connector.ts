import { Buffer } from 'node:buffer';
import { readFileSync } from 'node:fs';
import { optionalDependency } from '../core/optional-dependency.js';
import type { Client, ClientConfig } from 'pg';
import { Kafka, type Consumer } from 'kafkajs';
import { ConnectDataError } from '../connect/data.js';
import { stringifyConnectJson } from '../connect/converter.js';
import type { ConnectorConfig, SourceConnector, SourceConnectorContext, SourceTask, SourceTaskContext } from '../connect/connector.js';
import { Schema, Struct } from '../connect/data.js';
import { SourceRecord } from '../connect/record.js';
import { eventTimestampValues } from '../connect/timestamp.js';
import { compileWholeValueRegex } from '../core/regex.js';
import { buildCockroachChangefeedQuery, cockroachSinkTopicName, cockroachSinkTopicPrefix, cockroachTableKey, type CockroachTableId } from './changefeed.js';
import {
  assertReusableCockroachChangefeed,
  descriptionCapturesTable,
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
  createCockroachSourceRecords,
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

interface OffsetState {
  readonly [key: string]: unknown;
}

const OFFSET_CURSOR_KEY = 'offset.cursor';
const OFFSET_TIMESTAMP_KEY = 'offset.timestamp';
const SNAPSHOT_COMPLETED_KEY = 'snapshot_completed';
const CONSUMER_OFFSET_PREFIX = 'consumer.offset.';
const MAX_DEDUP_CACHE_SIZE = 10_000;
const HEARTBEAT_SCHEMA = Schema.struct([
  { name: 'ts_ms', schema: Schema.primitive('int64') },
], { name: 'io.debezium.connector.common.Heartbeat', version: 1 });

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
}

class CockroachDbSourceTask implements SourceTask {
  private readonly queue = new SourceRecordQueue();
  private readonly tables = new Map<string, CockroachTableSchemas>();
  private readonly kafkaTopics = new Map<string, CockroachTableSchemas>();
  private readonly processedEvents = new Map<string, true>();
  private client: Client | null = null;
  private metadataClient: Client | null = null;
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
  private startOperation: Promise<void> | null = null;
  private schemaRefreshOperation: Promise<void> | null = null;

  constructor(private readonly options: NormalizedCockroachDbConnectorOptions) {}

  async start(_config: ConnectorConfig, context: SourceTaskContext): Promise<void> {
    if (this.context !== null) throw new ConnectDataError('CockroachDB source task can only start once');
    this.context = context;
    const partition = { server: this.options.topicPrefix };
    const stored = await context.offsets.getOffset(partition);
    this.offsets = stored === null ? {} : stored as OffsetState;
    const hasStoredPosition = stored !== null;
    const storedCursor = this.readCursor();
    const storedTimestampMs = stored === null
      ? BigInt(Date.now())
      : offsetInteger(this.offsets[OFFSET_TIMESTAMP_KEY]);
    this.sourceTimestampNanos = storedTimestampMs * 1_000_000n;
    const snapshotWasInProgress = hasStoredPosition && !isSnapshotCompleted(this.offsets[SNAPSHOT_COMPLETED_KEY]);
    this.snapshotDataEnabled = this.options.snapshotter.shouldSnapshotData(hasStoredPosition, snapshotWasInProgress);
    this.streamEnabled = this.options.snapshotter.shouldStream();
    this.snapshotCompleted = !this.snapshotDataEnabled;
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
      await this.openDatabase();
      await this.loadTables();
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

  poll(): Promise<readonly SourceRecord[] | null> {
    if (this.context === null) throw new ConnectDataError('CockroachDB source task has not started');
    return this.queue.take(this.context.signal);
  }

  isFinished(): boolean {
    return this.finished;
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    this.finished = true;
    this.queue.finish();
    await this.closeTransports();
    await this.startOperation?.catch(() => undefined);
  }

  private async openDatabase(): Promise<void> {
    const config = toClientConfig(this.options.connection, this.options.connectionTimeoutMs);
    const client = new optionalPg.Client(config);
    this.client = client;
    await client.connect();
    const metadataClient = new optionalPg.Client(config);
    this.metadataClient = metadataClient;
    await metadataClient.connect();
  }

  private async loadTables(): Promise<void> {
    const client = this.requireMetadataClient();
    const columns = await client.query<TableColumnRow>(
      `SELECT table_schema, table_name, column_name, data_type, udt_name, is_nullable, numeric_scale, ordinal_position
       FROM information_schema.columns
       WHERE table_catalog = $1
         AND table_schema NOT IN ('information_schema', 'pg_catalog', 'crdb_internal')
       ORDER BY table_schema, table_name, ordinal_position`,
      [this.options.connection.database],
    );
    const keys = await client.query<PrimaryKeyRow>(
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
    for (const [key, group] of groups) {
      const table: CockroachTableDefinition = Object.freeze({
        ...group.id,
        columns: Object.freeze(group.columns),
        primaryKey: Object.freeze(keyColumns.get(key) ?? []),
        valueColumnNames: Object.freeze(group.columns
          .filter((column) => this.matchesColumn(group.id, column.name))
          .map((column) => column.name)),
      });
      const schemas = buildCockroachTableSchemas(table);
      this.tables.set(key, schemas);
      if (this.options.sinkType === 'kafka') this.kafkaTopics.set(cockroachSinkTopicName(this.options, table), schemas);
    }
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
    if (this.options.sinkType === 'sinkless') await this.startSinklessChangefeed();
    else await this.startKafkaChangefeed();
  }

  private async startSinklessChangefeed(): Promise<void> {
    const cursor = this.readCursor();
    try {
      await this.consumeSinklessChangefeed(cursor, this.snapshotCompleted);
    } catch (error) {
      if (!(error instanceof RecoverableCockroachCursorError)) throw error;
      this.beginInitialScanRecovery();
      await this.consumeSinklessChangefeed(null, false);
    }
  }

  private async startKafkaChangefeed(): Promise<void> {
    const tables = [...this.tables.values()].map(({ table }) => table);
    for (const tableGroup of partitionTables(tables, this.options.maxTablesPerChangefeed)) {
      const reusable = await this.findReusableChangefeed(tableGroup);
      if (reusable === null) {
        try {
          await this.requireClient().query(buildCockroachChangefeedQuery(
            this.options,
            tableGroup,
            this.readCursor(),
            this.snapshotCompleted,
            this.initialScanMode(),
          ));
        } catch (error) {
          if (!this.shouldRecoverFromInvalidCursor(error, hasPriorCursor(this.readCursor()))) {
            throw redactSinkUri(error, this.options.sinkUri);
          }
          this.beginInitialScanRecovery();
          try {
            await this.requireClient().query(buildCockroachChangefeedQuery(
              this.options,
              tableGroup,
              null,
              false,
              this.initialScanMode(),
            ));
          } catch (retryError) {
            throw redactSinkUri(retryError, this.options.sinkUri);
          }
        }
      }
    }
    const brokers = kafkaBrokers(this.options);
    const ssl = kafkaConsumerTls(this.options);
    const kafka = new Kafka({
      clientId: this.options.kafkaGroupId ?? `${this.options.topicPrefix}-cockroachdb`,
      brokers,
      ...(ssl === undefined ? {} : { ssl }),
    });
    const consumer = kafka.consumer({ groupId: this.options.kafkaGroupId ?? `${this.options.topicPrefix}-cockroachdb` });
    this.kafkaConsumer = consumer;
    await consumer.connect();
    await consumer.subscribe({ topics: [...this.kafkaTopics.keys()], fromBeginning: this.options.kafkaAutoOffsetReset === 'earliest' });
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
      for (const [topic, partitions] of Object.entries(payload.memberAssignment)) {
        for (const partition of partitions) {
          const committed = this.readConsumerOffset(topic, partition);
          if (committed !== null) {
            consumer.seek({ topic, partition, offset: (committed + 1n).toString() });
          }
        }
      }
    });
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message }) => {
        if (this.stopped || this.finished) return;
        const positionKey = `${topic}:${partition}`;
        const committed = this.readConsumerOffset(topic, partition);
        if (committed !== null && BigInt(message.offset) <= committed) return;
        await this.processMessage(
          message.key,
          message.value,
          { topic, partition, offset: message.offset },
          positionKey,
          topic,
        );
        if (this.options.kafkaConsumerOffsetCommitEnabled) {
          await consumer.commitOffsets([{
            topic,
            partition,
            offset: (BigInt(message.offset) + 1n).toString(),
          }]);
        }
      },
    });
  }

  private async findReusableChangefeed(tables: readonly CockroachTableId[]): Promise<CockroachChangefeedJob | null> {
    let jobs: CockroachChangefeedJob[];
    try {
      const result = await this.requireMetadataClient().query<CockroachChangefeedJob>(
        "SELECT job_id, status, description FROM [SHOW CHANGEFEED JOBS] " +
        "WHERE status IN ('running', 'paused', 'pause-requested')",
      );
      jobs = result.rows;
    } catch {
      return null;
    }
    const job = findReusableCockroachChangefeed(jobs, tables, cockroachSinkTopicPrefix(this.options));
    if (job === null) return null;
    const coveredTable = tables.find((candidate) => job.description !== null && descriptionCapturesTable(job.description, candidate));
    if (coveredTable === undefined) return null;
    assertReusableCockroachChangefeed(job, coveredTable, cockroachSinkTopicPrefix(this.options), this.options.includeDiff);
    return job;
  }

  private consumeSinklessChangefeed(cursor: string | null, snapshotCompleted: boolean): Promise<void> {
    const query = new optionalPg.Query(buildCockroachChangefeedQuery(
      this.options,
      [...this.tables.values()].map(({ table }) => table),
      cursor,
      snapshotCompleted,
      this.initialScanMode(),
    ));
    const hasPriorOffset = hasPriorCursor(cursor);
    return new Promise((resolve, reject) => {
      let receivedRow = false;
      let settled = false;
      let processing = Promise.resolve();
      const rejectOnce = (error: unknown): void => {
        if (settled) return;
        settled = true;
        reject(error);
      };
      query.on('row', (row: Record<string, unknown>) => {
        receivedRow = true;
        processing = processing.then(() => this.processMessage(row.key, row.value, null, null, row.topic ?? row.table));
        void processing.catch(rejectOnce);
      });
      query.on('error', (error: Error) => {
        if (this.stopped) return rejectOnce(error);
        if (!receivedRow && this.shouldRecoverFromInvalidCursor(error, hasPriorOffset)) {
          return rejectOnce(new RecoverableCockroachCursorError(error));
        }
        rejectOnce(redactSinkUri(error, this.options.sinkUri));
      });
      query.on('end', () => {
        void processing.then(() => {
          if (settled) return;
          if (!this.stopped) {
            if (!this.streamEnabled) this.finishCapture();
            else this.finishCapture(new ConnectDataError('CockroachDB sinkless changefeed ended before the task was stopped'));
          }
          settled = true;
          resolve();
        }, rejectOnce);
      });
      this.requireClient().query(query);
    });
  }

  private shouldRecoverFromInvalidCursor(error: unknown, hasPriorOffset: boolean): boolean {
    if (!hasPriorOffset || !this.options.snapshotter.shouldSnapshotOnDataError()) return false;
    const pending: unknown[] = [error];
    const seen = new Set<object>();
    while (pending.length > 0) {
      const current = pending.pop();
      if (current instanceof Error) {
        if (seen.has(current)) continue;
        seen.add(current);
        const message = current.message.toLowerCase();
        if (message.includes('do the targets exist at the specified cursor time') ||
          message.includes('must be after replica gc threshold')) return true;
        if (current.cause !== undefined) pending.push(current.cause);
      } else if (typeof current === 'object' && current !== null) {
        if (seen.has(current)) continue;
        seen.add(current);
        const message = Reflect.get(current, 'message');
        if (typeof message === 'string') {
          const normalized = message.toLowerCase();
          if (normalized.includes('do the targets exist at the specified cursor time') ||
            normalized.includes('must be after replica gc threshold')) return true;
        }
        const cause = Reflect.get(current, 'cause');
        if (cause !== undefined) pending.push(cause);
      }
    }
    return false;
  }

  private beginInitialScanRecovery(): void {
    this.snapshotDataEnabled = true;
    this.snapshotCompleted = false;
    this.offsets = Object.freeze({
      ...this.offsets,
      [OFFSET_CURSOR_KEY]: null,
      [SNAPSHOT_COMPLETED_KEY]: 'false',
    });
  }

  private initialScanMode(): 'yes' | 'no' | 'only' {
    if (!this.snapshotDataEnabled) return 'no';
    return this.streamEnabled ? 'yes' : 'only';
  }

  private async processMessage(
    keyValue: unknown,
    valueValue: unknown,
    kafkaPosition: { readonly topic: string; readonly partition: number; readonly offset: string } | null,
    positionKey: string | null,
    topicValue: unknown,
  ): Promise<void> {
    if (valueValue === null || valueValue === undefined) return;
    const valueJson = asText(valueValue);
    const value = parseCockroachChangefeedJson(valueJson);
    const payload = isRecord(value.payload) ? value.payload : value;
    if (isCockroachResolvedValue(value) && typeof payload.resolved === 'string') {
      const timestamp = parseCockroachTimestamp(payload.resolved);
      const timestampMs = timestamp === null ? 0n : eventTimestampValues(timestamp).milliseconds;
      this.sourceTimestampNanos = timestamp === null
        ? 0n
        : timestamp.epochSeconds * 1_000_000_000n + BigInt(timestamp.nanoseconds);
      this.offsets = Object.freeze({
        ...this.offsets,
        [OFFSET_CURSOR_KEY]: payload.resolved,
        [OFFSET_TIMESTAMP_KEY]: timestampMs,
        [SNAPSHOT_COMPLETED_KEY]: 'true',
        ...(kafkaPosition === null || positionKey === null ? {} : {
          [`${CONSUMER_OFFSET_PREFIX}${positionKey}`]: BigInt(kafkaPosition.offset),
        }),
      });
      this.snapshotCompleted = true;
      const now = Date.now();
      const heartbeatDue = this.options.heartbeatIntervalMs > 0 &&
        now - this.lastHeartbeatAt >= this.options.heartbeatIntervalMs;
      if (heartbeatDue || !this.streamEnabled) {
        this.lastHeartbeatAt = now;
        this.queue.push(this.createHeartbeatRecord(payload.resolved));
      }
      if (!this.streamEnabled) this.finishCapture();
      return;
    }
    let table = this.resolveTable(topicValue, payload);
    if (table === null) return;
    if (this.needsSchemaRefresh(table, payload)) {
      await this.refreshSchemas();
      table = this.tables.get(cockroachTableKey(table))?.table ?? null;
      if (table === null) return;
    }
    const key = keyValue ?? payload.key;
    const keyJson = key === null || key === undefined ? null : asText(key);
    const source = isRecord(payload.source) ? payload.source : null;
    const commitTimestamp = typeof payload.updated === 'string' ? payload.updated
      : this.options.includeUpdated && typeof source?.ts_hlc === 'string' ? source.ts_hlc : null;
    const committed = commitTimestamp === null ? null : parseCockroachTimestamp(commitTimestamp);
    const commitTimes = committed === null ? null : eventTimestampValues(committed);
    // The top-level ts_ns is the processing time, so it cannot identify a row version.
    const eventId = kafkaPosition !== null
      ? stringifyConnectJson(['kafka', kafkaPosition.topic, kafkaPosition.partition, kafkaPosition.offset])
      : commitTimestamp !== null && keyJson !== null
        ? stringifyConnectJson(['commit', cockroachTableKey(table), commitTimestamp, payload.op ?? null, keyJson])
        : null;
    if (eventId !== null && this.processedEvents.has(eventId)) return;
    const offset = this.offsetForMessage(kafkaPosition, positionKey);
    const records = createCockroachSourceRecords(this.tables.get(cockroachTableKey(table))!, keyJson, value, {
      sourcePartition: { server: this.options.topicPrefix },
      sourceOffset: offset,
      topicPrefix: this.options.topicPrefix,
      resolvedTimestamp: this.readCursor(),
      sourceTimestampMs: commitTimes?.milliseconds ?? this.readTimestampMs(),
      sourceTimestampNanos: commitTimes?.nanoseconds ?? this.sourceTimestampNanos,
      tombstonesOnDelete: this.options.tombstonesOnDelete,
    });
    this.queue.push(...records);
    if (eventId !== null) {
      this.processedEvents.set(eventId, true);
      if (this.processedEvents.size > MAX_DEDUP_CACHE_SIZE) {
        const oldest = this.processedEvents.keys().next().value;
        if (oldest !== undefined) this.processedEvents.delete(oldest);
      }
    }
  }

  private needsSchemaRefresh(table: CockroachTableId, value: Readonly<Record<string, unknown>>): boolean {
    const data = isRecord(value.after) ? value.after : isRecord(value.before) ? value.before : null;
    if (data === null) return false;
    const current = this.tables.get(cockroachTableKey(table));
    if (current === undefined) return false;
    const columns = new Set(current.table.columns.map((column) => column.name));
    if (Object.keys(data).some((name) => !columns.has(name))) return true;
    return current.table.columns.some((column) => !column.nullable && !Object.hasOwn(data, column.name));
  }

  private async refreshSchemas(): Promise<void> {
    if (this.schemaRefreshOperation !== null) return this.schemaRefreshOperation;
    this.schemaRefreshOperation = (async () => {
      this.tables.clear();
      this.kafkaTopics.clear();
      await this.loadTables();
    })();
    try {
      await this.schemaRefreshOperation;
    } finally {
      this.schemaRefreshOperation = null;
    }
  }

  private resolveTable(topicValue: unknown, value: Readonly<Record<string, unknown>>): CockroachTableId | null {
    const topic = typeof topicValue === 'string' ? topicValue : null;
    if (topic !== null) {
      const direct = this.kafkaTopics.get(topic);
      if (direct !== undefined) return direct.table;
      const withoutPrefix = topic.startsWith(`${this.options.topicPrefix}.`)
        ? topic.slice(this.options.topicPrefix.length + 1)
        : topic;
      for (const { table } of this.tables.values()) {
        if (withoutPrefix === cockroachTableKey(table) || withoutPrefix === `${table.schema}.${table.table}`) return table;
      }
      const matches = [...this.tables.values()].filter(({ table }) => withoutPrefix === table.table);
      if (matches.length === 1) return matches[0]!.table;
    }
    const source = isRecord(value.source) ? value.source : value;
    const schema = source.schema_name ?? source.schema ?? source.table_schema;
    const tableName = source.table_name ?? source.table;
    const database = source.database_name ?? source.db ?? source.database ?? this.options.connection.database;
    if (typeof schema !== 'string' || typeof tableName !== 'string' || typeof database !== 'string') return null;
    return this.tables.get(`${database}.${schema}.${tableName}`)?.table ?? null;
  }

  private offsetForMessage(
    kafkaPosition: { readonly topic: string; readonly partition: number; readonly offset: string } | null,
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

  private createHeartbeatRecord(cursor: string): SourceRecord {
    const timestamp = Date.now();
    const value = new Struct(HEARTBEAT_SCHEMA).put('ts_ms', BigInt(timestamp));
    return new SourceRecord({
      sourcePartition: { server: this.options.topicPrefix },
      sourceOffset: Object.freeze({ ...this.offsets, [OFFSET_CURSOR_KEY]: cursor }),
      topic: `${this.options.topicPrefix}.heartbeat`,
      keySchema: Schema.STRING_SCHEMA,
      key: this.options.topicPrefix,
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

  private readConsumerOffset(topic: string, partition: number): bigint | null {
    const value = this.offsets[`${CONSUMER_OFFSET_PREFIX}${topic}:${partition}`];
    return value === undefined || value === null ? null : offsetInteger(value);
  }

  private requireClient(): Client {
    if (this.client === null) throw new ConnectDataError('CockroachDB source task database connection is not open');
    return this.client;
  }

  private requireMetadataClient(): Client {
    if (this.metadataClient === null) throw new ConnectDataError('CockroachDB source task metadata connection is not open');
    return this.metadataClient;
  }

  private fail(error: unknown): void {
    if (this.stopped || this.finished) return;
    this.finished = true;
    this.queue.fail(error instanceof Error ? redactSinkUri(error, this.options.sinkUri) : new Error(String(error)));
    void this.closeTransports();
  }

  private finishCapture(error?: Error): void {
    this.finished = true;
    if (error === undefined) this.queue.finish();
    else this.queue.fail(error);
  }

  private async closeTransports(): Promise<void> {
    const consumer = this.kafkaConsumer;
    this.kafkaConsumer = null;
    if (consumer !== null) {
      await consumer.stop().catch(() => undefined);
      await consumer.disconnect().catch(() => undefined);
    }
    const client = this.client;
    this.client = null;
    if (client !== null) await client.end().catch(() => undefined);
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
  private error: Error | null = null;
  private closed = false;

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
    if (this.records.length > 10_000) this.fail(new ConnectDataError('CockroachDB source queue exceeded 10000 records'));
  }

  take(signal: AbortSignal): Promise<readonly SourceRecord[] | null> {
    if (this.records.length > 0) return Promise.resolve(Object.freeze(this.records.splice(0, 100)));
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

class RecoverableCockroachCursorError extends Error {
  constructor(cause: unknown) {
    super('CockroachDB rejected the stored changefeed cursor', { cause });
    this.name = 'RecoverableCockroachCursorError';
  }
}

function redactSinkUri(error: unknown, sinkUri: string | undefined): Error {
  const source = error instanceof Error ? error : new Error(String(error));
  if (sinkUri === undefined) return source;
  const escaped = sinkUri.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const statementUri = new RegExp(`${escaped}(?:[?&]topic_prefix=[^'\\s]*)?`, 'g');
  return new ConnectDataError(source.message.replace(statementUri, '[redacted sink URI]'), { cause: source });
}
