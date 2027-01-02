/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { Client, ClientConfig, QueryResultRow } from 'pg';
import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { ConnectRecord, RecordHeader } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { Envelope } from '../connect/envelope.js';

const optionalPg = optionalDependency<typeof import('pg')>('pg');

export const TimescaleDbHeader = Object.freeze({
  CHUNK_TABLE: '__debezium_timescaledb_chunk_table',
  CHUNK_SCHEMA: '__debezium_timescaledb_chunk_schema',
  HYPERTABLE_TABLE: '__debezium_timescaledb_hypertable_table',
  HYPERTABLE_SCHEMA: '__debezium_timescaledb_hypertable_schema',
} as const);

interface TableId {
  readonly schema: string;
  readonly table: string;
}

interface ChunkRow extends QueryResultRow {
  chunk_schema: string | null;
  chunk_table: string | null;
  hypertable_schema: string | null;
  hypertable_table: string | null;
}

interface HypertableRow extends QueryResultRow {
  id: number;
  schema_name: string;
  table_name: string;
}

interface AggregateRow extends QueryResultRow {
  schema_name: string | null;
  table_name: string | null;
  aggregate_schema: string | null;
  aggregate_table: string | null;
}

interface ExtensionRow extends QueryResultRow {
  extversion: string;
}

interface TimescaleMetadata {
  readonly chunkToHypertable: Map<string, TableId>;
  readonly hypertableToAggregate: Map<string, TableId>;
  readonly hypertablesById: Map<number, TableId>;
}

export class TimescaleDb<R extends ConnectRecord<R>> implements Transformation<R> {
  private targetTopicPrefix = 'timescaledb';
  private schemaNames = new Set(['_timescaledb_internal']);
  private clientConfig: ClientConfig | null = null;
  private client: Client | null = null;
  private metadata: TimescaleMetadata | null = null;
  private metadataLoad: Promise<TimescaleMetadata> | null = null;

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.targetTopicPrefix = readString(config['target.topic.prefix'], 'timescaledb', 'target.topic.prefix');
    this.schemaNames = new Set(readStringList(config['schema.list'], ['_timescaledb_internal'], 'schema.list'));
    const host = readOptionalString(config['database.hostname'], 'database.hostname');
    const database = readOptionalString(config['database.dbname'], 'database.dbname');
    const port = readOptionalPort(config['database.port']);
    const user = readOptionalString(config['database.user'], 'database.user');
    const password = readOptionalString(config['database.password'], 'database.password');
    const sslMode = readOptionalString(config['database.sslmode'], 'database.sslmode');
    this.clientConfig = {
      ...(host === undefined ? {} : { host }),
      ...(port === undefined ? {} : { port }),
      ...(database === undefined ? {} : { database }),
      ...(user === undefined ? {} : { user }),
      ...(password === undefined ? {} : { password }),
      ...(sslMode === undefined || sslMode === 'disable' || sslMode === 'allow' ? {} : {
        ssl: { rejectUnauthorized: sslMode === 'verify-ca' || sslMode === 'verify-full' },
      }),
    };
    this.metadata = null;
    this.metadataLoad = null;
  }

  apply(record: R): R | null {
    const source = envelopeSource(record);
    if (source === null || !this.schemaNames.has(source.schema)) return record;
    if (this.metadata === null) {
      throw new ConnectDataError('TimescaleDb metadata requires TransformationChain.applyAsync');
    }
    return this.routeRecord(record, source, this.metadata);
  }

  async applyAsync(record: R): Promise<R | null> {
    const source = envelopeSource(record);
    if (source === null || !this.schemaNames.has(source.schema)) return record;
    const metadata = await this.loadMetadata();
    const chunk = { schema: source.schema, table: source.table };
    if (!metadata.chunkToHypertable.has(tableKey(chunk)) && droppedChunkHypertable(chunk, metadata) === null) {
      return this.routeRecord(record, source, await this.loadMetadata(true));
    }
    return this.routeRecord(record, source, metadata);
  }

  async close(): Promise<void> {
    const client = this.client;
    this.client = null;
    this.metadata = null;
    if (client !== null) await client.end();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private routeRecord(record: R, source: { readonly struct: Struct; readonly schema: string; readonly table: string }, metadata: TimescaleMetadata): R {
    const chunk: TableId = { schema: source.schema, table: source.table };
    const hypertable = metadata.chunkToHypertable.get(tableKey(chunk)) ?? droppedChunkHypertable(chunk, metadata);
    if (hypertable === null) return record;
    const aggregate = metadata.hypertableToAggregate.get(tableKey(hypertable)) ?? null;
    const target = aggregate ?? hypertable;
    source.struct.put('schema', target.schema);
    source.struct.put('table', target.table);
    const headers: RecordHeader[] = [
      ...record.headers,
      { key: TimescaleDbHeader.CHUNK_TABLE, schema: Schema.STRING_SCHEMA, value: chunk.table },
      { key: TimescaleDbHeader.CHUNK_SCHEMA, schema: Schema.STRING_SCHEMA, value: chunk.schema },
    ];
    if (aggregate !== null) {
      headers.push(
        { key: TimescaleDbHeader.HYPERTABLE_TABLE, schema: Schema.STRING_SCHEMA, value: hypertable.table },
        { key: TimescaleDbHeader.HYPERTABLE_SCHEMA, schema: Schema.STRING_SCHEMA, value: hypertable.schema },
      );
    }
    return record.newRecord(
      `${this.targetTopicPrefix}.${target.schema}.${target.table}`,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      headers,
    );
  }

  private async loadMetadata(refresh = false): Promise<TimescaleMetadata> {
    if (!refresh && this.metadata !== null) return this.metadata;
    if (this.metadataLoad !== null) return this.metadataLoad;
    const loading = this.readMetadata();
    this.metadataLoad = loading;
    try {
      const metadata = await loading;
      this.metadata = metadata;
      return metadata;
    } finally {
      if (this.metadataLoad === loading) this.metadataLoad = null;
    }
  }

  private async readMetadata(): Promise<TimescaleMetadata> {
    const config = this.clientConfig;
    if (config === null || config.host === undefined || config.database === undefined) {
      throw new ConnectDataError('TimescaleDb requires database.hostname and database.dbname configuration');
    }
    const client = await this.databaseClient();
    const extension = await client.query<ExtensionRow>("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'");
    const version = extension.rows[0]?.extversion;
    if (version === undefined) throw new ConnectDataError('TimescaleDB extension is not installed');
    const chunkQuery = isVersionAtLeast229(version)
      ? 'SELECT n.nspname AS chunk_schema, ch.relname AS chunk_table, ht.schema_name AS hypertable_schema, ht.table_name AS hypertable_table ' +
        'FROM _timescaledb_catalog.chunk c JOIN pg_class ch ON ch.oid = c.relid ' +
        'JOIN pg_namespace n ON n.oid = ch.relnamespace ' +
        'LEFT JOIN _timescaledb_catalog.hypertable ht ON c.hypertable_id = ht.id'
      : 'SELECT c.schema_name AS chunk_schema, c.table_name AS chunk_table, ht.schema_name AS hypertable_schema, ht.table_name AS hypertable_table ' +
        'FROM _timescaledb_catalog.chunk c LEFT JOIN _timescaledb_catalog.hypertable ht ON c.hypertable_id = ht.id';
    const chunkRows = await client.query<ChunkRow>(chunkQuery);
    const hypertableRows = await client.query<HypertableRow>(
      'SELECT id, schema_name, table_name FROM _timescaledb_catalog.hypertable',
    );
    const aggregateRows = await client.query<AggregateRow>(
      'SELECT ht.schema_name, ht.table_name, agg.user_view_schema AS aggregate_schema, agg.user_view_name AS aggregate_table ' +
      'FROM _timescaledb_catalog.continuous_agg agg ' +
      'LEFT JOIN _timescaledb_catalog.hypertable ht ON agg.mat_hypertable_id = ht.id',
    );
    const chunkToHypertable = new Map<string, TableId>();
    for (const row of chunkRows.rows) {
      if (row.chunk_schema === null || row.chunk_table === null ||
        row.hypertable_schema === null || row.hypertable_table === null) continue;
      chunkToHypertable.set(tableKey({ schema: row.chunk_schema, table: row.chunk_table }), {
        schema: row.hypertable_schema,
        table: row.hypertable_table,
      });
    }
    const hypertablesById = new Map<number, TableId>();
    for (const row of hypertableRows.rows) {
      hypertablesById.set(Number(row.id), { schema: row.schema_name, table: row.table_name });
    }
    const hypertableToAggregate = new Map<string, TableId>();
    for (const row of aggregateRows.rows) {
      if (row.schema_name === null || row.table_name === null ||
        row.aggregate_schema === null || row.aggregate_table === null) continue;
      hypertableToAggregate.set(tableKey({ schema: row.schema_name, table: row.table_name }), {
        schema: row.aggregate_schema,
        table: row.aggregate_table,
      });
    }
    return { chunkToHypertable, hypertableToAggregate, hypertablesById };
  }

  private async databaseClient(): Promise<Client> {
    if (this.client !== null) return this.client;
    const client = new optionalPg.Client(this.clientConfig ?? {});
    // The connection is idle between metadata queries, and losing it then must not end the process.
    client.on('error', () => {
      if (this.client === client) this.client = null;
    });
    await client.connect();
    this.client = client;
    return client;
  }
}

function envelopeSource<R extends ConnectRecord<R>>(
  record: R,
): { readonly struct: Struct; readonly schema: string; readonly table: string } | null {
  if (!(record.value instanceof Struct) || !Envelope.isEnvelopeSchema(record.valueSchema ?? record.value.schema)) return null;
  const sourceField = record.value.schema.field(Envelope.FieldName.SOURCE);
  if (sourceField === undefined) return null;
  const source = record.value.get<unknown>(Envelope.FieldName.SOURCE);
  if (!(source instanceof Struct) || source.schema.field('schema') === undefined || source.schema.field('table') === undefined) return null;
  const schema = source.get<unknown>('schema');
  const table = source.get<unknown>('table');
  if (typeof schema !== 'string' || typeof table !== 'string') return null;
  return { struct: source, schema, table };
}

function droppedChunkHypertable(chunk: TableId, metadata: TimescaleMetadata): TableId | null {
  const match = /^_hyper_(\d{1,9})_\d+_chunk$/.exec(chunk.table);
  if (match === null) return null;
  return metadata.hypertablesById.get(Number(match[1])) ?? null;
}

function tableKey(table: TableId): string {
  return table.schema + '\0' + table.table;
}

function isVersionAtLeast229(version: string): boolean {
  const parts = version.split('.');
  if (parts.length < 2 || !/^\d+$/.test(parts[0]!) || !/^\d+$/.test(parts[1]!)) {
    throw new ConnectDataError('Unable to parse TimescaleDB version ' + version);
  }
  const major = Number(parts[0]);
  const minor = Number(parts[1]);
  return major > 2 || (major === 2 && minor >= 29);
}

function readString(value: unknown, defaultValue: string, name: string): string {
  if (value === undefined) return defaultValue;
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(name + ' must be a non-empty string');
  return value;
}

function readOptionalString(value: unknown, name: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string') throw new ConnectDataError(name + ' must be a string');
  return value;
}

function readStringList(value: unknown, defaultValue: readonly string[], name: string): readonly string[] {
  if (value === undefined) return defaultValue;
  const list = typeof value === 'string' ? value.split(',').map((item) => item.trim()) : value;
  if (!Array.isArray(list) || list.length === 0 || list.some((item) => typeof item !== 'string' || item.length === 0)) {
    throw new ConnectDataError(name + ' must contain at least one schema name');
  }
  return list as string[];
}

function readOptionalPort(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  const port = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
  if (typeof port !== 'number' || !Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new ConnectDataError('database.port must be an integer between 1 and 65535');
  }
  return port;
}
