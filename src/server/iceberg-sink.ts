import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError, Struct } from '../connect/data.js';
import { Operation } from '../connect/envelope.js';
import { canonicalSourcePartition } from '../connect/offset-store.js';
import type { SourceRecord } from '../connect/record.js';
import { optionalDependency } from '../core/optional-dependency.js';
import { EngineChangeEvent, type EngineFormatSelection } from '../engine/record-format.js';
import { parseLsn } from '../postgres/protocol.js';
import { isUnchangedToastColumn } from '../postgres/pgoutput.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const iceberg = optionalDependency<typeof import('iceberg-typescript/table')>('iceberg-typescript/table');
const checkpointKey = 'debezium.checkpoint.v1';
type Row = Record<string, unknown>;
type Position = { kind: 'lsn' | 'change_id'; offset: bigint };
type Checkpoint = { source: string; position?: Position };
type Change = { row: Row; deleted: boolean };
export type IcebergServerRecord = SourceRecord | EngineChangeEvent;

export interface IcebergServerSinkOptions {
  /** Existing local Iceberg table directory. */
  readonly location: string;
  /** One captured table, including its connector topic prefix. */
  readonly topic: string;
  /** Non-null primitive columns identifying rows in the destination. */
  readonly keys: readonly string[];
}

function plain(value: unknown): unknown {
  if (value instanceof Struct) return Object.fromEntries(value.entries().map(([key, item]) => [key, plain(item)]));
  if (Array.isArray(value)) return value.map(plain);
  if (value instanceof Map) return new Map(Array.from(value, ([key, item]) => [key, plain(item)]));
  return value;
}

function object(value: unknown, label: string): Row {
  if (value === null || typeof value !== 'object' || Array.isArray(value) ||
      value instanceof Map || value instanceof Date || value instanceof Uint8Array) {
    throw new ConnectDataError('Iceberg requires a structured ' + label);
  }
  return value as Row;
}

function position(kind: string, value: unknown): Position {
  if (kind !== 'lsn' && kind !== 'change_id') throw new ConnectDataError('Invalid Iceberg checkpoint kind');
  if (kind === 'lsn' && typeof value === 'string' && value.includes('/')) {
    return { kind, offset: parseLsn(value) };
  }
  if ((typeof value === 'bigint' && value >= 0n) ||
      (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) ||
      (typeof value === 'string' && /^\d+$/.test(value))) {
    return { kind, offset: BigInt(value) };
  }
  throw new ConnectDataError('Iceberg requires a nonnegative ' + kind + ' source offset');
}

function checkpoint(value: string | undefined): Checkpoint | undefined {
  if (value === undefined) return undefined;
  const data = object(JSON.parse(value), 'checkpoint');
  if (typeof data.source !== 'string') throw new ConnectDataError('Invalid Iceberg checkpoint source');
  if (data.kind === undefined && data.offset === undefined) return { source: data.source };
  return { source: data.source, position: position(String(data.kind), data.offset) };
}

function encodeCheckpoint({ source, position }: Checkpoint) {
  return JSON.stringify({ source, kind: position?.kind, offset: position?.offset.toString() });
}

function sourcePosition(record: SourceRecord): Position {
  const offset = record.sourceOffset;
  if (offset.change_id !== undefined) return position('change_id', offset.change_id);
  return position('lsn', offset.lsn_commit ?? offset.lsn);
}

function integer(value: unknown, type: unknown): unknown {
  if (type === 'long' && typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (type === 'int' && typeof value === 'bigint' && value >= -2147483648n && value <= 2147483647n) return Number(value);
  return value;
}

/** Applies a single ordered PostgreSQL or SQLite topic directly to an Iceberg table. */
export class IcebergServerSink implements DebeziumServerSink<IcebergServerRecord> {
  private readonly options: IcebergServerSinkOptions;
  private state: 'created' | 'starting' | 'ready' | 'closed' = 'created';
  private pending = Promise.resolve();

  static fromConfig(config: ConnectorConfig): IcebergServerSink {
    return new IcebergServerSink({
      location: config['debezium.sink.iceberg.location'] ?? '',
      topic: config['debezium.sink.iceberg.topic'] ?? '',
      keys: (config['debezium.sink.iceberg.keys'] ?? '').split(',').map(key => key.trim()),
    });
  }

  constructor({ location, topic, keys }: IcebergServerSinkOptions) {
    if (!location?.trim() || !topic?.trim() || !keys?.length || keys.some(key => !key.trim()) ||
        new Set(keys).size !== keys.length) {
      throw new ConnectDataError('Iceberg requires a table location, source topic and unique key columns');
    }
    this.options = { location, topic, keys: [...keys] };
  }

  engineFormatSelection(): EngineFormatSelection {
    return { value: 'connect' };
  }

  async start(): Promise<void> {
    if (this.state !== 'created') throw new ConnectDataError('Iceberg sink has already started or closed');
    this.state = 'starting';
    const table = await iceberg.LocalTable.open(this.options.location);
    for (const key of this.options.keys) {
      const field = table.schema.fields.find(field => field.name === key);
      if (!field || typeof field.type !== 'string') {
        throw new ConnectDataError('Expected a primitive Iceberg key column: ' + key);
      }
    }
    if (this.state === 'starting') this.state = 'ready';
  }

  async writeBatch(records: readonly IcebergServerRecord[], acknowledge?: DebeziumServerBatchAcknowledger<IcebergServerRecord>) {
    if (this.state !== 'ready') throw new ConnectDataError('Iceberg sink is not running');
    const batch = [...records];
    const write = this.pending.then(async () => {
      await this.apply(batch);
      for (const record of batch) acknowledge?.(record);
    });
    // Keep a failed write in the queue so a later batch cannot advance past it.
    this.pending = write;
    try {
      await write;
    } catch (error) {
      this.state = 'closed';
      throw error;
    }
  }

  async close() {
    this.state = 'closed';
    // The caller of writeBatch receives any processing error.
    await this.pending.catch(() => {});
  }

  private async apply(batch: readonly IcebergServerRecord[]) {
    const { location, topic, keys } = this.options;
    const records = batch.map(record => record instanceof EngineChangeEvent ? record.sourceRecord : record)
      .filter(record => record.topic === topic && record.value !== null);
    if (records.length === 0) return;
    const table = await iceberg.LocalTable.open(location);
    const saved = table.metadata.properties?.[checkpointKey];
    let progress = checkpoint(saved);
    const committed = progress?.position;
    const changes = new Map<string, Change>();
    const keyFor = (row: Readonly<Row>) => canonicalSourcePartition(Object.fromEntries(keys.map(key => {
      if (!Object.hasOwn(row, key) || row[key] === null || row[key] === undefined) {
        throw new ConnectDataError('Missing or null Iceberg key: ' + key);
      }
      return [key, row[key]];
    })));

    for (const record of records) {
      const source = createHash('sha256').update(canonicalSourcePartition({
        topic, keys, partition: record.sourcePartition,
      })).digest('hex');
      if (progress && progress.source !== source) throw new ConnectDataError('Iceberg table belongs to another CDC source or key');
      progress ??= { source };
      const event = object(record.value instanceof Struct ? Object.fromEntries(record.value.entries()) : record.value, 'Debezium envelope');
      const op = event.op;
      if (op !== Operation.READ && op !== Operation.CREATE && op !== Operation.UPDATE && op !== Operation.DELETE) {
        throw new ConnectDataError('Iceberg expects a snapshot, create, update or delete envelope');
      }
      // A snapshot can span many batches with the same position. Live records in a
      // single PostgreSQL transaction may share a commit LSN, too.
      const marker = record.sourceOffset.snapshot;
      const liveRead = marker === 'incremental' || (record.sourceOffset.change_id !== undefined && marker === 'false');
      if (op !== Operation.READ || liveRead) {
        const next = sourcePosition(record);
        if (progress.position && progress.position.kind !== next.kind) throw new ConnectDataError('Iceberg source offset kind changed');
        if (committed && next.offset < committed.offset) continue;
        if (progress.position && next.offset < progress.position.offset) {
          throw new ConnectDataError('Iceberg requires ordered source offsets');
        }
        progress.position = next;
      } else if (progress.position) {
        continue;
      }
      const deleted = op === Operation.DELETE;
      const identity = object(plain(record.key), 'source key');
      if (Object.keys(identity).length !== keys.length || keys.some(key => !Object.hasOwn(identity, key))) {
        throw new ConnectDataError('Iceberg keys must match the source primary key columns');
      }
      const image = deleted ? identity : object(plain(event.after), 'after image');
      const row = Object.fromEntries(table.schema.fields.filter(field => !deleted || keys.includes(field.name)).map(field => {
        if (!Object.hasOwn(image, field.name)) throw new ConnectDataError('Missing Iceberg field: ' + field.name);
        return [field.name, integer(image[field.name], field.type)];
      }));
      const id = keyFor(row);
      if (id !== keyFor(identity)) throw new ConnectDataError('Iceberg row differs from its source key');
      const prior = changes.get(id);
      if (!deleted && event.after instanceof Struct) {
        for (const name of Object.keys(row)) {
          if (!isUnchangedToastColumn(event.after, name)) continue;
          if (op !== Operation.UPDATE || keys.includes(name) || prior?.deleted) {
            throw new ConnectDataError('Iceberg requires a complete value for ' + name);
          }
          // Carry a value from an earlier change in this batch. Otherwise let the
          // matched target supply it, even if the connector placeholder is null.
          if (prior && Object.hasOwn(prior.row, name)) row[name] = prior.row[name];
          else delete row[name];
        }
      }
      changes.set(id, { row, deleted });
    }
    if (!progress || changes.size === 0) return;
    const encoded = encodeCheckpoint(progress);
    // The metadata commit publishes both the keyed merge and its source position.
    // A lost acknowledgement can replay the final position with no duplicate rows.
    await table.transaction(async tx => {
      await tx.table.mergeInto(Array.from(changes.values(), change => change.row), {
        keys,
        whenMatched: (target, source) => {
          if (changes.get(keyFor(source))!.deleted) return { action: 'delete' };
          if (Object.keys(source).every(name => isDeepStrictEqual(target[name], source[name]))) return undefined;
          return { action: 'update', values: { ...target, ...source } };
        },
        whenNotMatched: source => {
          if (changes.get(keyFor(source))!.deleted) return undefined;
          if (table.schema.fields.some(field => !Object.hasOwn(source, field.name))) {
            throw new ConnectDataError('Iceberg needs an existing row to retain unchanged PostgreSQL values');
          }
          return source;
        },
      });
      if (encoded !== saved) await tx.table.updateProperties({ [checkpointKey]: encoded });
    });
  }
}
