/// <reference lib="esnext.disposable" preserve="true" />
import type { ConnectorConfig, ConnectorContext } from '../connect/connector.js';
import type { SourceRecord } from '../connect/record.js';
import { SinkRecord } from '../connect/sink-record.js';
import type { SinkTask, SinkTaskContext } from '../connect/sink-connector.js';
import { EngineChangeEvent, type EngineFormatSelection } from '../engine/record-format.js';
import { ConnectDataError } from '../connect/data.js';
import { JdbcSinkConnector } from '../jdbc/sink-connector.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

export type JdbcServerRecord = SourceRecord | EngineChangeEvent;

const SERVER_CONFIG_PREFIX = 'debezium.sink.jdbc.';

const connectorContext: ConnectorContext = Object.freeze({
  requestTaskReconfiguration() {},
  raiseError() {},
});

const taskContext: SinkTaskContext = Object.freeze({
  assignments: () => Object.freeze([]),
  timeout() {},
  requestCommit() {},
  pause() {},
  resume() {},
});

/** Writes Debezium Server batches through the JDBC sink connector task. */
export class JdbcServerSink implements DebeziumServerSink<JdbcServerRecord> {
  private readonly connector = new JdbcSinkConnector();
  private readonly config: ConnectorConfig;
  private task: SinkTask | undefined;
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): JdbcServerSink {
    const connectorConfig: Record<string, string> = {};
    for (const [key, value] of Object.entries(config)) {
      if (key.toLowerCase().startsWith(SERVER_CONFIG_PREFIX)) {
        connectorConfig[key.slice(SERVER_CONFIG_PREFIX.length)] = value;
      }
    }
    return new JdbcServerSink(Object.freeze(connectorConfig));
  }

  constructor(config: ConnectorConfig) {
    this.config = Object.freeze({ ...config });
  }

  engineFormatSelection(): EngineFormatSelection {
    return { value: 'connect' };
  }

  async start(): Promise<void> {
    if (this.closed) throw new ConnectDataError('JDBC Server sink is closed');
    if (this.started) throw new ConnectDataError('JDBC Server sink has already started');
    if (this.config['primary.key.mode']?.trim().toLowerCase() === 'kafka') {
      throw new ConnectDataError('primary.key.mode=kafka needs Kafka offsets, which records in Debezium Server do not have');
    }
    this.connector.start(this.config, connectorContext);
    const task = this.connector.taskFactory().create();
    this.task = task;
    try {
      await task.start(this.config, taskContext);
      this.started = true;
    } catch (error) {
      await this.closeAfterFailure(error);
    }
  }

  async writeBatch(
    records: readonly JdbcServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<JdbcServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('JDBC Server sink is closed');
    if (!this.started || this.task === undefined) throw new ConnectDataError('JDBC Server sink has not started');
    const sinkRecords = records.map(toSinkRecord);
    try {
      await this.task.put?.(sinkRecords);
      await this.task.flush?.([]);
    } catch (error) {
      await this.closeAfterFailure(error);
    }
    for (const record of records) acknowledgeRecord?.(record);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    const errors: unknown[] = [];
    const task = this.task;
    this.task = undefined;
    if (task !== undefined) {
      try {
        await task.flush?.([]);
      } catch (error) {
        errors.push(error);
      }
      try {
        await task.stop();
      } catch (error) {
        errors.push(error);
      }
    }
    try {
      await this.connector.stop();
    } catch (error) {
      errors.push(error);
    }
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close JDBC Server sink resources');
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async closeAfterFailure(cause: unknown): Promise<never> {
    try {
      await this.close();
    } catch (closeError) {
      throw new AggregateError([cause, closeError], 'JDBC Server sink processing and cleanup failed');
    }
    throw cause;
  }
}

function toSinkRecord(record: JdbcServerRecord): SinkRecord {
  const source = record instanceof EngineChangeEvent ? record.sourceRecord : record;
  if (source.topic === null) throw new ConnectDataError('JDBC Server sink requires a topic for each source record');
  return new SinkRecord({
    topic: source.topic,
    kafkaPartition: 0,
    keySchema: source.keySchema,
    key: source.key,
    valueSchema: source.valueSchema,
    value: source.value,
    kafkaOffset: 0n,
    timestamp: source.timestamp,
    headers: source.headers,
  });
}
