import type { ConnectorConfig, ConnectorConfigError, ConnectorContext } from './connector.js';
import type { ConfigDefinition } from '../config/configuration.js';
import type { SinkRecord } from './sink-record.js';

export interface TopicPartition {
  readonly topic: string;
  readonly partition: number;
}

export interface SinkOffset {
  /** The next source position that may be committed, not the last record offset. */
  readonly offset: bigint;
  readonly metadata?: string;
}

export interface SinkPartitionOffset {
  readonly partition: TopicPartition;
  readonly offset: SinkOffset;
}

export interface SinkTaskContext {
  assignments(): readonly TopicPartition[];
  timeout(milliseconds: number): void;
  requestCommit(): void;
  pause(partitions: readonly TopicPartition[]): void;
  resume(partitions: readonly TopicPartition[]): void;
}

export interface SinkTask {
  start(config: ConnectorConfig, context: SinkTaskContext): Promise<void> | void;
  open?(partitions: readonly TopicPartition[]): Promise<void> | void;
  put(records: readonly SinkRecord[]): Promise<void> | void;
  flush?(offsets: readonly SinkPartitionOffset[]): Promise<void> | void;
  preCommit?(offsets: readonly SinkPartitionOffset[]): Promise<readonly SinkPartitionOffset[]> | readonly SinkPartitionOffset[];
  close?(partitions: readonly TopicPartition[]): Promise<void> | void;
  stop(): Promise<void> | void;
}

export interface SinkTaskFactory {
  create(): SinkTask;
}

export interface SinkConnector {
  version(): string;
  configDefinition?(): ConfigDefinition;
  taskFactory(): SinkTaskFactory;
  start(config: ConnectorConfig, context: ConnectorContext): Promise<void> | void;
  taskConfigs(maxTasks: number): Promise<readonly ConnectorConfig[]> | readonly ConnectorConfig[];
  stop(): Promise<void> | void;
  validate?(config: ConnectorConfig): Promise<readonly ConnectorConfigError[]> | readonly ConnectorConfigError[];
}
