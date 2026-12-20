import type { SourceRecord } from './record.js';
import type { ConfigDefinition } from '../config/configuration.js';
import type { SourceOffsetEntry, SourceOffsetStore } from './offset-store.js';
import type { DebeziumSignal, InProcessSignalChannel, StandardSignalCommand } from './signals.js';

export type ConnectorConfig = Readonly<Record<string, string>>;
export type SourcePartition = Readonly<Record<string, unknown>>;
export type SourceOffset = Readonly<Record<string, unknown>>;

export interface OffsetReader {
  getOffset(partition: SourcePartition): Promise<SourceOffset | null>;
}

export interface SourceTaskContext {
  readonly config: ConnectorConfig;
  readonly offsets: OffsetReader;
  /** Offset store used when a source must flush before releasing retained data. */
  readonly sourceOffsets?: SourceOffsetStore;
  readonly signal: AbortSignal;
  /** Per-task signal reader populated by the worker's in-process signal channel. */
  readonly signalChannel?: InProcessSignalChannel;
  requestTaskReconfiguration(): void;
  raiseError(error: Error): void;
}

export interface SourceTask {
  start(config: ConnectorConfig, context: SourceTaskContext): Promise<void> | void;
  poll(): Promise<readonly SourceRecord[] | null>;
  /** Handles signals sequentially while the task's record poller remains active. */
  handleSignal?(signal: DebeziumSignal, command?: StandardSignalCommand): Promise<void> | void;
  isFinished?(): boolean;
  commitRecord?(record: SourceRecord): Promise<void> | void;
  /** Coordinates offset persistence with a source that owns its checkpoints. */
  commitOffsets?(entries: readonly SourceOffsetEntry[]): Promise<void> | void;
  commit?(): Promise<void> | void;
  stop(): Promise<void> | void;
}

export interface ConnectorContext {
  requestTaskReconfiguration(): void;
  raiseError(error: Error): void;
}

export interface SourceConnectorContext extends ConnectorContext {
  /** Connect-managed offset storage available to source connectors that coordinate connector-level checkpoints. */
  readonly sourceOffsets?: SourceOffsetStore;
}

export interface SourceConnector {
  version(): string;
  configDefinition?(): ConfigDefinition;
  taskFactory(): SourceTaskFactory;
  start(config: ConnectorConfig, context: SourceConnectorContext): Promise<void> | void;
  taskConfigs(maxTasks: number): Promise<readonly ConnectorConfig[]> | readonly ConnectorConfig[];
  stop(): Promise<void> | void;
  validate?(config: ConnectorConfig): Promise<readonly ConnectorConfigError[]> | readonly ConnectorConfigError[];
}

export interface SourceTaskFactory {
  create(): SourceTask;
}

export interface ConnectorConfigError {
  readonly name: string;
  readonly value?: string;
  readonly message: string;
}
