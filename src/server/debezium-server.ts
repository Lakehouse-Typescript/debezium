import { ConnectDataError } from '../connect/data.js';
import { ConnectorRegistry } from '../connect/connector-registry.js';
import { createBuiltInConnectorRegistry } from '../connect/builtin-connector-registry.js';
import type { SourceOffsetStore } from '../connect/offset-store.js';
import type { SourceConnector } from '../connect/connector.js';
import type { ConverterRegistry } from '../connect/converter-registry.js';
import type { TransformationChain } from '../connect/transforms.js';
import type { SourceRecord } from '../connect/record.js';
import {
  DebeziumEngine,
  type ChangeConsumer,
  type CompletionCallback,
  type EngineConnectorCallback,
  type DebeziumEngineRunOptions,
  type EngineShutdown,
  type EngineSignaler,
} from '../engine/debezium-engine.js';
import type { OffsetCommitPolicy } from '../engine/offset-commit-policy.js';
import { engineFormatSelectionFromConfig, type EngineFormatSelection } from '../engine/record-format.js';
import type { ConnectorConfig } from '../connect/connector.js';
import { createBuiltInDebeziumServerSinkRegistry, DebeziumServerSinkRegistry } from './sink-registry.js';

export type DebeziumServerState = 'created' | 'running' | 'stopping' | 'stopped' | 'failed';
export type DebeziumServerBatchAcknowledger<R> = (record: R) => void;

export interface DebeziumServerSink<R> {
  start?(): Promise<void> | void;
  writeBatch(records: readonly R[], acknowledgeRecord?: DebeziumServerBatchAcknowledger<R>): Promise<void>;
  engineFormatSelection?(): EngineFormatSelection;
  supportsTombstoneEvents?(): boolean;
  /** Called when the server begins to stop, while a batch may still be in progress. */
  stopRequested?(): void;
  close(): Promise<void> | void;
}

export interface DebeziumServerOptions<R> {
  readonly connector: SourceConnector;
  readonly config: ConnectorConfig;
  /** Stays open when the server stops. Without it, the server uses the `offset.storage` properties, or else memory. */
  readonly offsets?: SourceOffsetStore;
  readonly sink: DebeziumServerSink<R>;
  readonly formatRecord?: (record: SourceRecord) => R | null;
  readonly format?: EngineFormatSelection;
  readonly converterRegistry?: ConverterRegistry;
  readonly transformations?: TransformationChain<SourceRecord>;
  readonly maxTasks?: number;
  readonly idlePollIntervalMs?: number;
  readonly onCompletion?: CompletionCallback;
  readonly connectorCallback?: EngineConnectorCallback;
  readonly shutdown?: EngineShutdown<R>;
  readonly offsetCommitPolicy?: OffsetCommitPolicy;
}

interface DebeziumServerBuilderBaseOptions<R> {
  readonly config?: ConnectorConfig;
  readonly registry?: ConnectorRegistry;
  readonly offsets?: SourceOffsetStore;
  readonly formatRecord?: (record: SourceRecord) => R | null;
  readonly format?: EngineFormatSelection;
  readonly converterRegistry?: ConverterRegistry;
  readonly transformations?: TransformationChain<SourceRecord>;
  readonly maxTasks?: number;
  readonly idlePollIntervalMs?: number;
  readonly shutdown?: EngineShutdown<R>;
  readonly offsetCommitPolicy?: OffsetCommitPolicy;
}

export type DebeziumServerBuilderOptions<R = SourceRecord> = DebeziumServerBuilderBaseOptions<R> &
  (
    | { readonly connector: SourceConnector; readonly connectorName?: never }
    | { readonly connectorName: string; readonly connector?: never }
  ) &
  (
    | { readonly sink: DebeziumServerSink<R>; readonly sinkName?: never; readonly sinkRegistry?: never }
    | { readonly sink?: never; readonly sinkName?: string; readonly sinkRegistry?: DebeziumServerSinkRegistry }
  );

export class DebeziumServer<R = SourceRecord> {
  private readonly engine: DebeziumEngine<R>;
  private readonly sink: DebeziumServerSink<R>;
  private currentState: DebeziumServerState = 'created';
  private runOperation: Promise<void> | null = null;
  private sinkCloseOperation: Promise<void> | null = null;
  private stopRequested = false;
  private engineStarted = false;
  private enginePolling = false;

  constructor(options: DebeziumServerOptions<R>) {
    this.sink = options.sink;
    const format = options.format ?? engineFormatSelectionFromConfig(options.config) ??
      (options.formatRecord === undefined ? options.sink.engineFormatSelection?.() : undefined);
    const consumer: ChangeConsumer<R> = {
      handleBatch: async (records, committer) => {
        const members = new Set(records);
        const acknowledged = new Set<R>();
        await this.sink.writeBatch(records, (record) => {
          if (!members.has(record)) throw new ConnectDataError('Server sink acknowledged a record outside its current batch');
          if (acknowledged.has(record)) throw new ConnectDataError('Server sink acknowledged a record more than once');
          committer.markProcessed(record);
          acknowledged.add(record);
        });
        for (const record of records) {
          if (!acknowledged.has(record)) committer.markProcessed(record);
        }
        committer.markBatchFinished();
      },
      supportsTombstoneEvents: () => this.sink.supportsTombstoneEvents?.() ?? true,
    };
    this.engine = new DebeziumEngine({
      connector: options.connector,
      config: options.config,
      ...(options.offsets === undefined ? {} : { offsets: options.offsets }),
      consumer,
      ...(options.formatRecord === undefined ? {} : { formatRecord: options.formatRecord }),
      ...(format === undefined ? {} : { format }),
      ...(options.converterRegistry === undefined ? {} : { converterRegistry: options.converterRegistry }),
      ...(options.transformations === undefined ? {} : { transformations: options.transformations }),
      ...(options.maxTasks === undefined ? {} : { maxTasks: options.maxTasks }),
      ...(options.idlePollIntervalMs === undefined ? {} : { idlePollIntervalMs: options.idlePollIntervalMs }),
      ...(options.onCompletion === undefined ? {} : { onCompletion: options.onCompletion }),
      connectorCallback: {
        ...options.connectorCallback,
        pollingStarted: async () => {
          this.enginePolling = true;
          await options.connectorCallback?.pollingStarted?.();
        },
        pollingStopped: async () => {
          this.enginePolling = false;
          await options.connectorCallback?.pollingStopped?.();
        },
      },
      ...(options.shutdown === undefined ? {} : { shutdown: options.shutdown }),
      ...(options.offsetCommitPolicy === undefined ? {} : { offsetCommitPolicy: options.offsetCommitPolicy }),
    });
  }

  static builder<R = SourceRecord>(options: DebeziumServerBuilderOptions<R>): DebeziumServerBuilder<R> {
    return new DebeziumServerBuilder(options);
  }

  get state(): DebeziumServerState {
    return this.currentState;
  }

  get isReady(): boolean {
    return this.enginePolling;
  }

  get isRunning(): boolean {
    return this.engineStarted && this.currentState === 'running';
  }

  getSignaler(): EngineSignaler {
    return this.engine.getSignaler();
  }

  start(options: DebeziumEngineRunOptions = {}): void {
    if (this.currentState !== 'created') throw new ConnectDataError('Debezium server can only start once');
    this.currentState = 'running';
    this.runOperation = this.runOnce(options);
    void this.runOperation.catch(() => undefined);
  }

  run(options: DebeziumEngineRunOptions = {}): Promise<void> {
    this.start(options);
    return this.wait();
  }

  wait(): Promise<void> {
    if (this.runOperation === null) {
      return Promise.reject(new ConnectDataError('Debezium server has not started'));
    }
    return this.runOperation;
  }

  /** Calls `stop()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.stop();
  }

  async stop(): Promise<void> {
    if (this.currentState === 'stopped' || this.currentState === 'failed') {
      await this.runOperation;
      return;
    }
    this.stopRequested = true;
    this.currentState = 'stopping';
    this.sink.stopRequested?.();
    if (this.engineStarted) await this.engine.stop();
    if (this.runOperation !== null) {
      await this.runOperation;
      return;
    }
    const errors: unknown[] = [];
    await this.engine.stop().catch((error: unknown) => errors.push(error));
    await this.closeSink().catch((error: unknown) => errors.push(error));
    if (errors.length > 0) {
      this.currentState = 'failed';
      throw new AggregateError(errors, 'Could not stop Debezium server resources');
    }
    this.currentState = 'stopped';
  }

  close(): Promise<void> {
    return this.stop();
  }

  private async runOnce(options: DebeziumEngineRunOptions): Promise<void> {
    let runError: unknown;
    let runFailed = false;
    const onAbort = (): void => this.sink.stopRequested?.();
    options.signal?.addEventListener('abort', onAbort, { once: true });
    try {
      await this.sink.start?.();
      if (!this.stopRequested) {
        this.engineStarted = true;
        try {
          await this.engine.run(options);
        } finally {
          this.enginePolling = false;
        }
      }
    } catch (error) {
      runFailed = true;
      runError = error;
    } finally {
      options.signal?.removeEventListener('abort', onAbort);
    }

    const closeErrors: unknown[] = [];
    if (!this.engineStarted) {
      await this.engine.stop().catch((error: unknown) => closeErrors.push(error));
    }
    try {
      await this.closeSink();
    } catch (error) {
      closeErrors.push(error);
    }

    if (runFailed && closeErrors.length > 0) {
      this.currentState = 'failed';
      throw new AggregateError([runError, ...closeErrors], 'Debezium server run and shutdown both failed');
    }
    if (runFailed) {
      this.currentState = 'failed';
      throw runError;
    }
    if (closeErrors.length > 0) {
      this.currentState = 'failed';
      throw new AggregateError(closeErrors, 'Could not stop Debezium server resources');
    }
    this.currentState = 'stopped';
  }

  private closeSink(): Promise<void> {
    this.sinkCloseOperation ??= Promise.resolve().then(() => this.sink.close());
    return this.sinkCloseOperation;
  }
}

/** Builds a server with a registered source connector and an application-provided sink. */
export class DebeziumServerBuilder<R = SourceRecord> {
  private readonly connectorOption: SourceConnector | undefined;
  private readonly connectorName: string | undefined;
  private readonly registry: ConnectorRegistry;
  private config: ConnectorConfig;
  private offsets: SourceOffsetStore | undefined;
  private sink: DebeziumServerSink<R>;
  private formatRecord: ((record: SourceRecord) => R | null) | undefined;
  private format: EngineFormatSelection | undefined;
  private converterRegistry: ConverterRegistry | undefined;
  private transformations: TransformationChain<SourceRecord> | undefined;
  private maxTasks: number | undefined;
  private idlePollIntervalMs: number | undefined;
  private completionCallback: CompletionCallback | undefined;
  private connectorCallback: EngineConnectorCallback | undefined;
  private shutdownPolicy: EngineShutdown<R> | undefined;
  private offsetCommitPolicy: OffsetCommitPolicy | undefined;
  private built = false;

  constructor(options: DebeziumServerBuilderOptions<R>) {
    this.connectorOption = 'connector' in options ? options.connector : undefined;
    this.connectorName = 'connectorName' in options ? options.connectorName : undefined;
    this.registry = options.registry ?? createBuiltInConnectorRegistry();
    this.config = Object.freeze({ ...(options.config ?? {}) });
    this.offsets = options.offsets;
    if (options.sink !== undefined) {
      this.sink = options.sink;
    } else {
      const configuredName = options.sinkName ?? this.config['debezium.sink.type'];
      if (typeof configuredName !== 'string' || configuredName.length === 0) {
        throw new ConnectDataError('Debezium Server requires sinkName or debezium.sink.type');
      }
      const sinkRegistry = options.sinkRegistry ?? createBuiltInDebeziumServerSinkRegistry();
      this.sink = sinkRegistry.create<R>(configuredName, this.config);
    }
    this.formatRecord = options.formatRecord;
    this.format = options.format;
    this.converterRegistry = options.converterRegistry;
    this.transformations = options.transformations;
    this.maxTasks = options.maxTasks;
    this.idlePollIntervalMs = options.idlePollIntervalMs;
    this.shutdownPolicy = options.shutdown;
    this.offsetCommitPolicy = options.offsetCommitPolicy;
  }

  withConfig(config: ConnectorConfig): this {
    this.assertNotBuilt();
    this.config = Object.freeze({ ...config });
    return this;
  }

  withOffsetStore(offsets: SourceOffsetStore): this {
    this.assertNotBuilt();
    this.offsets = offsets;
    return this;
  }

  withSink(sink: DebeziumServerSink<R>): this {
    this.assertNotBuilt();
    this.sink = sink;
    return this;
  }

  withRecordFormatter(formatRecord: (record: SourceRecord) => R | null): this {
    this.assertNotBuilt();
    this.formatRecord = formatRecord;
    return this;
  }

  withFormat(format: EngineFormatSelection): this {
    this.assertNotBuilt();
    this.format = format;
    return this;
  }

  withConverterRegistry(converterRegistry: ConverterRegistry): this {
    this.assertNotBuilt();
    this.converterRegistry = converterRegistry;
    return this;
  }

  withTransformations(transformations: TransformationChain<SourceRecord>): this {
    this.assertNotBuilt();
    this.transformations = transformations;
    return this;
  }

  withMaxTasks(maxTasks: number): this {
    this.assertNotBuilt();
    this.maxTasks = maxTasks;
    return this;
  }

  withIdlePollIntervalMs(idlePollIntervalMs: number): this {
    this.assertNotBuilt();
    this.idlePollIntervalMs = idlePollIntervalMs;
    return this;
  }

  onCompletion(callback: CompletionCallback): this {
    this.assertNotBuilt();
    this.completionCallback = callback;
    return this;
  }

  onConnectorLifecycle(callback: EngineConnectorCallback): this {
    this.assertNotBuilt();
    this.connectorCallback = callback;
    return this;
  }

  withShutdown(shutdown: EngineShutdown<R>): this {
    this.assertNotBuilt();
    this.shutdownPolicy = shutdown;
    return this;
  }

  withOffsetCommitPolicy(policy: OffsetCommitPolicy): this {
    this.assertNotBuilt();
    this.offsetCommitPolicy = policy;
    return this;
  }

  build(): DebeziumServer<R> {
    this.assertNotBuilt();
    let connector = this.connectorOption;
    if (connector === undefined) {
      const plugin = this.registry.create(this.connectorName!, this.config);
      if (plugin.descriptor.kind !== 'source') {
        throw new ConnectDataError(`Connector ${this.connectorName!} is not a source connector`);
      }
      connector = plugin.connector as SourceConnector;
    }
    const server = new DebeziumServer({
      connector,
      config: this.config,
      ...(this.offsets === undefined ? {} : { offsets: this.offsets }),
      sink: this.sink,
      ...(this.formatRecord === undefined ? {} : { formatRecord: this.formatRecord }),
      ...(this.format === undefined ? {} : { format: this.format }),
      ...(this.converterRegistry === undefined ? {} : { converterRegistry: this.converterRegistry }),
      ...(this.transformations === undefined ? {} : { transformations: this.transformations }),
      ...(this.maxTasks === undefined ? {} : { maxTasks: this.maxTasks }),
      ...(this.idlePollIntervalMs === undefined ? {} : { idlePollIntervalMs: this.idlePollIntervalMs }),
      ...(this.completionCallback === undefined ? {} : { onCompletion: this.completionCallback }),
      ...(this.connectorCallback === undefined ? {} : { connectorCallback: this.connectorCallback }),
      ...(this.shutdownPolicy === undefined ? {} : { shutdown: this.shutdownPolicy }),
      ...(this.offsetCommitPolicy === undefined ? {} : { offsetCommitPolicy: this.offsetCommitPolicy }),
    });
    this.built = true;
    return server;
  }

  private assertNotBuilt(): void {
    if (this.built) throw new ConnectDataError('Debezium server builder has already built a server');
  }
}
