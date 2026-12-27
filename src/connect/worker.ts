import { hostname } from 'node:os';
import { canonicalSourcePartition, type SourceOffsetEntry, type SourceOffsetStore } from './offset-store.js';
import { ConnectorRegistry, type ConnectorPluginInstance } from './connector-registry.js';
import { ConnectConflictError, ConnectDataError, ConnectNotFoundError } from './data.js';
import type { ConnectorConfig, SourceConnector, SourceOffset, SourcePartition } from './connector.js';
import type { SinkConnector } from './sink-connector.js';
import { ConfigProviderRegistry, type ConfigProviderTransformer } from './config-provider.js';
import { SourceWorker, type SourceErrorReporter, type SourceRecordWriter } from './source-worker.js';
import { SinkWorker, type SinkErrorReporter, type SinkRecordSource } from './sink-worker.js';
import type { SourceRecord } from './record.js';
import type { SinkRecord } from './sink-record.js';
import { TransformationRegistry } from './transformation-registry.js';
import { connectorConfigValidation, validateConnectorConfig } from './connector-validation.js';
import type { WorkerTaskState, WorkerTaskStateChange } from './worker-state.js';
import type { ConfigDefinition } from '../config/configuration.js';
import { isSensitiveConfigName } from '../config/configuration.js';
import {
  type ConnectTargetState,
  type KafkaJsConnectConfigBackingStore,
  type StoredConnectorConfig,
} from './kafka-config-backing-store.js';
import type { KafkaJsConnectWorkerGroup } from './kafka-worker-group.js';
import {
  type ConnectStatusState,
  type KafkaJsConnectStatusBackingStore,
} from './kafka-status-backing-store.js';
import { createKafkaConnectSourceOffsetStoreFactory } from './offset-store-provider.js';

export type ConnectorRuntimeState = 'FAILED' | 'PAUSED' | 'RUNNING' | 'STARTING' | 'STOPPED' | 'STOPPING';
export type InitialConnectorState = 'PAUSED' | 'RUNNING' | 'STOPPED';

export interface ConnectWorkerOptions {
  readonly registry: ConnectorRegistry;
  /** Worker-level settings used to configure `config.providers.*` aliases. */
  readonly workerConfig?: Readonly<Record<string, unknown>>;
  readonly configProviderRegistry?: ConfigProviderRegistry;
  readonly createSourceRecordWriter?: (
    connectorName: string,
    config: ConnectorConfig,
  ) => SourceRecordWriter | Promise<SourceRecordWriter>;
  readonly createSinkRecordSource?: (
    connectorName: string,
    config: ConnectorConfig,
  ) => SinkRecordSource | Promise<SinkRecordSource>;
  /** Overrides the built-in Kafka/Redis offset storage selected by worker configuration. */
  readonly createSourceOffsetStore?: (
    connectorName: string,
    config: ConnectorConfig,
  ) => SourceOffsetStore | Promise<SourceOffsetStore>;
  readonly configBackingStore?: KafkaJsConnectConfigBackingStore;
  readonly workerGroup?: KafkaJsConnectWorkerGroup;
  readonly statusBackingStore?: KafkaJsConnectStatusBackingStore;
  readonly transformationRegistry?: TransformationRegistry;
  readonly sourceErrorReporter?: SourceErrorReporter;
  readonly sinkErrorReporter?: SinkErrorReporter;
  readonly workerId?: string;
  readonly idlePollIntervalMs?: number;
  readonly retryTimeoutMs?: number;
  readonly retryDelayMs?: number;
  readonly onTaskReconfiguration?: (connectorName: string) => void;
}

export interface ConnectTaskInfo {
  readonly id: number;
  readonly state: WorkerTaskState;
  readonly workerId: string;
  readonly config: ConnectorConfig;
  readonly error?: string;
}

export interface ConnectConnectorInfo {
  readonly name: string;
  readonly connectorClass: string;
  readonly type: 'sink' | 'source';
  readonly state: ConnectorRuntimeState;
  readonly workerId: string;
  readonly config: ConnectorConfig;
  readonly tasks: readonly ConnectTaskInfo[];
  readonly error?: string;
}

export interface AddConnectorOptions {
  readonly name: string;
  readonly config: ConnectorConfig;
  readonly initialState?: InitialConnectorState;
}

export interface RestartConnectorOptions {
  readonly includeTasks?: boolean;
  readonly onlyFailed?: boolean;
}

/** A null offset removes the stored offset of its partition. */
export interface SourceOffsetChange {
  readonly partition: SourcePartition;
  readonly offset: SourceOffset | null;
}

export interface ConnectorPluginInfo {
  readonly class: string;
  readonly type: 'sink' | 'source';
  readonly version: string;
  readonly aliases: readonly string[];
}

export interface ConnectorPluginConfigValidation {
  readonly class: string;
  readonly valid: boolean;
  readonly errors: readonly { readonly name: string; readonly value?: unknown; readonly message: string }[];
  readonly fields: readonly {
    readonly name: string;
    readonly type: string;
    readonly required: boolean;
    readonly defaultValue?: unknown;
    readonly documentation?: string;
    readonly group?: string;
    readonly importance?: string;
    readonly allowedValues?: readonly unknown[];
    readonly sensitive: boolean;
    readonly value?: unknown;
    readonly errors: readonly string[];
  }[];
}

export interface ConnectorPluginConfigKeyInfo {
  readonly name: string;
  readonly type: string;
  readonly required: boolean;
  readonly defaultValue?: string;
  readonly documentation?: string;
  readonly group?: string;
  readonly importance?: string;
}

interface ConnectorEntry {
  readonly name: string;
  readonly mutex: AsyncMutex;
  connectorClass: string;
  version: string;
  config: ConnectorConfig;
  /** The config with provider references resolved, kept only to hide its secrets in error messages. */
  resolvedConfig: ConnectorConfig | undefined;
  type: 'sink' | 'source';
  state: ConnectorRuntimeState;
  targetState: ConnectTargetState;
  worker: SourceWorker | SinkWorker | undefined;
  offsets: SourceOffsetStore | undefined;
  definition: ConfigDefinition | undefined;
  preparedPlugin: ConnectorPluginInstance | undefined;
  taskConfigs: readonly ConnectorConfig[];
  readonly taskStates: Map<number, WorkerTaskStateChange>;
  readonly topics: Set<string>;
  assignedTaskIds: readonly number[];
  connectorOwner: boolean;
  groupGeneration: number | undefined;
  awaitingTaskConfigs: boolean;
  lastTaskConfigCommitSequence: number;
  reconfigurationRequestGeneration: number | undefined;
  reconfigurationScheduledGeneration: number | undefined;
  pauseOnStart: boolean;
  readonly configReloadTimers: Map<string, NodeJS.Timeout>;
  generation: number;
  error: unknown;
}

const TASKS_MAX_CONFIG = 'tasks.max';
const CONNECTOR_CLASS_CONFIG = 'connector.class';
const STATUS_TRANSITION_TIMEOUT_MS = 30_000;
const MAX_TIMER_DELAY_MS = 2_147_483_647;

/** Manages multiple source and sink connectors on a single Connect worker. */
export class ConnectWorker {
  private readonly registry: ConnectorRegistry;
  private readonly configProviderTransformer: ConfigProviderTransformer;
  private readonly createSourceRecordWriter: ConnectWorkerOptions['createSourceRecordWriter'];
  private readonly createSinkRecordSource: ConnectWorkerOptions['createSinkRecordSource'];
  private readonly createSourceOffsetStore: NonNullable<ConnectWorkerOptions['createSourceOffsetStore']>;
  private readonly configBackingStore: KafkaJsConnectConfigBackingStore | undefined;
  private readonly workerGroup: KafkaJsConnectWorkerGroup | undefined;
  private readonly statusBackingStore: KafkaJsConnectStatusBackingStore | undefined;
  private readonly transformationRegistry: TransformationRegistry;
  private readonly sourceErrorReporter: SourceErrorReporter | undefined;
  private readonly sinkErrorReporter: SinkErrorReporter | undefined;
  private readonly workerIdentity: string;
  private readonly idlePollIntervalMs: number | undefined;
  private readonly retryTimeoutMs: number | undefined;
  private readonly retryDelayMs: number | undefined;
  private readonly onTaskReconfiguration: ((connectorName: string) => void) | undefined;
  private readonly connectors = new Map<string, ConnectorEntry>();
  private readonly pendingNames = new Set<string>();
  private readonly connectorConfigChangeSequences = new Map<string, number>();
  private readonly taskConfigCommitSequences = new Map<string, number>();
  private configEventSequence = 0;
  private readonly reconciliation = new AsyncMutex();
  private removeConfigChangeListener: (() => void) | undefined;
  private removeGroupAssignmentListener: (() => void) | undefined;
  private reconciliationScheduled = false;
  private groupPauseScheduled = false;
  private reconciliationError: unknown;
  private closing = false;
  private closeOperation: Promise<void> | null = null;

  constructor(options: ConnectWorkerOptions) {
    this.registry = options.registry;
    this.configProviderTransformer = (options.configProviderRegistry ?? new ConfigProviderRegistry())
      .createTransformer(options.workerConfig);
    this.createSourceRecordWriter = options.createSourceRecordWriter;
    this.createSinkRecordSource = options.createSinkRecordSource;
    this.createSourceOffsetStore = options.createSourceOffsetStore
      ?? createKafkaConnectSourceOffsetStoreFactory(options.workerConfig);
    this.configBackingStore = options.configBackingStore;
    this.workerGroup = options.workerGroup;
    this.statusBackingStore = options.statusBackingStore;
    this.transformationRegistry = options.transformationRegistry ?? new TransformationRegistry();
    this.sourceErrorReporter = options.sourceErrorReporter;
    this.sinkErrorReporter = options.sinkErrorReporter;
    if (this.workerGroup !== undefined && this.configBackingStore === undefined) {
      throw new ConnectDataError('A config backing store is required when ConnectWorker uses a worker group');
    }
    if (this.workerGroup !== undefined && this.statusBackingStore === undefined) {
      throw new ConnectDataError('A status backing store is required when ConnectWorker uses a worker group');
    }
    this.workerIdentity = options.workerId ?? `${hostname()}:${process.pid}`;
    this.idlePollIntervalMs = options.idlePollIntervalMs;
    this.retryTimeoutMs = options.retryTimeoutMs;
    this.retryDelayMs = options.retryDelayMs;
    this.onTaskReconfiguration = options.onTaskReconfiguration;
    if (this.workerIdentity.trim().length === 0) throw new ConnectDataError('workerId must be a non-empty string');
  }

  /** Creates a worker and restores connector configs from its configured backing store. */
  static async open(options: ConnectWorkerOptions): Promise<ConnectWorker> {
    const worker = new ConnectWorker(options);
    if (options.configBackingStore !== undefined) {
      try {
        worker.watchBackingStore();
        await worker.restoreConnectors();
      } catch (error) {
        await worker.close().catch(() => undefined);
        throw error;
      }
    }
    return worker;
  }

  get workerId(): string {
    return this.workerIdentity;
  }

  getKafkaClusterId(): Promise<string | null> {
    return this.workerGroup?.getKafkaClusterId() ?? Promise.resolve(null);
  }

  get lastReconciliationError(): string | undefined {
    return this.reconciliationError === undefined ? undefined : String(this.reconciliationError);
  }

  async addConnector(options: AddConnectorOptions): Promise<ConnectConnectorInfo> {
    const name = validateConnectorName(options.name);
    if (!this.ownsConnector(name)) {
      if (this.configBackingStore === undefined || this.workerGroup === undefined) {
        throw new ConnectConflictError(`Connector ${name} is assigned to another worker`);
      }
      if (this.configBackingStore.getConnector(name) !== null || this.pendingNames.has(name)) {
        throw new ConnectConflictError(`Connector ${name} already exists`);
      }
      const config = freezeConfig(options.config);
      const connectorClass = getConnectorClass(config);
      const plugin = this.registry.create(connectorClass, config);
      await validateConnectorConfig(plugin.connector, await this.configProviderTransformer.transform(config));
      const initialState = options.initialState ?? 'RUNNING';
      await this.configBackingStore.putConnectorConfig(name, config, targetStateForInitial(initialState));
      return this.getStoredConnector(name);
    }
    return this.addConnectorInternal(options, true);
  }

  async restoreConnectors(): Promise<readonly ConnectConnectorInfo[]> {
    if (this.configBackingStore === undefined) {
      throw new ConnectDataError('A config backing store is required to restore connectors');
    }
    await this.reconcileStoredConnectors();
    return Object.freeze(this.listConnectors().map((name) => this.getConnector(name)));
  }

  private watchBackingStore(): void {
    if (this.configBackingStore === undefined || this.removeConfigChangeListener !== undefined) return;
    this.removeConfigChangeListener = this.configBackingStore.subscribe((change) => {
      const sequence = ++this.configEventSequence;
      if (change.type === 'tasks-updated') {
        const stored = this.configBackingStore?.getConnector(change.name);
        if (stored !== null && stored !== undefined &&
          (this.connectors.has(change.name) || this.shouldManageStoredConnector(change.name, stored))) {
          this.taskConfigCommitSequences.set(change.name, sequence);
        }
      } else if (change.type === 'connector-updated') {
        const entry = this.connectors.get(change.connector.name);
        if (entry !== undefined && !configsEqual(entry.config, change.connector.config)) {
          this.connectorConfigChangeSequences.set(change.connector.name, sequence);
        }
      } else if (change.type === 'task-reconfiguration-requested') {
        const entry = this.connectors.get(change.name);
        if (entry !== undefined && this.ownsConnector(change.name)) {
          this.requestTaskReconfiguration(entry, entry.generation);
        }
      }
      this.queueReconciliation();
    });
    this.removeGroupAssignmentListener = this.workerGroup?.subscribe((assignment) => {
      if (assignment.ready) this.queueReconciliation();
      else this.queueGroupPause();
    });
  }

  private queueGroupPause(): void {
    if (this.closing || this.groupPauseScheduled) return;
    this.groupPauseScheduled = true;
    queueMicrotask(() => {
      this.groupPauseScheduled = false;
      if (this.closing) return;
      void this.reconciliation.run(async () => {
        for (const entry of this.connectors.values()) {
          await entry.mutex.run(async () => {
            if (entry.state !== 'RUNNING' || entry.worker === undefined) return;
            entry.worker.pause();
            entry.state = 'PAUSED';
            for (const [taskId] of entry.taskStates) entry.taskStates.set(taskId, { taskId, state: 'PAUSED' });
          });
        }
      }).catch((error: unknown) => {
        this.reconciliationError = error;
      });
    });
  }

  private queueReconciliation(): void {
    if (this.closing || this.reconciliationScheduled) return;
    this.reconciliationScheduled = true;
    queueMicrotask(() => {
      this.reconciliationScheduled = false;
      if (this.closing) return;
      void this.reconcileStoredConnectors().catch((error: unknown) => {
        this.reconciliationError = error;
      });
    });
  }

  private async reconcileStoredConnectors(): Promise<void> {
    if (this.configBackingStore === undefined) return;
    await this.reconciliation.run(async () => {
      if (this.closing) return;
      if (this.workerGroup !== undefined && !this.workerGroup.currentAssignment.ready) return;
      this.reconciliationError = undefined;
      const storedNames = new Set(this.configBackingStore!.listConnectors());
      for (const entry of [...this.connectors.values()]) {
        await this.reconcileEntry(entry).catch((error: unknown) => {
          this.reconciliationError = error;
        });
      }

      for (const name of storedNames) {
        const stored = this.configBackingStore!.getConnector(name);
        if (stored === null || !this.shouldManageStoredConnector(name, stored) ||
          this.connectors.has(name) || this.pendingNames.has(name)) continue;
        try {
          await this.addConnectorInternal({
            name: stored.name,
            config: stored.config,
            initialState: initialStateForTarget(stored.targetState),
          }, false, stored.taskConfigs);
        } catch (error) {
          this.reconciliationError = error;
          this.recordFailedConnector(stored, error);
        }
      }
    });
  }

  private async reconcileEntry(entry: ConnectorEntry): Promise<void> {
    const stored = this.configBackingStore!.getConnector(entry.name);
    if (stored === null || !this.shouldManageStoredConnector(entry.name, stored)) {
      await this.unloadLocalConnector(entry, stored === null);
      return;
    }
    if (this.pendingNames.has(entry.name)) return;
    await entry.mutex.run(() => this.reconcileLockedEntry(entry));
  }

  /** Compares an entry with the stored state once no other operation on it is running. */
  private async reconcileLockedEntry(entry: ConnectorEntry): Promise<void> {
    const stored = this.configBackingStore!.getConnector(entry.name);
    if (stored === null || this.connectors.get(entry.name) !== entry) return;
    const taskConfigCommitSequence = this.taskConfigCommitSequences.get(entry.name) ?? 0;
    const taskConfigsCommitted = taskConfigCommitSequence > entry.lastTaskConfigCommitSequence;
    const taskConfigsCommittedAfterConfig = taskConfigCommitSequence >
      (this.connectorConfigChangeSequences.get(entry.name) ?? 0);
    const configChanged = !configsEqual(entry.config, stored.config);
    if (entry.awaitingTaskConfigs) {
      if (!taskConfigsCommittedAfterConfig) {
        entry.lastTaskConfigCommitSequence = taskConfigCommitSequence;
        if (configChanged) await this.updateEntryConfig(entry, stored.config, false, 'STOPPED');
        return;
      }
      entry.awaitingTaskConfigs = false;
    }
    const connectorOwner = this.ownsConnector(entry.name);
    // The owner generates the task configs, so its own are newer than the stored ones until they are committed.
    const taskConfigs = connectorOwner && entry.connectorOwner ? entry.taskConfigs : stored.taskConfigs;
    const assignmentChanged = entry.connectorOwner !== connectorOwner ||
      !numberListsEqual(entry.assignedTaskIds, this.ownedTaskIds(entry.name, taskConfigs));
    entry.groupGeneration = this.workerGroup?.currentAssignment.generation;
    if (assignmentChanged) {
      await this.stopEntry(entry, 'STOPPED');
      entry.connectorOwner = connectorOwner;
      entry.taskConfigs = Object.freeze(stored.taskConfigs.map(freezeConfig));
    } else if (!connectorOwner && !configChanged &&
      (taskConfigsCommitted || !taskConfigsEqual(entry.taskConfigs, stored.taskConfigs))) {
      await this.stopEntry(entry, 'STOPPED');
      entry.taskConfigs = Object.freeze(stored.taskConfigs.map(freezeConfig));
    }
    entry.lastTaskConfigCommitSequence = taskConfigCommitSequence;
    if (configChanged) {
      entry.targetState = stored.targetState;
      if (!connectorOwner && !taskConfigsCommittedAfterConfig) {
        await this.updateEntryConfig(entry, stored.config, false, 'STOPPED');
        entry.awaitingTaskConfigs = true;
        return;
      }
      if (!connectorOwner) entry.taskConfigs = Object.freeze(stored.taskConfigs.map(freezeConfig));
      await this.updateEntryConfig(entry, stored.config, false, stored.targetState);
    }
    await this.applyStoredTargetState(entry, stored.targetState);
    this.publishConnectorStatus(entry);
    for (const taskState of entry.taskStates.values()) this.publishTaskStatus(entry, taskState);
  }

  /** Keeps a stored connector that cannot be loaded visible, so one bad config does not stop the worker. */
  private recordFailedConnector(stored: StoredConnectorConfig, error: unknown): void {
    let entry = this.connectors.get(stored.name);
    if (entry === undefined) {
      entry = this.createEntry(stored.name, freezeConfig(stored.config), stored.taskConfigs, stored.targetState);
      this.connectors.set(stored.name, entry);
    }
    entry.state = 'FAILED';
    entry.error = error;
    this.publishConnectorStatus(entry, 'FAILED', error);
  }

  private shouldManageStoredConnector(name: string, stored: StoredConnectorConfig): boolean {
    if (this.ownsConnector(name)) return true;
    if (stored.targetState === 'STOPPED') return false;
    return stored.taskConfigs.some((_config, taskId) => this.ownsTask(name, taskId));
  }

  private async applyStoredTargetState(entry: ConnectorEntry, target: ConnectTargetState): Promise<void> {
    entry.targetState = target;
    if (target === 'STOPPED') {
      if (entry.state !== 'STOPPED' || entry.worker !== undefined) await this.stopEntry(entry, 'STOPPED');
      return;
    }
    if (target === 'PAUSED') {
      if (entry.state === 'PAUSED') return;
      if (entry.worker !== undefined) {
        entry.worker.pause();
        entry.state = 'PAUSED';
        for (const [taskId] of entry.taskStates) {
          const change = { taskId, state: 'PAUSED' as const };
          entry.taskStates.set(taskId, change);
          this.publishTaskStatus(entry, change);
        }
        this.publishConnectorStatus(entry);
      } else if (entry.state !== 'FAILED') {
        await this.startEntry(entry, 'PAUSED');
      }
      return;
    }
    if (entry.state === 'PAUSED' && entry.worker !== undefined) {
      entry.worker.resume();
      entry.state = 'RUNNING';
      for (const [taskId] of entry.taskStates) {
        const change = { taskId, state: 'RUNNING' as const };
        entry.taskStates.set(taskId, change);
        this.publishTaskStatus(entry, change);
      }
      this.publishConnectorStatus(entry);
    } else if (entry.state === 'STOPPED') {
      await this.startEntry(entry);
    }
  }

  private async unloadLocalConnector(entry: ConnectorEntry, deleted = false): Promise<void> {
    await entry.mutex.run(async () => {
      if (this.connectors.get(entry.name) !== entry) return;
      const errors: unknown[] = [];
      await this.stopEntry(entry, 'STOPPED').catch((error: unknown) => errors.push(error));
      if (deleted) {
        await this.statusBackingStore?.deleteConnectorStatus(entry.name).catch((error: unknown) => errors.push(error));
      } else {
        this.publishConnectorStatus(entry, 'UNASSIGNED');
      }
      await entry.offsets?.close().catch((error: unknown) => errors.push(error));
      entry.offsets = undefined;
      this.connectors.delete(entry.name);
      if (errors.length > 0) throw new AggregateError(errors, `Could not unload connector ${entry.name}`);
    });
  }

  private ownsConnector(name: string): boolean {
    return this.workerGroup === undefined || this.workerGroup.owns(`connector:${name}`);
  }

  private ownsTask(name: string, taskId: number): boolean {
    return this.workerGroup === undefined || this.workerGroup.owns(`task:${name}:${taskId}`);
  }

  private ownedTaskIds(name: string, taskConfigs: readonly ConnectorConfig[]): readonly number[] {
    return Object.freeze(taskConfigs.map((_config, taskId) => taskId).filter((taskId) => this.ownsTask(name, taskId)));
  }

  private async addConnectorInternal(
    options: AddConnectorOptions,
    persistConfig: boolean,
    taskConfigs: readonly ConnectorConfig[] = [],
  ): Promise<ConnectConnectorInfo> {
    this.assertOpen();
    const name = validateConnectorName(options.name);
    if (this.connectors.has(name) || this.pendingNames.has(name)) {
      throw new ConnectConflictError(`Connector ${name} already exists`);
    }
    this.pendingNames.add(name);
    try {
      const config = freezeConfig(options.config);
      const connectorClass = getConnectorClass(config);
      const plugin = this.registry.create(connectorClass, config);
      await validateConnectorConfig(plugin.connector, await this.configProviderTransformer.transform(config));
      const initialState = options.initialState ?? 'RUNNING';
      if (persistConfig) {
        await this.configBackingStore?.putConnectorConfig(name, config, targetStateForInitial(initialState));
      }
      const entry = this.createEntry(name, config, taskConfigs, targetStateForInitial(initialState), plugin);
      this.connectors.set(name, entry);
      if (initialState === 'PAUSED') {
        await entry.mutex.run(() => this.startEntry(entry, 'PAUSED'));
      } else if (initialState === 'RUNNING') {
        await entry.mutex.run(() => this.startEntry(entry));
      }
      this.publishConnectorStatus(entry);
      return this.getConnector(name);
    } finally {
      this.pendingNames.delete(name);
      this.queueReconciliation();
    }
  }

  private createEntry(
    name: string,
    config: ConnectorConfig,
    taskConfigs: readonly ConnectorConfig[],
    targetState: ConnectTargetState,
    plugin?: ConnectorPluginInstance,
  ): ConnectorEntry {
    return {
      name,
      mutex: new AsyncMutex(),
      connectorClass: config[CONNECTOR_CLASS_CONFIG] ?? '',
      version: plugin === undefined ? '' : plugin.descriptor.version ?? plugin.connector.version(),
      config,
      resolvedConfig: undefined,
      type: plugin?.descriptor.kind ?? 'source',
      state: 'STOPPED',
      targetState,
      worker: undefined,
      offsets: undefined,
      definition: plugin === undefined ? undefined : getConfigDefinition(plugin),
      preparedPlugin: plugin,
      taskConfigs: Object.freeze(taskConfigs.map(freezeConfig)),
      taskStates: new Map(),
      topics: new Set(),
      assignedTaskIds: this.ownedTaskIds(name, taskConfigs),
      connectorOwner: this.ownsConnector(name),
      groupGeneration: this.workerGroup?.currentAssignment.generation,
      awaitingTaskConfigs: false,
      lastTaskConfigCommitSequence: this.taskConfigCommitSequences.get(name) ?? 0,
      reconfigurationRequestGeneration: undefined,
      reconfigurationScheduledGeneration: undefined,
      pauseOnStart: false,
      configReloadTimers: new Map(),
      generation: 0,
      error: undefined,
    };
  }

  listConnectors(): readonly string[] {
    if (this.workerGroup !== undefined && this.configBackingStore !== undefined) {
      return this.configBackingStore.listConnectors();
    }
    return Object.freeze([...this.connectors.keys()].sort());
  }

  listConnectorPlugins(): readonly ConnectorPluginInfo[] {
    return Object.freeze(this.registry.list().map((descriptor) => {
      const version = descriptor.version ?? this.registry.create(descriptor.name).connector.version();
      return Object.freeze({
        class: descriptor.name,
        type: descriptor.kind,
        version,
        aliases: descriptor.aliases,
      });
    }));
  }

  getConnectorPluginConfigDefinition(connectorClass: string, version = 'latest'): readonly ConnectorPluginConfigKeyInfo[] {
    const plugin = this.registry.create(connectorClass);
    const pluginVersion = plugin.descriptor.version ?? plugin.connector.version();
    if (version !== 'latest' && version !== pluginVersion) {
      throw new ConnectNotFoundError(`Connector plugin ${connectorClass} version ${version} does not exist`);
    }
    const definition = plugin.connector.configDefinition?.();
    if (definition === undefined) return Object.freeze([]);
    return Object.freeze(definition.all().map((field) => {
      const sensitive = field.sensitive === true || field.type === 'password' || isSensitiveConfigName(field.name);
      return Object.freeze({
        name: field.name,
        type: field.type,
        required: field.required ?? false,
        ...(!sensitive && field.defaultValue !== undefined && field.defaultValue !== null
          ? { defaultValue: formatConfigValue(field.defaultValue) }
          : {}),
        ...(field.documentation === undefined ? {} : { documentation: field.documentation }),
        ...(field.group === undefined ? {} : { group: field.group }),
        ...(field.importance === undefined ? {} : { importance: field.importance }),
      });
    }));
  }

  async validateConnectorPluginConfig(
    connectorClass: string,
    config: ConnectorConfig,
  ): Promise<ConnectorPluginConfigValidation> {
    const plugin = this.registry.create(connectorClass, config);
    const runtimeConfig = await this.configProviderTransformer.transform(config);
    const validation = await connectorConfigValidation(plugin.connector, runtimeConfig);
    const sensitiveFields = new Set((validation.definition?.all() ?? [])
      .filter((field) => field.sensitive === true || field.type === 'password' || isSensitiveConfigName(field.name))
      .map((field) => field.name));
    const errorsByField = new Map<string, string[]>();
    for (const error of validation.errors) {
      const messages = errorsByField.get(error.name) ?? [];
      messages.push(error.message);
      errorsByField.set(error.name, messages);
    }
    const fields = validation.definition?.all().map((field) => {
      const value = validation.result?.values[field.name];
      const sensitive = field.sensitive === true || field.type === 'password' || isSensitiveConfigName(field.name);
      return Object.freeze({
        name: field.name,
        type: field.type,
        required: field.required ?? false,
        ...(!sensitive && field.defaultValue !== undefined && field.defaultValue !== null
          ? { defaultValue: field.defaultValue }
          : {}),
        ...(field.documentation === undefined ? {} : { documentation: field.documentation }),
        ...(field.group === undefined ? {} : { group: field.group }),
        ...(field.importance === undefined ? {} : { importance: field.importance }),
        ...(field.allowedValues === undefined || sensitive ? {} : { allowedValues: field.allowedValues }),
        sensitive,
        ...(sensitive || value === undefined ? {} : { value }),
        errors: Object.freeze(errorsByField.get(field.name) ?? []),
      });
    }) ?? [];
    const errors = validation.errors.map((error) => sensitiveFields.has(error.name)
      ? Object.freeze({ name: error.name, message: error.message })
      : error);
    return Object.freeze({
      class: plugin.descriptor.name,
      valid: validation.errors.length === 0,
      errors: Object.freeze(errors),
      fields: Object.freeze(fields),
    });
  }

  getConnector(name: string): ConnectConnectorInfo {
    if (this.workerGroup !== undefined) return this.getStoredConnector(name);
    const entry = this.connectors.get(name);
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    const tasks = entry.taskConfigs.map((config, id): ConnectTaskInfo => {
      const taskState = entry.taskStates.get(id);
      const task: ConnectTaskInfo = {
        id,
        state: taskState?.state ?? (entry.state === 'RUNNING' ? 'RUNNING' : 'STARTING'),
        workerId: this.workerIdentity,
        config: redactConfig(config, entry.definition),
        ...(taskState?.error === undefined ? {} : { error: this.errorMessage(taskState.error, entry) }),
      };
      return Object.freeze(task);
    });
    return Object.freeze({
      name: entry.name,
      connectorClass: entry.connectorClass,
      type: entry.type,
      state: entry.state,
      workerId: this.workerIdentity,
      config: redactConfig(entry.config, entry.definition),
      tasks: Object.freeze(tasks),
      ...(entry.error === undefined ? {} : { error: this.errorMessage(entry.error, entry) }),
    });
  }

  getConnectorConfig(name: string): ConnectorConfig {
    if (this.workerGroup !== undefined) return this.getStoredConnector(name).config;
    const entry = this.connectors.get(name);
    if (entry !== undefined) return redactConfig(entry.config, entry.definition);
    throw new ConnectNotFoundError(`Connector ${name} does not exist`);
  }

  getConnectorTopics(name: string): readonly string[] {
    this.getConnector(name);
    if (this.statusBackingStore !== undefined) return this.statusBackingStore.getConnectorTopics(name);
    return Object.freeze([...(this.connectors.get(name)?.topics ?? [])].sort());
  }

  resetConnectorTopics(name: string): void {
    this.getConnector(name);
    const entry = this.connectors.get(name);
    if (entry !== undefined) entry.topics.clear();
    const topics = this.statusBackingStore?.getConnectorTopics(name) ?? [];
    for (const topic of topics) {
      void this.statusBackingStore?.deleteTopicStatus(name, topic).catch((error: unknown) => {
        this.reconciliationError = error;
      });
    }
    if (entry === undefined && this.workerGroup === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
  }

  private getStoredConnector(name: string): ConnectConnectorInfo {
    const stored = this.configBackingStore?.getConnector(name);
    if (stored === null || stored === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    const connectorClass = getConnectorClass(stored.config);
    let type: 'sink' | 'source' = 'source';
    let definition: ConfigDefinition | undefined;
    try {
      const plugin = this.registry.create(connectorClass, stored.config);
      type = plugin.descriptor.kind;
      definition = getConfigDefinition(plugin);
    } catch {
      definition = undefined;
    }
    const connectorStatus = this.statusBackingStore?.getConnectorStatus(name);
    const state = connectorStatus === null || connectorStatus === undefined
      ? initialRuntimeStateForTarget(stored.targetState)
      : runtimeStateForConnectStatus(connectorStatus.state);
    const tasks = stored.taskConfigs.map((config, id): ConnectTaskInfo => {
      const status = this.statusBackingStore?.getTaskStatus(name, id);
      return Object.freeze({
        id,
        state: status === null || status === undefined ? 'STARTING' : taskStateForConnectStatus(status.state),
        workerId: status?.workerId ?? 'UNASSIGNED',
        config: redactConfig(config, definition),
        ...(status?.trace === undefined ? {} : { error: status.trace }),
      });
    });
    return Object.freeze({
      name,
      connectorClass,
      type,
      state,
      workerId: connectorStatus?.workerId ?? 'UNASSIGNED',
      config: redactConfig(stored.config, definition),
      tasks: Object.freeze(tasks),
      ...(connectorStatus?.trace === undefined ? {} : { error: connectorStatus.trace }),
    });
  }

  async getConnectorOffsets(name: string): Promise<readonly SourceOffsetEntry[]> {
    if (this.workerGroup !== undefined) {
      return this.withStoredSourceOffsetStore(name, (store) => store.getOffsets());
    }
    const entry = this.requireEntry(name);
    return entry.mutex.run(async () => {
      if (entry.type !== 'source') throw new ConnectDataError(`Connector ${name} is not a source connector`);
      const store = await this.ensureOffsetStore(entry);
      return store.getOffsets();
    });
  }

  async alterConnectorOffsets(name: string, offsets: readonly SourceOffsetChange[]): Promise<void> {
    if (this.workerGroup !== undefined) {
      this.requireStoppedStoredConnector(name);
      await this.withStoredSourceOffsetStore(name, (store) => applyOffsetChanges(store, offsets));
      return;
    }
    const entry = this.requireEntry(name);
    await entry.mutex.run(async () => {
      if (entry.type !== 'source') throw new ConnectDataError(`Connector ${name} is not a source connector`);
      if (entry.state !== 'STOPPED') throw new ConnectConflictError(`Connector ${name} must be stopped before offsets can be altered`);
      const store = await this.ensureOffsetStore(entry);
      await applyOffsetChanges(store, offsets);
    });
  }

  async resetConnectorOffsets(name: string): Promise<void> {
    if (this.workerGroup !== undefined) {
      this.requireStoppedStoredConnector(name);
      await this.withStoredSourceOffsetStore(name, (store) => store.replaceOffsets([]));
      return;
    }
    const entry = this.requireEntry(name);
    await entry.mutex.run(async () => {
      if (entry.type !== 'source') throw new ConnectDataError(`Connector ${name} is not a source connector`);
      if (entry.state !== 'STOPPED') throw new ConnectConflictError(`Connector ${name} must be stopped before offsets can be reset`);
      const store = await this.ensureOffsetStore(entry);
      await store.replaceOffsets([]);
    });
  }

  getTaskConfig(name: string, taskId: number): ConnectorConfig {
    if (this.workerGroup !== undefined) {
      const task = this.getStoredConnector(name).tasks.find((candidate) => candidate.id === taskId);
      if (task === undefined) throw new ConnectDataError(`Task ${taskId} for connector ${name} does not exist`);
      return task.config;
    }
    const entry = this.requireEntry(name);
    const config = entry.taskConfigs[taskId];
    if (config === undefined) throw new ConnectDataError(`Task ${taskId} for connector ${name} does not exist`);
    return redactConfig(config, entry.definition);
  }

  async startConnector(name: string): Promise<ConnectConnectorInfo> {
    const entry = this.connectors.get(name);
    if (entry === undefined && this.workerGroup !== undefined) {
      this.requireStoredConnector(name);
      await this.configBackingStore!.updateTargetState(name, 'STARTED');
      return this.getConnector(name);
    }
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    await entry.mutex.run(async () => {
      await this.configBackingStore?.updateTargetState(name, 'STARTED');
      entry.targetState = 'STARTED';
      await this.startEntry(entry);
      this.publishConnectorStatus(entry);
    });
    return this.getConnector(name);
  }

  async stopConnector(name: string): Promise<ConnectConnectorInfo> {
    const entry = this.connectors.get(name);
    if (entry === undefined && this.workerGroup !== undefined) {
      this.requireStoredConnector(name);
      await this.configBackingStore!.updateTargetState(name, 'STOPPED');
      return this.getConnector(name);
    }
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    await entry.mutex.run(async () => {
      await this.configBackingStore?.updateTargetState(name, 'STOPPED');
      entry.targetState = 'STOPPED';
      await this.stopEntry(entry, 'STOPPED');
      this.publishConnectorStatus(entry);
    });
    return this.getConnector(name);
  }

  async pauseConnector(name: string): Promise<ConnectConnectorInfo> {
    const entry = this.connectors.get(name);
    if (entry === undefined && this.workerGroup !== undefined) {
      this.requireStoredConnector(name);
      await this.configBackingStore!.updateTargetState(name, 'PAUSED');
      return this.getConnector(name);
    }
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    await entry.mutex.run(async () => {
      if (entry.state === 'PAUSED' && entry.targetState === 'PAUSED') return;
      await this.configBackingStore?.updateTargetState(name, 'PAUSED');
      entry.targetState = 'PAUSED';
      if (entry.worker === undefined) {
        entry.state = 'PAUSED';
        this.publishConnectorStatus(entry);
        return;
      }
      entry.worker.pause();
      entry.state = 'PAUSED';
      for (const [taskId] of entry.taskStates) {
        const change = { taskId, state: 'PAUSED' as const };
        entry.taskStates.set(taskId, change);
        this.publishTaskStatus(entry, change);
      }
      this.publishConnectorStatus(entry);
    });
    return this.getConnector(name);
  }

  async resumeConnector(name: string): Promise<ConnectConnectorInfo> {
    const entry = this.connectors.get(name);
    if (entry === undefined && this.workerGroup !== undefined) {
      this.requireStoredConnector(name);
      await this.configBackingStore!.updateTargetState(name, 'STARTED');
      return this.getConnector(name);
    }
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    await entry.mutex.run(async () => {
      await this.configBackingStore?.updateTargetState(name, 'STARTED');
      entry.targetState = 'STARTED';
      if (entry.state === 'PAUSED' && entry.worker !== undefined) {
        entry.worker.resume();
        entry.state = 'RUNNING';
        for (const [taskId] of entry.taskStates) {
          const change = { taskId, state: 'RUNNING' as const };
          entry.taskStates.set(taskId, change);
          this.publishTaskStatus(entry, change);
        }
        this.publishConnectorStatus(entry);
        return;
      }
      await this.startEntry(entry);
    });
    return this.getConnector(name);
  }

  async restartConnector(name: string, options: RestartConnectorOptions = {}): Promise<ConnectConnectorInfo> {
    if (this.workerGroup !== undefined) {
      const stored = this.requireStoredConnector(name);
      if (options.includeTasks === false) {
        const current = this.getConnector(name);
        if (options.onlyFailed === true && current.state !== 'FAILED') return current;
        if (stored.targetState === 'STOPPED') {
          throw new ConnectConflictError(`Connector ${name} must be started or paused before it can be restarted`);
        }
        const connectorStatus = this.statusBackingStore!.getConnectorStatus(name);
        if (connectorStatus !== null && connectorStatus.workerId !== this.workerIdentity) {
          throw new ConnectConflictError(
            `Connector-only restart for ${name} must be sent to its owner worker ${connectorStatus.workerId}`,
          );
        }
        const entry = this.connectors.get(name);
        if (entry === undefined || !entry.connectorOwner) {
          throw new ConnectConflictError(`This worker does not own connector ${name}`);
        }
        await this.restartConnectorInstance(entry, options.onlyFailed === true);
        return this.getConnector(name);
      }
      const current = this.getConnector(name);
      if (options.onlyFailed === true && current.state !== 'FAILED' &&
        !current.tasks.some((task) => task.state === 'FAILED')) return current;
      if (stored.targetState === 'STOPPED') {
        throw new ConnectConflictError(`Connector ${name} must be started or paused before it can be restarted`);
      }
      try {
        await this.configBackingStore!.updateTargetState(name, 'STOPPED');
        await this.waitForConnectorStatus(name, 'STOPPED');
      } finally {
        await this.configBackingStore!.updateTargetState(name, stored.targetState);
      }
      return this.getConnector(name);
    }
    const entry = this.requireEntry(name);
    if (options.includeTasks === false) {
      await this.restartConnectorInstance(entry, options.onlyFailed === true);
      return this.getConnector(name);
    }
    await entry.mutex.run(async () => {
      if (options.onlyFailed === true && entry.state !== 'FAILED') return;
      await this.restartEntry(entry);
    });
    return this.getConnector(name);
  }

  /** Restarts one task. A worker runs all of its tasks for a connector together, so they restart with it. */
  async restartTask(name: string, taskId: number): Promise<void> {
    const taskConfigs = this.workerGroup === undefined
      ? this.requireEntry(name).taskConfigs
      : this.requireStoredConnector(name).taskConfigs;
    if (taskConfigs[taskId] === undefined) {
      throw new ConnectNotFoundError(`Task ${taskId} for connector ${name} does not exist`);
    }
    const entry = this.connectors.get(name);
    if (entry === undefined || !this.ownsTask(name, taskId)) {
      const owner = this.statusBackingStore?.getTaskStatus(name, taskId)?.workerId;
      throw new ConnectConflictError(
        `Restart of task ${taskId} for ${name} must be sent to its owner worker${owner === undefined ? '' : ` ${owner}`}`,
      );
    }
    await entry.mutex.run(() => this.restartEntry(entry));
  }

  private async restartEntry(entry: ConnectorEntry): Promise<void> {
    if (entry.targetState === 'STOPPED') {
      throw new ConnectConflictError(`Connector ${entry.name} must be started or paused before it can be restarted`);
    }
    await this.stopEntry(entry, 'STOPPED');
    await this.startEntry(entry, entry.targetState === 'PAUSED' ? 'PAUSED' : 'RUNNING');
  }

  private async restartConnectorInstance(entry: ConnectorEntry, onlyFailed: boolean): Promise<void> {
    await entry.mutex.run(async () => {
      if (onlyFailed && entry.state !== 'FAILED') return;
      if (entry.state === 'FAILED' && entry.worker === undefined) {
        await this.restartEntry(entry);
        return;
      }
      if (entry.state === 'STOPPED' || entry.state === 'STOPPING' || entry.state === 'STARTING') {
        throw new ConnectConflictError(`Connector ${entry.name} must be started or paused before it can be restarted`);
      }
      const worker = entry.worker;
      if (worker === undefined || !entry.connectorOwner) {
        throw new ConnectConflictError(`Connector ${entry.name} has no active connector instance on this worker`);
      }
      const previousState = entry.state;
      entry.state = 'STARTING';
      this.publishConnectorStatus(entry, 'RESTARTING');
      try {
        await worker.restartConnector();
        entry.state = previousState === 'PAUSED' ? 'PAUSED' : 'RUNNING';
        entry.error = undefined;
        this.publishConnectorStatus(entry);
      } catch (error) {
        entry.state = 'FAILED';
        entry.error = error;
        this.publishConnectorStatus(entry, 'FAILED', error);
        throw error;
      }
    });
  }

  async updateConnectorConfig(name: string, config: ConnectorConfig): Promise<ConnectConnectorInfo> {
    if (this.workerGroup !== undefined) {
      const stored = this.requireStoredConnector(name);
      const previousPlugin = this.registry.create(getConnectorClass(stored.config), stored.config);
      const nextConfig = restoreRedactedConfig(config, stored.config, getConfigDefinition(previousPlugin));
      const connectorClass = getConnectorClass(nextConfig);
      const plugin = this.registry.create(connectorClass, nextConfig);
      await validateConnectorConfig(plugin.connector, await this.configProviderTransformer.transform(nextConfig));
      await this.configBackingStore!.putConnectorConfig(name, nextConfig, stored.targetState);
      return this.getConnector(name);
    }
    const entry = this.connectors.get(name);
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    await entry.mutex.run(async () => {
      await this.updateEntryConfig(entry, restoreRedactedConfig(config, entry.config, entry.definition));
    });
    return this.getConnector(name);
  }

  async patchConnectorConfig(name: string, patch: Readonly<Record<string, string | null>>): Promise<ConnectConnectorInfo> {
    if (this.workerGroup !== undefined) {
      const stored = this.requireStoredConnector(name);
      const config: Record<string, string> = { ...stored.config };
      for (const [key, value] of Object.entries(patch)) {
        if (value === null) delete config[key];
        else config[key] = value;
      }
      return this.updateConnectorConfig(name, config);
    }
    const entry = this.connectors.get(name);
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    await entry.mutex.run(async () => {
      const config: Record<string, string> = { ...entry.config };
      for (const [key, value] of Object.entries(patch)) {
        if (value === null) delete config[key];
        else config[key] = value;
      }
      await this.updateEntryConfig(entry, restoreRedactedConfig(config, entry.config, entry.definition));
    });
    return this.getConnector(name);
  }

  async deleteConnector(name: string): Promise<void> {
    const entry = this.connectors.get(name);
    if (entry === undefined && this.workerGroup !== undefined) {
      const stored = this.configBackingStore!.getConnector(name);
      if (stored === null) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
      await this.configBackingStore!.removeConnectorConfig(name);
      await this.statusBackingStore!.deleteConnectorStatus(name);
      return;
    }
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    await entry.mutex.run(async () => {
      const errors: unknown[] = [];
      await this.stopEntry(entry, 'STOPPED').catch((error: unknown) => errors.push(error));
      await this.configBackingStore?.removeConnectorConfig(entry.name).catch((error: unknown) => errors.push(error));
      await this.statusBackingStore?.deleteConnectorStatus(entry.name).catch((error: unknown) => errors.push(error));
      await entry.offsets?.close().catch((error: unknown) => errors.push(error));
      entry.offsets = undefined;
      this.connectors.delete(entry.name);
      if (errors.length > 0) throw new AggregateError(errors, `Could not fully delete connector ${entry.name}`);
    });
  }

  private requireStoredConnector(name: string): StoredConnectorConfig {
    const stored = this.configBackingStore?.getConnector(name);
    if (stored === null || stored === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    return stored;
  }

  private requireStoppedStoredConnector(name: string): StoredConnectorConfig {
    const stored = this.requireStoredConnector(name);
    const status = this.statusBackingStore?.getConnectorStatus(name);
    if (stored.targetState !== 'STOPPED' || status?.state !== 'STOPPED') {
      throw new ConnectConflictError(`Connector ${name} must be stopped on every worker before offsets can be altered`);
    }
    return stored;
  }

  private waitForConnectorStatus(name: string, expected: ConnectStatusState): Promise<void> {
    const store = this.statusBackingStore;
    if (store === undefined) return Promise.reject(new ConnectDataError('A status backing store is required for distributed operations'));
    const current = store.getConnectorStatus(name);
    if (current?.state === expected) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      let timer: NodeJS.Timeout;
      const finish = (error?: unknown): void => {
        clearTimeout(timer);
        removeListener();
        if (error === undefined) resolve();
        else reject(error);
      };
      const removeListener = store.subscribe((change) => {
        if (change.type !== 'connector-status' || change.status.connector !== name) return;
        if (change.status.state === expected) finish();
        else if (expected === 'STOPPED' && change.status.state === 'FAILED') {
          finish(new ConnectConflictError(`Connector ${name} failed while stopping: ${change.status.trace ?? 'unknown error'}`));
        }
      });
      timer = setTimeout(() => {
        finish(new ConnectDataError(`Timed out waiting for connector ${name} to reach ${expected}`));
      }, STATUS_TRANSITION_TIMEOUT_MS);
      const latest = store.getConnectorStatus(name);
      if (latest?.state === expected) finish();
      else if (expected === 'STOPPED' && latest?.state === 'FAILED') {
        finish(new ConnectConflictError(`Connector ${name} failed while stopping: ${latest.trace ?? 'unknown error'}`));
      }
    });
  }

  private async withStoredSourceOffsetStore<T>(
    name: string,
    operation: (store: SourceOffsetStore) => Promise<T>,
  ): Promise<T> {
    const stored = this.requireStoredConnector(name);
    const plugin = this.registry.create(getConnectorClass(stored.config), stored.config);
    if (plugin.descriptor.kind !== 'source') throw new ConnectDataError(`Connector ${name} is not a source connector`);
    const runtimeConfig = await this.configProviderTransformer.transform(stored.config);
    const store = await this.createSourceOffsetStore(name, runtimeConfig);
    let result: T | undefined;
    let operationError: unknown;
    try {
      result = await operation(store);
    } catch (error) {
      operationError = error;
    }
    try {
      await store.close();
    } catch (closeError) {
      if (operationError !== undefined) {
        throw new AggregateError([operationError, closeError], `Could not complete offset operation for connector ${name}`);
      }
      throw closeError;
    }
    if (operationError !== undefined) throw operationError;
    return result as T;
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    this.closeOperation ??= this.closeOnce();
    return this.closeOperation;
  }

  private async closeOnce(): Promise<void> {
    this.closing = true;
    this.removeConfigChangeListener?.();
    this.removeConfigChangeListener = undefined;
    this.removeGroupAssignmentListener?.();
    this.removeGroupAssignmentListener = undefined;
    const errors: unknown[] = [];
    for (const entry of [...this.connectors.values()]) {
      try {
        await entry.mutex.run(async () => {
          await this.stopEntry(entry, 'STOPPED').catch((error: unknown) => errors.push(error));
          await entry.offsets?.close().catch((error: unknown) => errors.push(error));
          entry.offsets = undefined;
          this.connectors.delete(entry.name);
        });
      } catch (error) {
        errors.push(error);
      }
    }
    await this.configProviderTransformer.close().catch((error: unknown) => errors.push(error));
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close Connect worker connectors');
  }

  private async startEntry(entry: ConnectorEntry, targetState: 'PAUSED' | 'RUNNING' = 'RUNNING'): Promise<void> {
    this.assertOpen();
    if (entry.state === 'RUNNING' || entry.state === 'STARTING') return;
    if (entry.state === 'PAUSED' && entry.worker !== undefined) {
      entry.worker.resume();
      entry.state = 'RUNNING';
      for (const [taskId] of entry.taskStates) entry.taskStates.set(taskId, { taskId, state: 'RUNNING' });
      return;
    }
    const connectorOwner = this.ownsConnector(entry.name);
    const groupGeneration = this.workerGroup?.currentAssignment.generation;
    entry.connectorOwner = connectorOwner;
    entry.groupGeneration = groupGeneration;
    if (!connectorOwner && !entry.taskConfigs.some((_config, taskId) => this.ownsTask(entry.name, taskId))) {
      entry.state = targetState === 'PAUSED' ? 'PAUSED' : 'STOPPED';
      return;
    }
    const generation = ++entry.generation;
    entry.state = 'STARTING';
    this.publishConnectorStatus(entry, 'RESTARTING');
    entry.pauseOnStart = targetState === 'PAUSED';
    entry.error = undefined;
    entry.assignedTaskIds = this.ownedTaskIds(entry.name, entry.taskConfigs);
    entry.taskStates.clear();
    const taskConfigs = connectorOwner ? undefined : entry.taskConfigs;
    const shouldRunTask = (taskId: number): boolean => this.ownsTask(entry.name, taskId);
    try {
      const plugin = entry.preparedPlugin ?? this.registry.create(entry.connectorClass, entry.config);
      entry.preparedPlugin = undefined;
      const resolvedConfig = await this.configProviderTransformer.transformWithMetadata(entry.config);
      const runtimeConfig = resolvedConfig.config;
      entry.resolvedConfig = runtimeConfig;
      const reloadAction = configReloadAction(runtimeConfig);
      if (!connectorOwner || reloadAction === 'none') this.clearConfigReloadTimers(entry);
      else this.scheduleConfigReloads(entry, generation, resolvedConfig.ttls);
      await validateConnectorConfig(plugin.connector, runtimeConfig);
      entry.definition = getConfigDefinition(plugin);
      const maxTasks = parseMaxTasks(runtimeConfig[TASKS_MAX_CONFIG]);
      const transformTaskConfig = async (config: ConnectorConfig): Promise<ConnectorConfig> => {
        const taskConfig = await this.configProviderTransformer.transformWithMetadata(config);
        if (connectorOwner && reloadAction === 'restart') {
          this.scheduleConfigReloads(entry, generation, taskConfig.ttls);
        }
        return taskConfig.config;
      };
      if (plugin.descriptor.kind === 'source') {
        if (this.createSourceRecordWriter === undefined) {
          throw new ConnectDataError('A source record writer factory is required to run source connectors');
        }
        const connector = plugin.connector as SourceConnector;
        const transformations = await this.transformationRegistry.createChain<SourceRecord>(runtimeConfig);
        try {
          const offsets = await this.ensureOffsetStore(entry, runtimeConfig);
          const writer = await this.createSourceRecordWriter(entry.name, runtimeConfig);
          const worker = new SourceWorker({
            connector,
            config: runtimeConfig,
            connectorConfig: runtimeConfig,
            transformTaskConfig,
            offsets,
            writer,
            maxTasks,
            ...(taskConfigs === undefined ? {} : { taskConfigs }),
            startConnector: connectorOwner,
            shouldRunTask,
            ...(transformations === undefined ? {} : { transformations }),
            ...(this.sourceErrorReporter === undefined ? {} : { errorReporter: this.sourceErrorReporter }),
            ...(this.idlePollIntervalMs === undefined ? {} : { idlePollIntervalMs: this.idlePollIntervalMs }),
            ...(connectorOwner ? { onTasksStarted: (configs: readonly ConnectorConfig[]) => this.onTasksStarted(entry, generation, configs) } : {}),
            onTaskStateChange: (change) => this.onTaskStateChange(entry, generation, change),
            onTopicsUsed: (topics, taskId) => this.onTopicsUsed(entry, generation, topics, taskId),
            onTaskReconfiguration: () => this.requestTaskReconfiguration(entry, generation),
          });
          entry.worker = worker;
          if (targetState === 'PAUSED' || isPausedEntry(entry)) worker.pause();
          this.observeRun(entry, generation, worker.run());
        } catch (error) {
          await transformations?.close().catch((closeError: unknown) => {
            throw new AggregateError([error, closeError], 'Could not start source worker');
          });
          throw error;
        }
      } else {
        if (this.createSinkRecordSource === undefined) {
          throw new ConnectDataError('A sink record source factory is required to run sink connectors');
        }
        const connector = plugin.connector as SinkConnector;
        const transformations = await this.transformationRegistry.createChain<SinkRecord>(runtimeConfig);
        try {
          const source = await this.createSinkRecordSource(entry.name, runtimeConfig);
          const worker = new SinkWorker({
            connector,
            config: runtimeConfig,
            connectorConfig: runtimeConfig,
            transformTaskConfig,
            source,
            maxTasks,
            ...(taskConfigs === undefined ? {} : { taskConfigs }),
            startConnector: connectorOwner,
            shouldRunTask,
            ...(transformations === undefined ? {} : { transformations }),
            ...(this.retryTimeoutMs === undefined ? {} : { retryTimeoutMs: this.retryTimeoutMs }),
            ...(this.retryDelayMs === undefined ? {} : { retryDelayMs: this.retryDelayMs }),
            ...(this.sinkErrorReporter === undefined ? {} : { errorReporter: this.sinkErrorReporter }),
            ...(connectorOwner ? { onTasksStarted: (configs: readonly ConnectorConfig[]) => this.onTasksStarted(entry, generation, configs) } : {}),
            onTaskStateChange: (change) => this.onTaskStateChange(entry, generation, change),
            onTopicsUsed: (topics, taskId) => this.onTopicsUsed(entry, generation, topics, taskId),
            onTaskReconfiguration: () => this.requestTaskReconfiguration(entry, generation),
          });
          entry.worker = worker;
          if (targetState === 'PAUSED' || isPausedEntry(entry)) worker.pause();
          this.observeRun(entry, generation, worker.run());
        } catch (error) {
          await transformations?.close().catch((closeError: unknown) => {
            throw new AggregateError([error, closeError], 'Could not start sink worker');
          });
          throw error;
        }
      }
    } catch (error) {
      if (entry.generation === generation) {
        entry.state = 'FAILED';
        entry.error = error;
        this.publishConnectorStatus(entry, 'FAILED', error);
      }
      throw error;
    }
  }

  private async stopEntry(entry: ConnectorEntry, targetState: 'PAUSED' | 'STOPPED'): Promise<void> {
    if (targetState === 'STOPPED') this.clearConfigReloadTimers(entry);
    if (entry.state === targetState && entry.worker === undefined) {
      entry.assignedTaskIds = Object.freeze([]);
      return;
    }
    entry.reconfigurationRequestGeneration = undefined;
    const worker = entry.worker;
    entry.generation++;
    entry.state = 'STOPPING';
    entry.worker = undefined;
    try {
      await worker?.stop();
      entry.state = targetState;
      entry.error = undefined;
      entry.taskStates.clear();
      for (const taskId of entry.assignedTaskIds) {
        const change = { taskId, state: 'STOPPED' as const };
        entry.taskStates.set(taskId, change);
        this.publishTaskStatus(entry, change);
      }
      entry.assignedTaskIds = Object.freeze([]);
      this.publishConnectorStatus(entry);
    } catch (error) {
      entry.state = 'FAILED';
      entry.error = error;
      this.publishConnectorStatus(entry, 'FAILED', error);
      throw error;
    }
  }

  private async updateEntryConfig(
    entry: ConnectorEntry,
    config: ConnectorConfig,
    persist = true,
    desiredState = entry.targetState,
  ): Promise<void> {
    const nextConfig = freezeConfig(config);
    const nextClass = getConnectorClass(nextConfig);
    const nextPlugin = this.registry.create(nextClass, nextConfig);
    await validateConnectorConfig(nextPlugin.connector, await this.configProviderTransformer.transform(nextConfig));
    const shouldRestart = desiredState === 'STARTED';
    const shouldStayPaused = desiredState === 'PAUSED';
    await this.stopEntry(entry, 'STOPPED');
    if (persist) {
      await this.configBackingStore?.putConnectorConfig(entry.name, nextConfig, desiredState);
    }
    if (entry.type === 'source' && (entry.type !== nextPlugin.descriptor.kind || entry.connectorClass !== nextClass)) {
      await entry.offsets?.close();
      entry.offsets = undefined;
    }
    entry.connectorClass = nextClass;
    entry.version = nextPlugin.descriptor.version ?? nextPlugin.connector.version();
    entry.type = nextPlugin.descriptor.kind;
    entry.config = nextConfig;
    entry.definition = getConfigDefinition(nextPlugin);
    entry.preparedPlugin = nextPlugin;
    entry.error = undefined;
    if (shouldRestart) await this.startEntry(entry);
    else if (shouldStayPaused) await this.startEntry(entry, 'PAUSED');
  }

  private async ensureOffsetStore(entry: ConnectorEntry, config?: ConnectorConfig): Promise<SourceOffsetStore> {
    if (entry.offsets !== undefined) return entry.offsets;
    const runtimeConfig = config ?? await this.configProviderTransformer.transform(entry.config);
    entry.offsets = await this.createSourceOffsetStore(entry.name, runtimeConfig);
    return entry.offsets;
  }

  private observeRun(entry: ConnectorEntry, generation: number, operation: Promise<void>): void {
    void operation.then(
      () => this.finishRun(entry, generation, 'STOPPED'),
      (error: unknown) => this.finishRun(entry, generation, 'FAILED', error),
    );
  }

  private finishRun(entry: ConnectorEntry, generation: number, state: 'FAILED' | 'STOPPED', error?: unknown): void {
    if (entry.generation !== generation || entry.worker === undefined) return;
    entry.state = state;
    entry.error = error;
    entry.worker = undefined;
    if (state === 'STOPPED') {
      for (const [taskId] of entry.taskStates) {
        const change = { taskId, state: 'STOPPED' as const };
        entry.taskStates.set(taskId, change);
        this.publishTaskStatus(entry, change);
      }
    }
    this.publishConnectorStatus(entry, state === 'FAILED' ? 'FAILED' : 'STOPPED', error);
  }

  private async onTasksStarted(entry: ConnectorEntry, generation: number, configs: readonly ConnectorConfig[]): Promise<void> {
    if (!this.isCurrent(entry, generation)) return;
    entry.taskConfigs = Object.freeze(configs.map((config) => restoreConfigReferences(config, entry.config)));
    entry.assignedTaskIds = this.ownedTaskIds(entry.name, entry.taskConfigs);
    entry.taskStates.clear();
    const taskState: WorkerTaskState = entry.state === 'PAUSED' || entry.pauseOnStart ? 'PAUSED' : 'RUNNING';
    for (const [taskId] of entry.taskConfigs.entries()) {
      if (this.ownsTask(entry.name, taskId)) entry.taskStates.set(taskId, { taskId, state: taskState });
    }
    if (entry.state !== 'PAUSED') entry.state = entry.pauseOnStart ? 'PAUSED' : 'RUNNING';
    entry.pauseOnStart = false;
    await this.configBackingStore?.putTaskConfigs(entry.name, entry.taskConfigs);
    const reconfigurationRequestId = this.configBackingStore?.getPendingTaskReconfiguration(entry.name);
    if (reconfigurationRequestId !== null && reconfigurationRequestId !== undefined) {
      await this.configBackingStore?.acknowledgeTaskReconfiguration(entry.name, reconfigurationRequestId);
    }
    this.publishConnectorStatus(entry);
    if (entry.reconfigurationRequestGeneration === generation) this.scheduleTaskReconfiguration(entry, generation);
  }

  private onTaskStateChange(entry: ConnectorEntry, generation: number, change: WorkerTaskStateChange): void {
    if (!this.isCurrent(entry, generation)) return;
    if (this.workerGroup !== undefined && !this.ownsTask(entry.name, change.taskId)) return;
    entry.taskStates.set(change.taskId, change);
    if (this.workerGroup !== undefined && !this.ownsConnector(entry.name)) {
      if (change.state === 'FAILED') entry.state = 'FAILED';
      else if (change.state === 'PAUSED') entry.state = 'PAUSED';
      else if (change.state === 'RUNNING' && entry.state !== 'PAUSED') entry.state = 'RUNNING';
    }
    this.publishTaskStatus(entry, change);
  }

  private publishConnectorStatus(
    entry: ConnectorEntry,
    state: ConnectStatusState = connectStatusForRuntime(entry.state),
    error?: unknown,
  ): void {
    if (this.statusBackingStore === undefined) return;
    if (this.workerGroup !== undefined && !this.ownsConnector(entry.name)) return;
    const trace = error === undefined ? undefined : this.errorMessage(error, entry);
    const groupGeneration = this.workerGroup?.currentAssignment.generation;
    void this.statusBackingStore.putConnectorStatus({
      connector: entry.name,
      state,
      workerId: this.workerIdentity,
      generation: groupGeneration ?? entry.generation,
      version: entry.version,
      ...(trace === undefined ? {} : { trace }),
    }, groupGeneration !== undefined).catch((failure: unknown) => {
      this.reconciliationError = failure;
    });
  }

  private publishTaskStatus(entry: ConnectorEntry, change: WorkerTaskStateChange): void {
    if (this.statusBackingStore === undefined) return;
    if (this.configBackingStore?.getConnector(entry.name) === null) return;
    if (this.workerGroup !== undefined && !this.ownsTask(entry.name, change.taskId)) return;
    const trace = change.error === undefined ? undefined : this.errorMessage(change.error, entry);
    const groupGeneration = this.workerGroup?.currentAssignment.generation;
    void this.statusBackingStore.putTaskStatus({
      connector: entry.name,
      taskId: change.taskId,
      state: taskStatusForWorkerState(change.state),
      workerId: this.workerIdentity,
      generation: groupGeneration ?? entry.generation,
      version: entry.version,
      ...(trace === undefined ? {} : { trace }),
    }, groupGeneration !== undefined).catch((failure: unknown) => {
      this.reconciliationError = failure;
    });
  }

  private onTopicsUsed(entry: ConnectorEntry, generation: number, topics: readonly string[], taskId: number): void {
    if (!this.isCurrent(entry, generation)) return;
    if (this.workerGroup !== undefined && !this.ownsTask(entry.name, taskId)) return;
    for (const topic of topics) {
      entry.topics.add(topic);
      void this.statusBackingStore?.putTopicStatus({
        topic,
        connector: entry.name,
        task: taskId,
        discoverTimestamp: Date.now(),
      }).catch((error: unknown) => {
        this.reconciliationError = error;
      });
    }
  }

  private scheduleConfigReloads(
    entry: ConnectorEntry,
    generation: number,
    ttls: ReadonlyMap<string, number>,
  ): void {
    if (!this.isCurrent(entry, generation)) return;
    for (const [path, ttl] of ttls) this.scheduleConfigReload(entry, generation, path, ttl);
  }

  private scheduleConfigReload(entry: ConnectorEntry, generation: number, path: string, ttl: number): void {
    const previous = entry.configReloadTimers.get(path);
    if (previous !== undefined) clearTimeout(previous);
    const scheduleSegment = (remaining: number): void => {
      const delay = Math.min(remaining, MAX_TIMER_DELAY_MS);
      const timer = setTimeout(() => {
        if (remaining > delay) {
          scheduleSegment(remaining - delay);
          return;
        }
        entry.configReloadTimers.delete(path);
        void entry.mutex.run(async () => {
          if (!this.isCurrent(entry, generation) ||
            (entry.state !== 'RUNNING' && entry.state !== 'PAUSED')) return;
          const targetState = entry.state;
          await this.stopEntry(entry, 'STOPPED');
          await this.startEntry(entry, targetState);
        }).catch((error: unknown) => {
          if (this.connectors.get(entry.name) === entry && entry.generation === generation) {
            entry.state = 'FAILED';
            entry.error = error;
            this.publishConnectorStatus(entry, 'FAILED', error);
          }
        });
      }, delay);
      entry.configReloadTimers.set(path, timer);
    };
    scheduleSegment(ttl);
  }

  private clearConfigReloadTimers(entry: ConnectorEntry): void {
    for (const timer of entry.configReloadTimers.values()) clearTimeout(timer);
    entry.configReloadTimers.clear();
  }

  private requestTaskReconfiguration(entry: ConnectorEntry, generation: number): void {
    if (!this.isCurrent(entry, generation)) return;
    if (this.workerGroup !== undefined && !this.ownsConnector(entry.name)) {
      void this.configBackingStore?.requestTaskReconfiguration(entry.name).catch((error: unknown) => {
        this.reconciliationError = error;
      });
      this.onTaskReconfiguration?.(entry.name);
      return;
    }
    entry.reconfigurationRequestGeneration = generation;
    if (entry.state === 'RUNNING' || entry.state === 'PAUSED') {
      this.scheduleTaskReconfiguration(entry, generation);
    }
    this.onTaskReconfiguration?.(entry.name);
  }

  private scheduleTaskReconfiguration(entry: ConnectorEntry, generation: number): void {
    if (entry.reconfigurationScheduledGeneration === generation) return;
    entry.reconfigurationScheduledGeneration = generation;
    queueMicrotask(() => {
      void entry.mutex.run(async () => {
        if (entry.reconfigurationScheduledGeneration === generation) {
          entry.reconfigurationScheduledGeneration = undefined;
        }
        if (entry.reconfigurationRequestGeneration !== generation) return;
        if (!this.isCurrent(entry, generation)) {
          entry.reconfigurationRequestGeneration = undefined;
          return;
        }
        if (entry.state === 'STARTING') return;
        if (entry.state !== 'RUNNING' && entry.state !== 'PAUSED') {
          entry.reconfigurationRequestGeneration = undefined;
          return;
        }

        const targetState = entry.state;
        entry.reconfigurationRequestGeneration = undefined;
        await this.stopEntry(entry, 'STOPPED');
        await this.startEntry(entry, targetState);
      }).catch((error: unknown) => {
        if (this.connectors.get(entry.name) === entry && entry.state !== 'FAILED') {
          entry.state = 'FAILED';
          entry.error = error;
        }
      });
    });
  }

  private isCurrent(entry: ConnectorEntry, generation: number): boolean {
    return this.connectors.get(entry.name) === entry && entry.generation === generation && entry.state !== 'STOPPING';
  }

  private requireEntry(name: string): ConnectorEntry {
    const entry = this.connectors.get(name);
    if (entry === undefined) throw new ConnectNotFoundError(`Connector ${name} does not exist`);
    return entry;
  }

  private assertOpen(): void {
    if (this.closing) throw new ConnectDataError('Connect worker is closed');
  }

  private errorMessage(error: unknown, entry: ConnectorEntry): string {
    const message = error instanceof Error ? error.message : String(error);
    let safeMessage = message;
    for (const field of entry.definition?.all() ?? []) {
      if (!field.sensitive && field.type !== 'password' && !isSensitiveConfigName(field.name)) continue;
      for (const secret of [entry.config[field.name], entry.resolvedConfig?.[field.name]]) {
        if (secret !== undefined && secret.length > 0) safeMessage = safeMessage.replaceAll(secret, '[hidden]');
      }
    }
    return safeMessage;
  }
}

class AsyncMutex {
  private pending = Promise.resolve();

  run<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.pending.then(operation);
    this.pending = result.then(() => undefined, () => undefined);
    return result;
  }
}

function validateConnectorName(value: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError('Connector name must be a non-empty string');
  return value;
}

function getConnectorClass(config: ConnectorConfig): string {
  const connectorClass = config[CONNECTOR_CLASS_CONFIG];
  if (connectorClass === undefined || connectorClass.trim().length === 0) {
    throw new ConnectDataError(`Connector configuration requires ${CONNECTOR_CLASS_CONFIG}`);
  }
  return connectorClass;
}

function parseMaxTasks(value: string | undefined): number {
  if (value === undefined) return 1;
  if (!/^\d+$/.test(value.trim())) throw new ConnectDataError(`${TASKS_MAX_CONFIG} must be a positive integer`);
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) throw new ConnectDataError(`${TASKS_MAX_CONFIG} must be a positive integer`);
  return parsed;
}

function configReloadAction(config: ConnectorConfig): 'none' | 'restart' {
  const action = config['config.action.reload']?.trim().toLowerCase() ??
    config['config.reload.action']?.trim().toLowerCase() ?? 'restart';
  if (action !== 'none' && action !== 'restart') {
    throw new ConnectDataError('config.action.reload must be restart or none');
  }
  return action;
}

function initialStateForTarget(state: ConnectTargetState): InitialConnectorState {
  return state === 'STARTED' ? 'RUNNING' : state;
}

function targetStateForInitial(state: InitialConnectorState): ConnectTargetState {
  return state === 'RUNNING' ? 'STARTED' : state;
}

function initialRuntimeStateForTarget(state: ConnectTargetState): ConnectorRuntimeState {
  if (state === 'STOPPED') return 'STOPPED';
  if (state === 'PAUSED') return 'PAUSED';
  return 'STARTING';
}

function runtimeStateForConnectStatus(state: ConnectStatusState): ConnectorRuntimeState {
  if (state === 'RUNNING' || state === 'PAUSED' || state === 'STOPPED' || state === 'FAILED') return state;
  return state === 'DESTROYED' ? 'STOPPED' : 'STARTING';
}

function connectStatusForRuntime(state: ConnectorRuntimeState): ConnectStatusState {
  if (state === 'RUNNING' || state === 'PAUSED' || state === 'STOPPED' || state === 'FAILED') return state;
  if (state === 'STARTING' || state === 'STOPPING') return 'RESTARTING';
  return 'UNASSIGNED';
}

function taskStateForConnectStatus(state: ConnectStatusState): WorkerTaskState {
  if (state === 'RUNNING' || state === 'PAUSED' || state === 'STOPPED' || state === 'FAILED') return state;
  return 'STARTING';
}

function taskStatusForWorkerState(state: WorkerTaskState): ConnectStatusState {
  if (state === 'RUNNING' || state === 'PAUSED' || state === 'FAILED' || state === 'STOPPED') return state;
  return 'UNASSIGNED';
}

function isPausedEntry(entry: ConnectorEntry): boolean {
  return entry.state === 'PAUSED';
}

async function applyOffsetChanges(store: SourceOffsetStore, changes: readonly SourceOffsetChange[]): Promise<void> {
  const committed = changes.filter((change): change is SourceOffsetEntry => change.offset !== null);
  if (committed.length === changes.length) {
    await store.commitBatch(committed);
    return;
  }
  const changed = new Set(changes.map(({ partition }) => canonicalSourcePartition(partition)));
  const kept = (await store.getOffsets()).filter(({ partition }) => !changed.has(canonicalSourcePartition(partition)));
  await store.replaceOffsets([...kept, ...committed]);
}

/** Puts provider references back into generated task configs, so resolved secrets are neither stored nor shown. */
function restoreConfigReferences(config: ConnectorConfig, connectorConfig: ConnectorConfig): ConnectorConfig {
  const restored: Record<string, string> = { ...config };
  for (const [name, value] of Object.entries(connectorConfig)) {
    if (restored[name] !== undefined && /\$\{[^{}]*\}/.test(value)) restored[name] = value;
  }
  return freezeConfig(restored);
}

function freezeConfig(config: ConnectorConfig): ConnectorConfig {
  return Object.freeze({ ...config });
}

function formatConfigValue(value: unknown): string {
  return Array.isArray(value) ? value.map(String).join(',') : String(value);
}

function configsEqual(left: ConnectorConfig, right: ConnectorConfig): boolean {
  const leftKeys = Object.keys(left);
  const rightKeys = Object.keys(right);
  return leftKeys.length === rightKeys.length && leftKeys.every((key) => left[key] === right[key]);
}

function taskConfigsEqual(left: readonly ConnectorConfig[], right: readonly ConnectorConfig[]): boolean {
  return left.length === right.length && left.every((config, index) => {
    const other = right[index];
    return other !== undefined && configsEqual(config, other);
  });
}

function numberListsEqual(left: readonly number[], right: readonly number[]): boolean {
  return left.length === right.length && left.every((value, index) => value === right[index]);
}

function getConfigDefinition(plugin: ConnectorPluginInstance): ConfigDefinition | undefined {
  return plugin.connector.configDefinition?.();
}

function redactConfig(config: ConnectorConfig, definition: ConfigDefinition | undefined): ConnectorConfig {
  const redacted: Record<string, string> = { ...config };
  for (const name of Object.keys(redacted)) {
    const field = definition?.field(name);
    if (isSensitiveConfigName(name) || field?.sensitive || field?.type === 'password') redacted[name] = '[hidden]';
  }
  return Object.freeze(redacted);
}

function restoreRedactedConfig(
  config: ConnectorConfig,
  previous: ConnectorConfig,
  definition: ConfigDefinition | undefined,
): ConnectorConfig {
  const restored: Record<string, string> = { ...config };
  for (const [name, value] of Object.entries(restored)) {
    const field = definition?.field(name);
    if (value !== '[hidden]' || (!isSensitiveConfigName(name) && !field?.sensitive && field?.type !== 'password')) continue;
    if (config[CONNECTOR_CLASS_CONFIG] !== previous[CONNECTOR_CLASS_CONFIG] || previous[name] === undefined) {
      throw new ConnectDataError(`Provide a value for sensitive configuration ${name}`);
    }
    restored[name] = previous[name];
  }
  return freezeConfig(restored);
}
