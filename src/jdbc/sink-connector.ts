import { ConfigValidationError, type ConfigDefinition } from '../config/configuration.js';
import { ConnectDataError } from '../connect/data.js';
import type {
  ConnectorConfig,
  ConnectorConfigError,
  ConnectorContext,
  SinkConnector,
  SinkTask,
  SinkTaskContext,
} from '../connect/index.js';
import type { SinkRecord } from '../connect/sink-record.js';
import { createBuiltInJdbcProviders, selectJdbcProvider } from './client.js';
import {
  deleteParameters,
  parametersForChange,
  sqlForChange,
  type JdbcSinkClient,
  type JdbcSinkClientProvider,
} from './dialect.js';
import { jdbcSinkConfigDefinition, normalizeJdbcSinkOptions, type NormalizedJdbcSinkOptions } from './config.js';
import { resolveJdbcSinkChange } from './records.js';

export interface JdbcSinkConnectorConstructionOptions {
  readonly providers?: readonly JdbcSinkClientProvider[];
}

interface StartedJdbcSinkConnector {
  readonly config: ConnectorConfig;
  readonly normalized: NormalizedJdbcSinkOptions;
  readonly provider: JdbcSinkClientProvider;
}

export class JdbcSinkConnector implements SinkConnector {
  private readonly configuredProviders: readonly JdbcSinkClientProvider[] | null;
  private started: StartedJdbcSinkConnector | null = null;
  private stopped = false;

  constructor(options: JdbcSinkConnectorConstructionOptions = {}) {
    this.configuredProviders = options.providers === undefined ? null : Object.freeze([...options.providers]);
    if (this.configuredProviders !== null && this.configuredProviders.length === 0) {
      throw new ConnectDataError('The JDBC sink requires at least one target provider');
    }
  }

  version(): string {
    return '0.1.0';
  }

  configDefinition(): ConfigDefinition {
    return jdbcSinkConfigDefinition;
  }

  validate(config: ConnectorConfig): readonly ConnectorConfigError[] {
    try {
      const normalized = normalizeJdbcSinkOptions(config);
      selectJdbcProvider(normalized.connectionUrl, this.providersFor(normalized.quoteIdentifiers));
      return Object.freeze([]);
    } catch (error) {
      if (error instanceof ConfigValidationError) {
        return Object.freeze(error.errors.map((entry) => Object.freeze({
          name: entry.name,
          ...(entry.value === undefined ? {} : { value: String(entry.value) }),
          message: entry.message,
        })));
      }
      return Object.freeze([Object.freeze({
        name: 'connection.url',
        message: error instanceof Error ? error.message : String(error),
      })]);
    }
  }

  start(config: ConnectorConfig, _context: ConnectorContext): void {
    if (this.stopped) throw new ConnectDataError('JDBC sink connector is stopped');
    if (this.started !== null) throw new ConnectDataError('JDBC sink connector can only start once');
    const normalized = normalizeJdbcSinkOptions(config);
    const provider = selectJdbcProvider(normalized.connectionUrl, this.providersFor(normalized.quoteIdentifiers));
    this.started = Object.freeze({
      config: Object.freeze({ ...config }),
      normalized,
      provider,
    });
  }

  taskFactory(): { create(): SinkTask } {
    return {
      create: () => {
        const started = this.started;
        if (started === null) throw new ConnectDataError('JDBC sink connector has not started');
        return new JdbcSinkTask(started.normalized, started.provider);
      },
    };
  }

  taskConfigs(maxTasks: number): readonly ConnectorConfig[] {
    if (!Number.isSafeInteger(maxTasks) || maxTasks < 1) {
      throw new ConnectDataError('maxTasks must be a positive safe integer');
    }
    const config = this.started?.config;
    if (config === undefined) throw new ConnectDataError('JDBC sink connector has not started');
    return Object.freeze(Array.from({ length: maxTasks }, () => Object.freeze({ ...config })));
  }

  stop(): void {
    this.stopped = true;
    this.started = null;
  }

  private providersFor(quoteIdentifiers: boolean): readonly JdbcSinkClientProvider[] {
    return this.configuredProviders ?? createBuiltInJdbcProviders(quoteIdentifiers);
  }
}

class JdbcSinkTask implements SinkTask {
  private client: JdbcSinkClient | null = null;
  private readonly pendingRecords: SinkRecord[] = [];
  private inTransaction = false;
  private started = false;
  private stopped = false;

  constructor(
    private readonly options: NormalizedJdbcSinkOptions,
    private readonly provider: JdbcSinkClientProvider,
  ) {}

  async start(_config: ConnectorConfig, _context: SinkTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('JDBC sink task can only start once');
    if (this.stopped) throw new ConnectDataError('JDBC sink task is stopped');
    this.started = true;
    this.client = await this.provider.connect({
      connectionUrl: this.options.connectionUrl,
      ...(this.options.username === undefined ? {} : { username: this.options.username }),
      ...(this.options.password === undefined ? {} : { password: this.options.password }),
    });
  }

  async put(records: readonly SinkRecord[]): Promise<void> {
    const client = this.requireClient();
    this.pendingRecords.push(...records);
    try {
      while (this.pendingRecords.length >= this.options.batchSize) {
        await this.writeBatch(client, this.pendingRecords.slice(0, this.options.batchSize));
        this.pendingRecords.splice(0, this.options.batchSize);
      }
    } catch (error) {
      await this.rollback(client);
      throw error;
    }
  }

  async flush(): Promise<void> {
    if (this.pendingRecords.length === 0 && !this.inTransaction) return;
    const client = this.requireClient();
    try {
      if (this.pendingRecords.length > 0) {
        await this.writeBatch(client, this.pendingRecords);
        this.pendingRecords.length = 0;
      }
      if (this.inTransaction) {
        await client.commit();
        this.inTransaction = false;
      }
    } catch (error) {
      await this.rollback(client);
      throw error;
    }
  }

  async preCommit(offsets: Parameters<NonNullable<SinkTask['preCommit']>>[0]): Promise<typeof offsets> {
    await this.flush();
    return offsets;
  }

  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    const client = this.client;
    this.client = null;
    this.pendingRecords.length = 0;
    if (client === null) return;
    if (this.inTransaction) await client.rollback().catch(() => undefined);
    this.inTransaction = false;
    await client.close();
  }

  private async writeRecord(client: JdbcSinkClient, record: SinkRecord): Promise<void> {
    const change = resolveJdbcSinkChange(record, this.options);
    if (change.operation === 'ignore') return;
    if (change.operation === 'truncate') {
      if (this.options.truncateEnabled) await client.execute(
        this.provider.dialect.truncateStatement(change.table),
        [],
      );
      return;
    }
    if (change.operation === 'delete') {
      await client.execute(
        this.provider.dialect.deleteStatement(change.table, change.keyColumns),
        deleteParameters(change.keyColumns, change.keys),
      );
      return;
    }

    const columns = Object.freeze([...change.fields.keys()]);
    const statement = sqlForChange(
      this.provider.dialect,
      change.table,
      this.options.insertMode,
      columns,
      change.keyColumns,
    );
    if (statement === null) return;
    await client.execute(statement, parametersForChange(
      columns,
      change.fields,
      change.keyColumns,
      change.keys,
      this.options.insertMode,
    ));
  }

  private async writeBatch(client: JdbcSinkClient, records: readonly SinkRecord[]): Promise<void> {
    if (!this.inTransaction) {
      await client.begin();
      this.inTransaction = true;
    }
    for (const record of records) await this.writeRecord(client, record);
  }

  private async rollback(client: JdbcSinkClient): Promise<void> {
    if (this.inTransaction) await client.rollback().catch(() => undefined);
    this.inTransaction = false;
    this.pendingRecords.length = 0;
  }

  private requireClient(): JdbcSinkClient {
    if (!this.started) throw new ConnectDataError('JDBC sink task has not started');
    if (this.stopped) throw new ConnectDataError('JDBC sink task is stopped');
    if (this.client === null) throw new ConnectDataError('JDBC sink database connection is unavailable');
    return this.client;
  }
}
