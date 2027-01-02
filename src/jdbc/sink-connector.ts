/// <reference lib="esnext.disposable" preserve="true" />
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
  type JdbcChangeField,
  type JdbcSinkClient,
  type JdbcSinkClientProvider,
  type JdbcTableIdentifier,
  type JdbcTargetTable,
} from './dialect.js';
import { jdbcSinkConfigDefinition, normalizeJdbcSinkOptions, type NormalizedJdbcSinkOptions } from './config.js';
import { resolveJdbcSinkChange, type JdbcSinkChange } from './records.js';
import { DEBEZIUM_VERSION } from '../core/version.js';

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
    return DEBEZIUM_VERSION;
  }

  configDefinition(): ConfigDefinition {
    return jdbcSinkConfigDefinition;
  }

  validate(config: ConnectorConfig): readonly ConnectorConfigError[] {
    try {
      const normalized = normalizeJdbcSinkOptions(config);
      this.providerFor(normalized);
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
    const provider = this.providerFor(normalized);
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

  [Symbol.dispose](): void {
    this.stop();
  }

  private providerFor(options: NormalizedJdbcSinkOptions): JdbcSinkClientProvider {
    const provider = selectJdbcProvider(options.connectionUrl, this.providersFor(options.quoteIdentifiers));
    if (options.schemaEvolution === 'basic' && provider.dialect.columnDefinition === undefined) {
      throw new ConnectDataError(`schema.evolution=basic is not supported for ${provider.name} targets`);
    }
    return provider;
  }

  private providersFor(quoteIdentifiers: boolean): readonly JdbcSinkClientProvider[] {
    return this.configuredProviders ?? createBuiltInJdbcProviders(quoteIdentifiers);
  }
}

interface ResolvedTarget {
  readonly missing: boolean;
  readonly table: JdbcTableIdentifier;
  readonly fields: ReadonlyMap<string, JdbcChangeField>;
  readonly keys: ReadonlyMap<string, JdbcChangeField>;
}

class JdbcSinkTask implements SinkTask {
  private client: JdbcSinkClient | null = null;
  /** Records that no committed transaction contains yet. The first `written` of them are in the open transaction. */
  private readonly uncommitted: SinkRecord[] = [];
  private written = 0;
  private readonly tables = new Map<string, JdbcTargetTable>();
  private inTransaction = false;
  private started = false;
  private stopped = false;
  private failure: unknown;

  constructor(
    private readonly options: NormalizedJdbcSinkOptions,
    private readonly provider: JdbcSinkClientProvider,
  ) {}

  async start(_config: ConnectorConfig, _context: SinkTaskContext): Promise<void> {
    if (this.started) throw new ConnectDataError('JDBC sink task can only start once');
    if (this.stopped) throw new ConnectDataError('JDBC sink task is stopped');
    this.started = true;
    this.client = await this.connect();
  }

  async put(records: readonly SinkRecord[]): Promise<void> {
    this.requireRunning();
    for (const record of records) this.uncommitted.push(record);
    await this.withRetries(async () => {
      while (this.uncommitted.length - this.written >= this.options.batchSize) await this.writeBatch(this.options.batchSize);
    });
  }

  async flush(): Promise<void> {
    this.requireRunning();
    if (this.uncommitted.length === 0) return;
    await this.withRetries(async () => {
      await this.writeBatch(this.uncommitted.length - this.written);
      await this.commit(this.requireClient());
    });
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
    this.uncommitted.length = 0;
    this.written = 0;
    if (client === null) return;
    if (this.inTransaction) await client.rollback().catch(() => undefined);
    this.inTransaction = false;
    await client.close();
  }

  private async connect(): Promise<JdbcSinkClient> {
    const client = await this.provider.connect({
      connectionUrl: this.options.connectionUrl,
      ...(this.options.username === undefined ? {} : { username: this.options.username }),
      ...(this.options.password === undefined ? {} : { password: this.options.password }),
    });
    if (this.options.schemaEvolution === 'basic' && client.describeTable === undefined) {
      await client.close();
      throw new ConnectDataError('schema.evolution=basic requires a target client that can describe tables');
    }
    return client;
  }

  /** Repeats an operation from the last committed record after errors that can succeed on a new attempt. */
  private async withRetries(operation: () => Promise<void>): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      try {
        this.client ??= await this.connect();
        await operation();
        return;
      } catch (error) {
        const kind = this.provider.classifyError?.(error) ?? 'permanent';
        await this.rollback(kind === 'disconnected');
        if (kind === 'permanent' || attempt >= this.options.flushMaxRetries || this.stopped) {
          // The worker may still ask for a flush while it stops. It must not commit offsets of records that were not written.
          this.failure = error;
          throw error;
        }
      }
      await new Promise((resolve) => setTimeout(resolve, this.options.flushRetryDelayMs));
      if (this.stopped) throw new ConnectDataError('JDBC sink task stopped while it was retrying a write');
    }
  }

  private async writeBatch(size: number): Promise<void> {
    const client = this.requireClient();
    for (const end = this.written + size; this.written < end;) {
      const change = resolveJdbcSinkChange(this.uncommitted[this.written]!, this.options);
      if (change.operation !== 'ignore' && (change.operation !== 'truncate' || this.options.truncateEnabled)) {
        const remaining = end - this.written;
        const target = await this.resolveTarget(client, change);
        // Schema evolution can commit the open transaction, which restarts the count of written records.
        if (this.written + remaining !== end) return this.writeBatch(remaining);
        // With schema evolution, a table that no write has created yet has nothing to delete.
        if (change.operation === 'write' || !target.missing || this.options.schemaEvolution === 'none') {
          await this.begin(client);
          await this.writeChange(client, change, target);
        }
      }
      this.written++;
    }
  }

  private async writeChange(client: JdbcSinkClient, change: JdbcSinkChange, target: ResolvedTarget): Promise<void> {
    const dialect = this.provider.dialect;
    const keyColumns = Object.freeze([...target.keys.keys()]);
    if (change.operation === 'truncate') {
      await client.execute(dialect.truncateStatement(target.table), []);
      return;
    }
    if (change.operation === 'delete') {
      await client.execute(dialect.deleteStatement(target.table, keyColumns), deleteParameters(keyColumns, target.keys));
      return;
    }
    const columns = Object.freeze([...target.fields.keys()]);
    const statement = sqlForChange(dialect, target.table, this.options.insertMode, columns, keyColumns);
    if (statement === null) return;
    await client.execute(statement, parametersForChange(columns, target.fields, keyColumns, target.keys, this.options.insertMode));
  }

  /** Finds the target table and columns for a change and converts its values to the column types. */
  private async resolveTarget(client: JdbcSinkClient, change: JdbcSinkChange): Promise<ResolvedTarget> {
    const needed = change.operation === 'write' ? change.fields : change.keys;
    let target = this.tables.get(change.table.name) ?? null;
    const missingFields = (): readonly JdbcChangeField[] =>
      [...needed.values()].filter((field) => target === null || this.targetColumn(target, field.name) === undefined);
    if (client.describeTable !== undefined && (target === null || missingFields().length > 0)) {
      target = await client.describeTable(change.table, this.options.quoteIdentifiers);
      if (this.options.schemaEvolution === 'basic' && change.operation === 'write' &&
        (target === null || missingFields().length > 0)) {
        await this.evolveSchema(client, change, target, missingFields());
        target = await client.describeTable(change.table, this.options.quoteIdentifiers);
      }
      if (target !== null) this.tables.set(change.table.name, target);
    }
    return {
      missing: target === null,
      table: target?.table ?? change.table,
      fields: this.bindFields(needed, target),
      keys: this.bindFields(change.keys, target),
    };
  }

  private bindFields(fields: ReadonlyMap<string, JdbcChangeField>, target: JdbcTargetTable | null): ReadonlyMap<string, JdbcChangeField> {
    const bound = new Map<string, JdbcChangeField>();
    for (const field of fields.values()) {
      const column = target === null ? undefined : this.targetColumn(target, field.name);
      const name = column?.name ?? field.name;
      if (bound.has(name)) throw new ConnectDataError(`More than one record field maps to column ${name}`);
      const value = this.provider.dialect.bindValue === undefined
        ? field.value
        : this.provider.dialect.bindValue(field, column, this.options.timeZone);
      bound.set(name, { name, schema: field.schema, value });
    }
    return bound;
  }

  private targetColumn(target: JdbcTargetTable, fieldName: string) {
    return target.columns.get(fieldName) ?? target.columns.get(this.foldName(fieldName));
  }

  private foldName(name: string): string {
    return this.options.quoteIdentifiers ? name : this.provider.dialect.foldIdentifier?.(name) ?? name;
  }

  private async evolveSchema(
    client: JdbcSinkClient,
    change: JdbcSinkChange,
    target: JdbcTargetTable | null,
    missing: readonly JdbcChangeField[],
  ): Promise<void> {
    const dialect = this.provider.dialect;
    if (dialect.transactionalDdl === true) await this.begin(client);
    // The database commits implicitly before DDL, so make the records written so far part of a normal commit.
    else if (this.inTransaction) await this.commit(client);
    const definitions = missing.map((field) => dialect.columnDefinition!(
      { ...field, name: this.foldName(field.name) },
      { isKey: change.keys.has(field.name), isNewTable: target === null },
    ));
    await client.execute(target === null
      ? dialect.createTableStatement!(
        { name: this.foldName(change.table.name) },
        definitions,
        change.keyColumns.map((column) => this.foldName(column)),
      )
      : dialect.addColumnsStatement!(target.table, definitions), []);
  }

  private async begin(client: JdbcSinkClient): Promise<void> {
    if (this.inTransaction) return;
    await client.begin();
    this.inTransaction = true;
  }

  private async commit(client: JdbcSinkClient): Promise<void> {
    if (this.inTransaction) await client.commit();
    this.inTransaction = false;
    this.uncommitted.splice(0, this.written);
    this.written = 0;
  }

  private async rollback(disconnected: boolean): Promise<void> {
    const client = this.client;
    this.written = 0;
    this.tables.clear();
    let usable = !disconnected;
    if (client !== null && this.inTransaction && usable) {
      await client.rollback().catch(() => { usable = false; });
    }
    this.inTransaction = false;
    if (client === null || usable) return;
    this.client = null;
    await client.close().catch(() => undefined);
  }

  private requireRunning(): void {
    if (!this.started) throw new ConnectDataError('JDBC sink task has not started');
    if (this.stopped) throw new ConnectDataError('JDBC sink task is stopped');
    if (this.failure !== undefined) throw this.failure;
  }

  private requireClient(): JdbcSinkClient {
    if (this.client === null) throw new ConnectDataError('JDBC sink database connection is unavailable');
    return this.client;
  }
}
