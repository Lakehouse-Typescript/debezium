/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { ClientOptions } from '@elastic/elasticsearch';
import { ConfigValidationError } from '../config/configuration.js';
import { ConnectDataError } from '../connect/data.js';
import type {
  ConnectorConfig,
  ConnectorConfigError,
  ConnectorContext,
} from '../connect/connector.js';
import type { SinkConnector, SinkTask, SinkTaskContext, SinkTaskFactory } from '../connect/sink-connector.js';
import type { SinkRecord } from '../connect/sink-record.js';
import {
  elasticsearchConfigErrors,
  elasticsearchSinkConfigDefinition,
  normalizeElasticsearchOptions,
  type NormalizedElasticsearchOptions,
} from './config.js';
import {
  elasticsearchClientOptions,
  ElasticsearchDocumentWriter,
  type ElasticsearchBulkClient,
  type ElasticsearchClientFactory,
} from './client.js';
import { DEBEZIUM_VERSION } from '../core/version.js';

const optionalElasticElasticsearch = optionalDependency<typeof import('@elastic/elasticsearch')>('@elastic/elasticsearch');

export interface ElasticsearchSinkConnectorConstructionOptions {
  readonly createClient?: ElasticsearchClientFactory;
}

export class ElasticsearchSinkConnector implements SinkConnector {
  private readonly createClient: ElasticsearchClientFactory;
  private configured: Readonly<{ raw: ConnectorConfig; normalized: NormalizedElasticsearchOptions }> | null = null;
  private stopped = false;

  constructor(options: ElasticsearchSinkConnectorConstructionOptions = {}) {
    this.createClient = options.createClient ?? ((clientOptions) => createElasticsearchClientFromOptions(clientOptions));
  }

  version(): string {
    return DEBEZIUM_VERSION;
  }

  configDefinition() {
    return elasticsearchSinkConfigDefinition;
  }

  validate(config: ConnectorConfig): readonly ConnectorConfigError[] {
    try {
      normalizeElasticsearchOptions(asStringConfig(config));
      return Object.freeze([]);
    } catch (error) {
      return elasticsearchConfigErrors(error);
    }
  }

  start(config: ConnectorConfig, _context: ConnectorContext): void {
    if (this.stopped) throw new ConnectDataError('Elasticsearch sink connector is stopped');
    if (this.configured !== null) throw new ConnectDataError('Elasticsearch sink connector can only start once');
    try {
      this.configured = Object.freeze({
        raw: Object.freeze({ ...config }),
        normalized: normalizeElasticsearchOptions(asStringConfig(config)),
      });
    } catch (error) {
      if (error instanceof ConfigValidationError) throw error;
      const errors = elasticsearchConfigErrors(error);
      throw new ConnectDataError('Elasticsearch sink configuration is invalid: ' + errors.map((item) => item.name + ': ' + item.message).join('; '), { cause: error });
    }
  }

  taskFactory(): SinkTaskFactory {
    return {
      create: () => {
        const configured = this.configured;
        if (configured === null) throw new ConnectDataError('Elasticsearch sink connector has not started');
        return new ElasticsearchSinkTask(configured.normalized, this.createClient);
      },
    };
  }

  taskConfigs(maxTasks: number): readonly ConnectorConfig[] {
    if (!Number.isSafeInteger(maxTasks) || maxTasks < 1) throw new ConnectDataError('maxTasks must be a positive safe integer');
    if (this.configured === null) throw new ConnectDataError('Elasticsearch sink connector has not started');
    return Object.freeze(Array.from({ length: maxTasks }, () => Object.freeze({ ...this.configured!.raw })));
  }

  stop(): void {
    this.stopped = true;
    this.configured = null;
  }

  [Symbol.dispose](): void {
    this.stop();
  }
}

class ElasticsearchSinkTask implements SinkTask {
  private writer: ElasticsearchDocumentWriter | null = null;
  private readonly pending: SinkRecord[] = [];
  private started = false;
  private stopped = false;
  private failure: unknown;

  constructor(
    private readonly options: NormalizedElasticsearchOptions,
    private readonly createClient: ElasticsearchClientFactory,
  ) {}

  start(_config: ConnectorConfig, _context: SinkTaskContext): void {
    if (this.started) throw new ConnectDataError('Elasticsearch sink task can only start once');
    if (this.stopped) throw new ConnectDataError('Elasticsearch sink task is stopped');
    this.started = true;
    const clientOptions: ClientOptions = elasticsearchClientOptions(this.options);
    this.writer = new ElasticsearchDocumentWriter(this.createClient(clientOptions), this.options);
  }

  async put(records: readonly SinkRecord[]): Promise<void> {
    const writer = this.requireWriter();
    if (this.failure !== undefined) throw this.failure;
    try {
      for (const record of records) {
        this.pending.push(record);
        if (this.pending.length === this.options.batchSize) {
          await writer.writeBatch(this.pending);
          this.pending.length = 0;
        }
      }
    } catch (error) {
      this.failure = error;
      throw error;
    }
  }

  async flush(): Promise<void> {
    this.requireWriter();
    if (this.failure !== undefined) throw this.failure;
    if (this.pending.length === 0) return;
    try {
      await this.writer!.writeBatch(this.pending);
      this.pending.length = 0;
    } catch (error) {
      this.failure = error;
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
    const writer = this.writer;
    this.writer = null;
    this.pending.length = 0;
    if (writer !== null) await writer.close();
  }

  private requireWriter(): ElasticsearchDocumentWriter {
    if (!this.started) throw new ConnectDataError('Elasticsearch sink task has not started');
    if (this.stopped) throw new ConnectDataError('Elasticsearch sink task is stopped');
    if (this.writer === null) throw new ConnectDataError('Elasticsearch client is unavailable');
    return this.writer;
  }
}

function createElasticsearchClientFromOptions(options: ClientOptions): ElasticsearchBulkClient {
  return new optionalElasticElasticsearch.Client(options) as unknown as ElasticsearchBulkClient;
}

function asStringConfig(config: ConnectorConfig): Readonly<Record<string, string>> {
  return Object.freeze({ ...config });
}
