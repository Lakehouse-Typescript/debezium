/// <reference lib="esnext.disposable" preserve="true" />
import type { ConnectorConfig } from './connector.js';
import { ConnectDataError } from './data.js';
import {
  createRedisOffsetStoreClient,
  redisConnectionOptionsFromConfig,
  validateRedisSourceOffsetStoreOptions,
  type RedisSchemaHistoryClient,
  type RedisSourceOffsetStoreOptions,
} from './redis-source-offset-store.js';
import {
  parseSchemaHistoryRecordValue,
  type SchemaHistoryRecord,
  type SchemaHistoryStore,
} from './schema-history.js';

const DEFAULT_KEY = 'metadata:debezium:schema_history';
const DEFAULT_RETRY_INITIAL_DELAY_MS = 300;
const DEFAULT_RETRY_MAX_DELAY_MS = 10_000;
const DEFAULT_RETRY_MAX_ATTEMPTS = 10;

export interface RedisSchemaHistoryStoreOptions extends Omit<
  RedisSourceOffsetStoreOptions,
  'connectorName' | 'key' | 'client'
> {
  readonly key?: string;
  readonly client?: RedisSchemaHistoryClient;
}

/** Persists Debezium schema history records in a Redis Stream. */
export class RedisSchemaHistoryStore implements SchemaHistoryStore {
  readonly key: string;
  private readonly client: RedisSchemaHistoryClient;
  private readonly retryInitialDelayMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly retryMaxAttempts: number;
  private readonly waitEnabled: boolean;
  private readonly waitTimeoutMs: number;
  private readonly waitRetryEnabled: boolean;
  private readonly waitRetryDelayMs: number;
  private readonly onWarning: ((message: string) => void) | undefined;
  private records: SchemaHistoryRecord[] | null = null;
  private loadOperation: Promise<readonly SchemaHistoryRecord[]> | null = null;
  private writes: Promise<void> = Promise.resolve();
  private closeOperation: Promise<void> | null = null;
  private closed = false;

  constructor(options: RedisSchemaHistoryStoreOptions) {
    if (typeof options !== 'object' || options === null || Array.isArray(options)) {
      throw new ConnectDataError('Redis schema history options must be an object');
    }
    this.key = options.key ?? DEFAULT_KEY;
    if (typeof this.key !== 'string' || this.key.trim().length === 0) {
      throw new ConnectDataError('Redis schema history key must be a non-empty string');
    }
    const clientOptions: RedisSourceOffsetStoreOptions = {
      ...options,
      clientName: 'debezium:schema_history',
      connectorName: 'debezium:schema_history',
      key: this.key,
    };
    validateRedisSourceOffsetStoreOptions(clientOptions);
    this.client = options.client ?? createRedisOffsetStoreClient(clientOptions);
    this.retryInitialDelayMs = options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS;
    this.retryMaxDelayMs = options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS;
    this.retryMaxAttempts = options.retryMaxAttempts ?? DEFAULT_RETRY_MAX_ATTEMPTS;
    this.waitEnabled = (options.waitEnabled ?? false) && !(options.clusterEnabled ?? false);
    this.waitTimeoutMs = options.waitTimeoutMs ?? 1_000;
    this.waitRetryEnabled = options.waitRetryEnabled ?? false;
    this.waitRetryDelayMs = options.waitRetryDelayMs ?? 1_000;
    this.onWarning = options.onWarning;
  }

  static fromConfig(config: ConnectorConfig): RedisSchemaHistoryStore {
    const prefix = 'schema.history.internal.redis.';
    const key = config[prefix + 'key'];
    return new RedisSchemaHistoryStore({
      ...redisConnectionOptionsFromConfig(config, prefix),
      ...(key === undefined || key.length === 0 ? {} : { key }),
    });
  }

  load(): Promise<readonly SchemaHistoryRecord[]> {
    this.assertOpen();
    if (this.records !== null) return Promise.resolve(Object.freeze([...this.records]));
    if (this.loadOperation !== null) return this.loadOperation;
    this.loadOperation = this.initialize();
    return this.loadOperation;
  }

  async append(record: SchemaHistoryRecord): Promise<void> {
    await this.load();
    this.assertOpen();
    const value = JSON.stringify(record);
    if (value === undefined) throw new ConnectDataError('Schema history record cannot be serialized as JSON');
    const operation = this.writes.then(async () => {
      await this.writeWithRetry(() => this.client.xAdd(this.key, '*', { schema: value }));
      this.records!.push(record);
    });
    this.writes = operation.then(() => undefined, () => undefined);
    await operation;
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closed = true;
    this.closeOperation = (async () => {
      await this.loadOperation?.then(() => undefined, () => undefined);
      await this.writes;
      this.client.destroy();
    })();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async initialize(): Promise<readonly SchemaHistoryRecord[]> {
    try {
      await this.client.connect();
    } catch (error) {
      throw new ConnectDataError('Could not connect to Redis schema history store', { cause: error });
    }
    const entries = await this.readWithRetry();
    const records = entries.map((entry, index) => {
      const value = entry.message.schema;
      if (typeof value !== 'string') {
        throw new ConnectDataError(`Redis schema history entry ${entry.id} does not contain a schema field`);
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(value);
      } catch (error) {
        throw new ConnectDataError(`Redis schema history entry ${entry.id} contains invalid JSON`, { cause: error });
      }
      return parseSchemaHistoryRecordValue(parsed, `Redis stream entry ${index + 1}`);
    });
    this.records = records;
    return Object.freeze([...records]);
  }

  private async readWithRetry(): Promise<Exclude<Awaited<ReturnType<RedisSchemaHistoryClient['xRange']>>, null>> {
    let lastError: unknown;
    for (let attempt = 1; attempt <= this.retryMaxAttempts; attempt += 1) {
      try {
        return (await this.client.xRange(this.key, '-', '+')) ?? [];
      } catch (error) {
        lastError = error;
        if (attempt < this.retryMaxAttempts) await delay(this.retryDelay(attempt));
      }
    }
    throw new ConnectDataError(`Could not read schema history from Redis stream ${this.key}`, { cause: lastError });
  }

  private async writeWithRetry(write: () => Promise<unknown>): Promise<void> {
    let failures = 0;
    while (true) {
      try {
        await write();
      } catch (error) {
        failures += 1;
        if (failures >= this.retryMaxAttempts) {
          throw new ConnectDataError(`Could not write schema history to Redis stream ${this.key}`, { cause: error });
        }
        await delay(this.retryDelay(failures));
        continue;
      }

      if (!this.waitEnabled) return;
      let replicas: number;
      try {
        replicas = await this.client.waitForReplica(this.waitTimeoutMs);
      } catch (error) {
        failures += 1;
        if (failures >= this.retryMaxAttempts) {
          throw new ConnectDataError(`Could not confirm Redis schema history replicas for stream ${this.key}`, { cause: error });
        }
        if (!this.waitRetryEnabled) {
          this.onWarning?.(`Redis did not confirm a replica for schema history stream ${this.key}`);
          return;
        }
        await delay(this.waitRetryDelayMs);
        continue;
      }
      if (replicas >= 1) return;
      if (!this.waitRetryEnabled) {
        this.onWarning?.(`Redis did not confirm a replica for schema history stream ${this.key}`);
        return;
      }
      failures += 1;
      if (failures >= this.retryMaxAttempts) {
        throw new ConnectDataError(`Could not confirm Redis schema history replicas for stream ${this.key}`);
      }
      await delay(this.waitRetryDelayMs);
    }
  }

  private retryDelay(attempt: number): number {
    return Math.min(this.retryInitialDelayMs * 2 ** Math.min(attempt - 1, 30), this.retryMaxDelayMs);
  }

  private assertOpen(): void {
    if (this.closed) throw new ConnectDataError('Redis schema history store is closed');
  }
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
