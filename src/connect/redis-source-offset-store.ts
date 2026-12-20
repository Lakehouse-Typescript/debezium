import { readFileSync } from 'node:fs';
import type { ConnectionOptions as TlsConnectionOptions } from 'node:tls';
import { optionalDependency } from '../core/optional-dependency.js';
import type { RedisClusterOptions, RedisClientOptions } from 'redis';
import type { JksResult } from 'jks-js';
import type { ConnectorConfig, SourcePartition } from './connector.js';
import { ConnectDataError } from './data.js';
import {
  canonicalSourcePartition,
  MemorySourceOffsetStore,
  type SourceOffsetStoreMutation,
} from './offset-store.js';
import { JsonConverter } from './converter.js';

const optionalRedis = optionalDependency<typeof import('redis')>('redis');

const javaKeyStore = optionalDependency<typeof import('jks-js')>('jks-js');
const DEFAULT_KEY = 'metadata:debezium:offsets';
const DEFAULT_RETRY_INITIAL_DELAY_MS = 300;
const DEFAULT_RETRY_MAX_DELAY_MS = 10_000;
const DEFAULT_RETRY_MAX_ATTEMPTS = 10;
const REPLACE_OFFSETS_SCRIPT = [
  'local fields = redis.call("HKEYS", KEYS[1])',
  'local namespace = ARGV[1]',
  'for _, field in ipairs(fields) do',
  '  local ok, key = pcall(cjson.decode, field)',
  '  if ok and type(key) == "table" and (key[1] == namespace or key.namespace == namespace) then',
  '    redis.call("HDEL", KEYS[1], field)',
  '  end',
  'end',
  'local count = tonumber(ARGV[2])',
  'local cursor = 3',
  'for i = 1, count do',
  '  redis.call("HSET", KEYS[1], ARGV[cursor], ARGV[cursor + 1])',
  '  cursor = cursor + 2',
  'end',
  'return count',
].join('\n');

export interface RedisSourceOffsetStoreClient {
  connect(): Promise<unknown>;
  hGetAll(key: string): Promise<Readonly<Record<string, string>>>;
  hSet(key: string, entries: Readonly<Record<string, string>>): Promise<unknown>;
  eval(script: string, options: { readonly keys: readonly string[]; readonly arguments: readonly string[] }): Promise<unknown>;
  waitForReplica(timeoutMs: number): Promise<number>;
  destroy(): void;
}

export interface RedisSchemaHistoryClient extends RedisSourceOffsetStoreClient {
  xAdd(key: string, id: '*', message: Readonly<Record<string, string>>): Promise<string>;
  xRange(key: string, start: '-', end: '+'): Promise<readonly Readonly<{
    id: string;
    message: Readonly<Record<string, string>>;
  }>[] | null>;
}

export interface RedisSourceOffsetStoreOptions {
  readonly address?: string;
  readonly clientName?: string;
  readonly connectorName: string;
  readonly key?: string;
  readonly database?: number;
  readonly username?: string;
  readonly password?: string;
  readonly sslEnabled?: boolean;
  readonly sslHostnameVerificationEnabled?: boolean;
  readonly sslTruststorePath?: string;
  readonly sslTruststorePassword?: string;
  readonly sslTruststoreType?: string;
  readonly sslKeystorePath?: string;
  readonly sslKeystorePassword?: string;
  readonly sslKeystoreType?: string;
  readonly clusterEnabled?: boolean;
  readonly connectionTimeoutMs?: number;
  readonly socketTimeoutMs?: number;
  readonly retryInitialDelayMs?: number;
  readonly retryMaxDelayMs?: number;
  readonly retryMaxAttempts?: number;
  readonly waitEnabled?: boolean;
  readonly waitTimeoutMs?: number;
  readonly waitRetryEnabled?: boolean;
  readonly waitRetryDelayMs?: number;
  readonly onError?: (error: Error) => void;
  readonly onWarning?: (message: string) => void;
  readonly client?: RedisSourceOffsetStoreClient;
}

/** Stores connector-scoped source offsets in a Redis hash. */
export class RedisSourceOffsetStore extends MemorySourceOffsetStore {
  private readonly client: RedisSourceOffsetStoreClient;
  private readonly key: string;
  private readonly connectorName: string;
  private readonly retryInitialDelayMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly retryMaxAttempts: number;
  private readonly waitEnabled: boolean;
  private readonly waitTimeoutMs: number;
  private readonly waitRetryEnabled: boolean;
  private readonly waitRetryDelayMs: number;
  private readonly onWarning: ((message: string) => void) | undefined;
  private readonly keyConverter = new JsonConverter({ schemasEnable: false });
  private readonly valueConverter = new JsonConverter({ schemasEnable: false });
  private ready = false;

  private constructor(options: RedisSourceOffsetStoreOptions) {
    super();
    validateRedisSourceOffsetStoreOptions(options);
    this.client = options.client ?? createRedisOffsetStoreClient(options);
    this.key = options.key ?? DEFAULT_KEY;
    this.connectorName = options.connectorName;
    this.retryInitialDelayMs = options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS;
    this.retryMaxDelayMs = options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS;
    this.retryMaxAttempts = options.retryMaxAttempts ?? DEFAULT_RETRY_MAX_ATTEMPTS;
    this.waitEnabled = (options.waitEnabled ?? false) && !(options.clusterEnabled ?? false);
    this.waitTimeoutMs = options.waitTimeoutMs ?? 1_000;
    this.waitRetryEnabled = options.waitRetryEnabled ?? false;
    this.waitRetryDelayMs = options.waitRetryDelayMs ?? 1_000;
    this.onWarning = options.onWarning;
  }

  static async open(options: RedisSourceOffsetStoreOptions): Promise<RedisSourceOffsetStore> {
    const store = new RedisSourceOffsetStore(options);
    try {
      await store.initialize();
      return store;
    } catch (error) {
      const closeError = await store.close().then(() => undefined, (failure: unknown) => failure);
      if (closeError !== undefined) {
        throw new AggregateError([error, closeError], 'Could not open Redis source offset store');
      }
      throw error;
    }
  }

  static fromConfig(config: ConnectorConfig, connectorName: string): Promise<RedisSourceOffsetStore> {
    const prefix = 'offset.storage.redis.';
    const connection = redisConnectionOptionsFromConfig(config, prefix);
    const key = configString(config[prefix + 'key'], prefix + 'key');
    return RedisSourceOffsetStore.open({
      ...connection,
      connectorName,
      ...(key === undefined ? {} : { key }),
    });
  }

  protected override async persist(mutation?: SourceOffsetStoreMutation): Promise<void> {
    if (!this.ready) throw new ConnectDataError('Redis source offset store is not connected');
    const entries = mutation?.entries ?? [...this.offsets.values()];
    const values = Object.create(null) as Record<string, string>;
    for (const entry of entries) {
      const field = this.fieldName(entry.partition);
      const value = this.valueConverter.fromConnectData(this.key, null, entry.offset);
      if (value === null) throw new ConnectDataError('Redis source offset value could not be serialized');
      values[field] = Buffer.from(value).toString('utf8');
    }

    if (mutation?.kind === 'replace') {
      const args = [
        this.connectorName,
        String(Object.keys(values).length),
        ...Object.entries(values).flatMap(([field, value]) => [field, value]),
      ];
      await this.writeWithRetry(
        () => this.client.eval(REPLACE_OFFSETS_SCRIPT, { keys: [this.key], arguments: args }),
        'replace',
      );
      return;
    }
    if (Object.keys(values).length === 0) return;
    await this.writeWithRetry(() => this.client.hSet(this.key, values), 'write');
  }

  protected override async closeStorage(): Promise<void> {
    this.ready = false;
    this.client.destroy();
  }

  private async initialize(): Promise<void> {
    try {
      await this.client.connect();
    } catch (error) {
      throw new ConnectDataError('Could not connect to Redis source offset store', { cause: error });
    }
    const offsets = await this.readWithRetry();
    for (const [field, encodedOffset] of Object.entries(offsets)) {
      const decodedKey = this.keyConverter.toConnectData(this.key, Buffer.from(field, 'utf8')).value;
      if (!Array.isArray(decodedKey) || decodedKey.length !== 2 || decodedKey[0] !== this.connectorName) continue;
      const partition = decodedKey[1];
      const offset = this.valueConverter.toConnectData(this.key, Buffer.from(encodedOffset, 'utf8')).value;
      if (!isRecord(partition) || !isRecord(offset)) {
        throw new ConnectDataError('Redis source offset hash contains an invalid partition or offset');
      }
      const partitionKey = canonicalSourcePartition(partition);
      if (this.offsets.has(partitionKey)) {
        throw new ConnectDataError('Redis source offset hash contains a duplicate partition');
      }
      this.offsets.set(partitionKey, { partition, offset });
    }
    this.ready = true;
  }

  private async readWithRetry(): Promise<Readonly<Record<string, string>>> {
    let lastError: unknown;
    for (let attempt = 1; attempt <= this.retryMaxAttempts; attempt += 1) {
      try {
        return await this.client.hGetAll(this.key);
      } catch (error) {
        lastError = error;
        if (attempt < this.retryMaxAttempts) await delay(this.retryDelay(attempt));
      }
    }
    throw new ConnectDataError('Could not load source offsets from Redis key ' + this.key, { cause: lastError });
  }

  private async writeWithRetry(write: () => Promise<unknown>, operation: string): Promise<void> {
    let failures = 0;
    while (true) {
      try {
        await write();
      } catch (error) {
        failures += 1;
        if (failures >= this.retryMaxAttempts) {
          throw new ConnectDataError('Could not ' + operation + ' source offsets to Redis key ' + this.key, { cause: error });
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
          throw new ConnectDataError('Could not confirm Redis source offset replicas for key ' + this.key, { cause: error });
        }
        await delay(this.retryDelay(failures));
        continue;
      }
      if (replicas >= 1) return;
      if (!this.waitRetryEnabled) {
        this.onWarning?.('Redis did not acknowledge a replica for source offsets in key ' + this.key);
        return;
      }
      await delay(this.waitRetryDelayMs);
    }
  }

  private retryDelay(attempt: number): number {
    return Math.min(this.retryInitialDelayMs * 2 ** Math.min(attempt - 1, 30), this.retryMaxDelayMs);
  }

  private fieldName(partition: SourcePartition): string {
    const key = this.keyConverter.fromConnectData(this.key, null, [this.connectorName, partition]);
    if (key === null) throw new ConnectDataError('Redis source offset key could not be serialized');
    return Buffer.from(key).toString('utf8');
  }
}

export function createRedisOffsetStoreClient(options: RedisSourceOffsetStoreOptions): RedisSchemaHistoryClient {
  if (options.address === undefined) throw new ConnectDataError('Redis address is required when no client is supplied');
  const addresses = parseAddresses(options.address);
  const database = options.database ?? 0;
  const clusterEnabled = options.clusterEnabled ?? false;
  const connectTimeout = options.connectionTimeoutMs ?? 2_000;
  const socketTimeout = options.socketTimeoutMs ?? 2_000;
  const retryInitialDelay = options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS;
  const retryMaxDelay = options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS;
  const reconnectStrategy = (retries: number): number => Math.min(retryInitialDelay * 2 ** Math.max(0, retries - 1), retryMaxDelay);
  const tlsOptions = options.sslEnabled ? redisTlsOptions(options) : {};

  if (clusterEnabled) {
    const defaults = {
      ...(options.username === undefined ? {} : { username: options.username }),
      ...(options.password === undefined ? {} : { password: options.password }),
      socket: {
        connectTimeout,
        socketTimeout,
        reconnectStrategy,
        ...(options.sslEnabled ? { tls: true as const, ...tlsOptions } : {}),
      },
    } satisfies NonNullable<RedisClusterOptions['defaults']>;
    const client = optionalRedis.createCluster({
      rootNodes: addresses.map(({ host, port }) => ({
        url: (options.sslEnabled ? 'rediss://' : 'redis://') + formatHost(host) + ':' + port,
      })),
      defaults,
    });
    client.on('error', (error) => options.onError?.(error));
    return {
      connect: () => client.connect(),
      hGetAll: (key) => client.hGetAll(key),
      hSet: (key, entries) => client.hSet(key, { ...entries }),
      eval: (script, args) => client.eval(script, { keys: [...args.keys], arguments: [...args.arguments] }),
      xAdd: (key, id, message) => client.xAdd(key, id, { ...message }),
      xRange: (key, start, end) => client.xRange(key, start, end),
      waitForReplica: async () => 0,
      destroy: () => client.destroy(),
    };
  }

  const { host, port } = addresses[0]!;
  const socket = {
    host,
    port,
    connectTimeout,
    socketTimeout,
    reconnectStrategy,
    ...(options.sslEnabled ? { tls: true as const, ...tlsOptions } : {}),
  } satisfies NonNullable<RedisClientOptions['socket']>;
  const client = optionalRedis.createClient({
    name: options.clientName ?? 'debezium:offsets',
    ...(options.username === undefined ? {} : { username: options.username }),
    ...(options.password === undefined ? {} : { password: options.password }),
    database,
    socket,
  });
  client.on('error', (error) => options.onError?.(error));
  return {
    connect: () => client.connect(),
    hGetAll: (key) => client.hGetAll(key),
    hSet: (key, entries) => client.hSet(key, { ...entries }),
    eval: (script, args) => client.eval(script, { keys: [...args.keys], arguments: [...args.arguments] }),
    xAdd: (key, id, message) => client.xAdd(key, id, { ...message }),
    xRange: (key, start, end) => client.xRange(key, start, end),
    waitForReplica: async (timeoutMs) => Number(await client.sendCommand(['WAIT', '1', String(timeoutMs)])),
    destroy: () => client.destroy(),
  };
}

function redisTlsOptions(options: RedisSourceOffsetStoreOptions): TlsConnectionOptions {
  const tls: TlsConnectionOptions = {};
  if (options.sslTruststorePath !== undefined) {
    normalizeStoreType(options.sslTruststoreType, 'ssl.truststore.type');
    const entries = readKeyStore(options.sslTruststorePath, options.sslTruststorePassword);
    const authorities = Object.values(entries).flatMap((entry) => entry.ca === undefined ? [] : [entry.ca]);
    if (authorities.length === 0) {
      throw new ConnectDataError('No trusted certificate entries were found in ' + options.sslTruststorePath);
    }
    tls.ca = authorities;
  }
  if (options.sslKeystorePath !== undefined) {
    const type = normalizeStoreType(options.sslKeystoreType, 'ssl.keystore.type');
    if (type === 'PKCS12') {
      tls.pfx = readFileSync(options.sslKeystorePath);
      if (options.sslKeystorePassword !== undefined) tls.passphrase = options.sslKeystorePassword;
    } else {
      const entries = readKeyStore(options.sslKeystorePath, options.sslKeystorePassword);
      const entry = Object.values(entries).find((candidate) => candidate.cert !== undefined && candidate.key !== undefined);
      if (entry?.cert === undefined || entry.key === undefined) {
        throw new ConnectDataError('No private key and certificate entry was found in ' + options.sslKeystorePath);
      }
      tls.cert = entry.cert;
      tls.key = entry.key;
    }
  }
  if (!(options.sslHostnameVerificationEnabled ?? false)) tls.checkServerIdentity = () => undefined;
  return tls;
}

function readKeyStore(path: string, password: string | undefined): JksResult {
  try {
    return javaKeyStore.toPem(readFileSync(path), password ?? '');
  } catch (error) {
    throw new ConnectDataError('Could not read Redis TLS key store ' + path, { cause: error });
  }
}

function normalizeStoreType(value: string | undefined, name: string): 'JKS' | 'PKCS12' {
  const normalized = (value ?? 'JKS').toUpperCase();
  if (normalized === 'JKS') return 'JKS';
  if (normalized === 'PKCS12' || normalized === 'PKCS#12' || normalized === 'P12' || normalized === 'PFX') return 'PKCS12';
  throw new ConnectDataError(name + ' must be JKS or PKCS12');
}

function parseAddresses(value: string): readonly { readonly host: string; readonly port: number }[] {
  const parts = value.split(',').map((part) => part.trim());
  if (parts.length === 0 || parts.some((part) => part.length === 0)) {
    throw new ConnectDataError('Redis address must contain a host and port');
  }
  return Object.freeze(parts.map((part) => {
    const match = /^(\[[^\]]+\]|[^:]+):(\d{1,5})$/.exec(part);
    if (match === null) throw new ConnectDataError('Invalid Redis host:port address ' + part);
    const host = match[1]!.startsWith('[') ? match[1]!.slice(1, -1) : match[1]!;
    const port = Number(match[2]);
    if (port < 1 || port > 65_535) throw new ConnectDataError('Redis port in ' + part + ' must be between 1 and 65535');
    return Object.freeze({ host, port });
  }));
}

function formatHost(host: string): string {
  return host.includes(':') ? '[' + host + ']' : host;
}

export function validateRedisSourceOffsetStoreOptions(options: RedisSourceOffsetStoreOptions): void {
  if (options.address === undefined && options.client === undefined) {
    throw new ConnectDataError('Redis address is required');
  }
  if (options.address !== undefined && options.address.trim().length === 0) throw new ConnectDataError('Redis address is required');
  if (options.client === undefined && options.address !== undefined) parseAddresses(options.address);
  if (typeof options.connectorName !== 'string' || options.connectorName.trim().length === 0) {
    throw new ConnectDataError('Redis source offset connector name must be a non-empty string');
  }
  if (typeof (options.key ?? DEFAULT_KEY) !== 'string' || (options.key ?? DEFAULT_KEY).length === 0) {
    throw new ConnectDataError('Redis source offset key must be a non-empty string');
  }
  const database = options.database ?? 0;
  if (!Number.isSafeInteger(database) || database < 0 || database > 15) {
    throw new ConnectDataError('Redis database index must be between 0 and 15');
  }
  if ((options.clusterEnabled ?? false) && database !== 0) {
    throw new ConnectDataError('Redis Cluster mode supports database index 0 only');
  }
  const initialDelay = positiveInteger(options.retryInitialDelayMs ?? DEFAULT_RETRY_INITIAL_DELAY_MS, 'retryInitialDelayMs');
  const maxDelay = positiveInteger(options.retryMaxDelayMs ?? DEFAULT_RETRY_MAX_DELAY_MS, 'retryMaxDelayMs');
  if (initialDelay > maxDelay) throw new ConnectDataError('retryInitialDelayMs must not exceed retryMaxDelayMs');
  positiveInteger(options.retryMaxAttempts ?? DEFAULT_RETRY_MAX_ATTEMPTS, 'retryMaxAttempts');
  positiveInteger(options.connectionTimeoutMs ?? 2_000, 'connectionTimeoutMs');
  positiveInteger(options.socketTimeoutMs ?? 2_000, 'socketTimeoutMs');
  positiveInteger(options.waitTimeoutMs ?? 1_000, 'waitTimeoutMs');
  positiveInteger(options.waitRetryDelayMs ?? 1_000, 'waitRetryDelayMs');
  if (options.sslTruststoreType !== undefined) normalizeStoreType(options.sslTruststoreType, 'ssl.truststore.type');
  if (options.sslKeystoreType !== undefined) normalizeStoreType(options.sslKeystoreType, 'ssl.keystore.type');
}

export function redisConnectionOptionsFromConfig(
  config: ConnectorConfig,
  prefix: string,
): Omit<RedisSourceOffsetStoreOptions, 'connectorName' | 'key' | 'client'> {
  const get = (name: string): string | undefined => config[prefix + name];
  const truststorePath = configString(get('ssl.truststore.path'), prefix + 'ssl.truststore.path');
  const truststorePassword = configString(get('ssl.truststore.password'), prefix + 'ssl.truststore.password');
  const truststoreType = configString(get('ssl.truststore.type'), prefix + 'ssl.truststore.type');
  const keystorePath = configString(get('ssl.keystore.path'), prefix + 'ssl.keystore.path');
  const keystorePassword = configString(get('ssl.keystore.password'), prefix + 'ssl.keystore.password');
  const keystoreType = configString(get('ssl.keystore.type'), prefix + 'ssl.keystore.type');
  const username = configString(get('user'), prefix + 'user');
  const password = configString(get('password'), prefix + 'password');
  return {
    address: configString(get('address'), prefix + 'address', true)!,
    database: configInteger(get('db.index'), 0, prefix + 'db.index'),
    ...(username === undefined ? {} : { username }),
    ...(password === undefined ? {} : { password }),
    sslEnabled: configBoolean(get('ssl.enabled'), false, prefix + 'ssl.enabled'),
    sslHostnameVerificationEnabled: configBoolean(
      get('ssl.hostname.verification.enabled'),
      false,
      prefix + 'ssl.hostname.verification.enabled',
    ),
    ...(truststorePath === undefined ? {} : { sslTruststorePath: truststorePath }),
    ...(truststorePassword === undefined ? {} : { sslTruststorePassword: truststorePassword }),
    ...(truststoreType === undefined ? {} : { sslTruststoreType: truststoreType }),
    ...(keystorePath === undefined ? {} : { sslKeystorePath: keystorePath }),
    ...(keystorePassword === undefined ? {} : { sslKeystorePassword: keystorePassword }),
    ...(keystoreType === undefined ? {} : { sslKeystoreType: keystoreType }),
    clusterEnabled: configBoolean(get('cluster.enabled'), false, prefix + 'cluster.enabled'),
    connectionTimeoutMs: configInteger(get('connection.timeout.ms'), 2_000, prefix + 'connection.timeout.ms'),
    socketTimeoutMs: configInteger(get('socket.timeout.ms'), 2_000, prefix + 'socket.timeout.ms'),
    retryInitialDelayMs: configInteger(get('retry.initial.delay.ms'), DEFAULT_RETRY_INITIAL_DELAY_MS, prefix + 'retry.initial.delay.ms'),
    retryMaxDelayMs: configInteger(get('retry.max.delay.ms'), DEFAULT_RETRY_MAX_DELAY_MS, prefix + 'retry.max.delay.ms'),
    retryMaxAttempts: configInteger(get('retry.max.attempts'), DEFAULT_RETRY_MAX_ATTEMPTS, prefix + 'retry.max.attempts'),
    waitEnabled: configBoolean(get('wait.enabled'), false, prefix + 'wait.enabled'),
    waitTimeoutMs: configInteger(get('wait.timeout.ms'), 1_000, prefix + 'wait.timeout.ms'),
    waitRetryEnabled: configBoolean(get('wait.retry.enabled'), false, prefix + 'wait.retry.enabled'),
    waitRetryDelayMs: configInteger(get('wait.retry.delay.ms'), 1_000, prefix + 'wait.retry.delay.ms'),
  };
}

function configString(value: unknown, name: string, required = false): string | undefined {
  if (value === undefined || value === null || value === '') {
    if (required) throw new ConnectDataError(name + ' is required');
    return undefined;
  }
  if (typeof value !== 'string') throw new ConnectDataError(name + ' must be a string');
  return value;
}

function configBoolean(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined || value === null || value === '') return defaultValue;
  if (value === true || value === 'true') return true;
  if (value === false || value === 'false') return false;
  if (typeof value === 'string' && value.toLowerCase() === 'true') return true;
  if (typeof value === 'string' && value.toLowerCase() === 'false') return false;
  throw new ConnectDataError(name + ' must be a boolean');
}

function configInteger(value: unknown, defaultValue: number, name: string): number {
  const parsed = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) throw new ConnectDataError(name + ' must be a non-negative safe integer');
  return parsed;
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ConnectDataError(name + ' must be a positive safe integer');
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value) ||
    value instanceof Uint8Array || value instanceof Date || value instanceof Map) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
