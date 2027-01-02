/// <reference lib="esnext.disposable" preserve="true" />
import { createRequire } from 'node:module';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { SourceRecord } from '../connect/record.js';
import {
  EngineChangeEvent,
  engineFormatSelectionFromConfig,
  type EngineFormatSelection,
  type EngineSerializationFormat,
} from '../engine/record-format.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

type NativeAuthentication = object;
type NativeAthenzConfig = Record<string, unknown>;
type NativeAthenzX509Config = Record<string, unknown>;

type NativeServiceInfo = string | {
  serviceUrl: string;
  authentication?: NativeAuthentication;
  tlsTrustCertsFilePath?: string;
};

type NativeAutoClusterFailoverConfig = {
  primary: NativeServiceInfo;
  secondary: NativeServiceInfo[];
  checkIntervalMs?: number;
  failoverThreshold?: number;
  switchBackThreshold?: number;
};

interface NativeClientConfigBase {
  authentication?: NativeAuthentication;
  operationTimeoutSeconds?: number;
  ioThreads?: number;
  messageListenerThreads?: number;
  concurrentLookupRequest?: number;
  tlsTrustCertsFilePath?: string;
  tlsCertificateFilePath?: string;
  tlsPrivateKeyFilePath?: string;
  tlsValidateHostname?: boolean;
  tlsAllowInsecureConnection?: boolean;
  statsIntervalInSeconds?: number;
  listenerName?: string;
  log?: (level: number, file: string, line: number, message: string) => void;
  logLevel?: number;
  connectionTimeoutMs?: number;
  [key: string]: unknown;
}

type NativeClientConfig = NativeClientConfigBase & (
  { serviceUrl: string; serviceUrlProvider?: never } |
  { serviceUrl?: never; serviceUrlProvider: NativeAutoClusterFailoverConfig }
);

interface NativeProducerConfig {
  topic: string;
  producerName?: string;
  sendTimeoutMs?: number;
  initialSequenceId?: number;
  maxPendingMessages?: number;
  maxPendingMessagesAcrossPartitions?: number;
  blockIfQueueFull?: boolean;
  messageRoutingMode?: string;
  hashingScheme?: string;
  compressionType?: string;
  batchingEnabled?: boolean;
  batchingMaxPublishDelayMs?: number;
  batchingMaxMessages?: number;
  properties?: Record<string, string>;
  publicKeyPath?: string;
  encryptionKey?: string;
  encryptionKeys?: string[];
  cryptoKeyReader?: unknown;
  cryptoFailureAction?: string;
  chunkingEnabled?: boolean;
  schema?: {
    schemaType: string;
    name?: string;
    schema?: string;
    properties?: Record<string, string>;
  };
  accessMode?: string;
  batchingType?: string;
  messageRouter?: unknown;
  batchingMaxAllowedSizeInBytes?: number;
  [key: string]: unknown;
}

interface NativeProducerMessage {
  data: Buffer;
  properties?: Record<string, string>;
  eventTimestamp?: number;
  sequenceId?: number;
  partitionKey?: string;
  orderingKey?: string;
  replicationClusters?: string[];
  deliverAfter?: number;
  deliverAt?: number;
  disableReplication?: boolean;
}

export type PulsarServerRecord = SourceRecord | EngineChangeEvent;

export interface PulsarServerProducer {
  send(message: NativeProducerMessage): Promise<unknown>;
  flush(): Promise<unknown>;
  close(): Promise<unknown>;
}

export interface PulsarServerClient {
  createProducer(config: NativeProducerConfig): Promise<PulsarServerProducer>;
  close(): Promise<unknown>;
}

type NativePulsarClientBinding = {
  Client: new (clientConfig: NativeClientConfig) => PulsarServerClient;
  AuthenticationToken: new (options: { token: string }) => NativeAuthentication;
  AuthenticationTls: new (options: { certificatePath: string; privateKeyPath: string }) => NativeAuthentication;
  AuthenticationOauth2: new (options: {
    type: string;
    issuer_url: string;
    client_id?: string;
    client_secret?: string;
    private_key?: string;
    audience?: string;
    scope?: string;
  }) => NativeAuthentication;
  AuthenticationBasic: new (options: { username: string; password: string }) => NativeAuthentication;
  AuthenticationAthenz: new (
    options: string | NativeAthenzConfig | NativeAthenzX509Config,
  ) => NativeAuthentication;
};

export type PulsarServerClientConfig = Partial<NativeClientConfigBase> & {
  readonly serviceUrl?: string;
  readonly serviceUrlProvider?: NativeAutoClusterFailoverConfig;
};

export type PulsarServerProducerConfig = Omit<NativeProducerConfig, 'topic'>;

export interface PulsarServerSinkOptions {
  readonly clientConfig?: PulsarServerClientConfig;
  readonly producerConfig?: PulsarServerProducerConfig;
  readonly tenant?: string;
  readonly namespace?: string;
  readonly nullKey?: string;
  readonly timeoutMs?: number;
  readonly batcherBuilder?: 'DEFAULT' | 'KEY_BASED';
  readonly format?: EngineSerializationFormat;
  readonly topicNameMapper?: (destination: string) => string;
  readonly client?: PulsarServerClient;
}

const DEFAULT_TENANT = 'public';
const DEFAULT_NAMESPACE = 'default';
const DEFAULT_NULL_KEY = 'default';

const clientStringProperties = new Set([
  'serviceUrl',
  'tlsTrustCertsFilePath',
  'tlsCertificateFilePath',
  'tlsPrivateKeyFilePath',
  'listenerName',
]);
const clientIntegerProperties = new Set([
  'operationTimeoutSeconds',
  'ioThreads',
  'messageListenerThreads',
  'concurrentLookupRequest',
  'statsIntervalInSeconds',
  'connectionTimeoutMs',
]);
const clientBooleanProperties = new Set(['tlsValidateHostname', 'tlsAllowInsecureConnection']);
const producerStringProperties = new Set([
  'producerName',
  'hashingScheme',
  'compressionType',
  'publicKeyPath',
  'encryptionKey',
  'accessMode',
  'batchingType',
  'cryptoFailureAction',
]);
const producerIntegerProperties = new Set([
  'sendTimeoutMs',
  'initialSequenceId',
  'maxPendingMessages',
  'maxPendingMessagesAcrossPartitions',
  'batchingMaxPublishDelayMs',
  'batchingMaxMessages',
  'batchingMaxAllowedSizeInBytes',
]);
const producerBooleanProperties = new Set(['blockIfQueueFull', 'batchingEnabled', 'chunkingEnabled']);
const producerJsonProperties = new Set(['properties', 'encryptionKeys']);

/** Publishes Debezium Server events to Apache Pulsar topics. */
export class PulsarServerSink implements DebeziumServerSink<PulsarServerRecord> {
  private readonly client: PulsarServerClient;
  private readonly clientConfig: PulsarServerClientConfig;
  private readonly producerConfig: PulsarServerProducerConfig;
  private readonly tenant: string;
  private readonly namespace: string;
  private readonly nullKey: string;
  private readonly timeoutMs: number;
  private readonly batcherBuilder: 'DEFAULT' | 'KEY_BASED';
  private readonly format: EngineSerializationFormat;
  private readonly topicNameMapper: (destination: string) => string;
  private readonly producers = new Map<string, Promise<PulsarServerProducer>>();
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): PulsarServerSink {
    const prefix = 'debezium.sink.pulsar.';
    const producerConfig = producerConfigFromConfig(config, prefix + 'producer.');
    const configuredBatcher = configString(config[prefix + 'producer.batcherBuilder'], prefix + 'producer.batcherBuilder');
    const batcherBuilder = configuredBatcher?.toUpperCase() === 'KEY_BASED' ? 'KEY_BASED' : 'DEFAULT';
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';
    return new PulsarServerSink({
      clientConfig: clientConfigFromConfig(config, prefix + 'client.'),
      producerConfig,
      tenant: configString(config[prefix + 'tenant'], prefix + 'tenant') ?? DEFAULT_TENANT,
      namespace: configString(config[prefix + 'namespace'], prefix + 'namespace') ?? DEFAULT_NAMESPACE,
      nullKey: configString(config[prefix + 'null.key'], prefix + 'null.key') ?? DEFAULT_NULL_KEY,
      timeoutMs: configInteger(config[prefix + 'timeout'], 0, prefix + 'timeout', true),
      batcherBuilder,
      format,
    });
  }

  constructor(options: PulsarServerSinkOptions = {}) {
    this.clientConfig = options.clientConfig ?? {};
    this.producerConfig = options.producerConfig ?? {};
    this.tenant = nonEmptyString(options.tenant ?? DEFAULT_TENANT, 'tenant');
    this.namespace = nonEmptyString(options.namespace ?? DEFAULT_NAMESPACE, 'namespace');
    this.nullKey = options.nullKey ?? DEFAULT_NULL_KEY;
    this.timeoutMs = nonNegativeInteger(options.timeoutMs ?? 0, 'timeoutMs');
    this.batcherBuilder = options.batcherBuilder ?? 'DEFAULT';
    this.format = options.format ?? 'json';
    this.topicNameMapper = options.topicNameMapper ?? ((destination) => destination);
    this.client = options.client ?? createPulsarClient(this.clientConfig);
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  start(): void {
    if (this.closed) throw new ConnectDataError('Pulsar server sink is closed');
    if (this.started) throw new ConnectDataError('Pulsar server sink has already started');
    this.started = true;
  }

  async writeBatch(
    records: readonly PulsarServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<PulsarServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('Pulsar server sink is closed');
    if (!this.started) throw new ConnectDataError('Pulsar server sink has not started');

    const batchProducers = new Set<PulsarServerProducer>();
    const pendingSends: Promise<unknown>[] = [];
    for (const record of records) {
      const destination = destinationOf(record);
      const topicName = this.topicNameMapper(destination);
      if (typeof topicName !== 'string' || topicName.trim().length === 0) {
        throw new ConnectDataError('Pulsar topic name mapper returned an empty topic name');
      }
      const topic = topicAddress(topicName, this.tenant, this.namespace);
      const message = buildMessage(record, this.nullKey);
      const producer = await this.getProducer(topic, message.stringValue);
      batchProducers.add(producer);
      pendingSends.push(producer.send(message.value));
    }

    const delivery = awaitAllOrThrow([
      ...pendingSends,
      ...[...batchProducers].map((producer) => producer.flush()),
    ]);
    await withOptionalTimeout(delivery, this.timeoutMs, 'Timed out waiting for Pulsar batch delivery');
    for (const record of records) acknowledgeRecord?.(record);
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    const results = await Promise.allSettled([...this.producers.values()].map((producer) => producer.then((resolved) => resolved.close())));
    this.producers.clear();
    const closeErrors = results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []);
    try {
      await this.client.close();
    } catch (error) {
      closeErrors.push(error);
    }
    if (closeErrors.length > 0) {
      throw new AggregateError(
        closeErrors,
        'Could not close Pulsar producers and client',
      );
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private getProducer(topic: string, stringValue: boolean): Promise<PulsarServerProducer> {
    const existing = this.producers.get(topic);
    if (existing !== undefined) return existing;
    const config = {
      ...this.producerConfig,
      topic,
      schema: { schemaType: stringValue ? 'String' : 'Bytes' },
      batchingType: this.batcherBuilder === 'KEY_BASED' ? 'KeyBasedBatching' : 'DefaultBatching',
    } as NativeProducerConfig;
    let producer: Promise<PulsarServerProducer>;
    producer = Promise.resolve()
      .then(() => this.client.createProducer(config))
      .catch((error: unknown) => {
        if (this.producers.get(topic) === producer) this.producers.delete(topic);
        throw new ConnectDataError(`Could not create Pulsar producer for ${topic}`, { cause: error });
      });
    this.producers.set(topic, producer);
    return producer;
  }
}

function createPulsarClient(config: PulsarServerClientConfig): PulsarServerClient {
  const serviceUrl = config.serviceUrl;
  const serviceUrlProvider = config.serviceUrlProvider;
  if (serviceUrl === undefined && serviceUrlProvider === undefined) {
    throw new ConnectDataError('debezium.sink.pulsar.client.serviceUrl is required');
  }
  const binding = loadPulsarClientBinding();
  const clientConfig = serviceUrlProvider === undefined
    ? { ...config, serviceUrl: serviceUrl! }
    : { ...config, serviceUrlProvider };
  return new binding.Client(clientConfig as NativeClientConfig);
}

function loadPulsarClientBinding(): NativePulsarClientBinding {
  try {
    return createRequire(import.meta.url)('pulsar-client') as NativePulsarClientBinding;
  } catch (error) {
    if (
      error instanceof Error
      && 'code' in error
      && error.code === 'MODULE_NOT_FOUND'
      && error.message.includes("'pulsar-client'")
    ) {
      throw new ConnectDataError(
        "The Pulsar sink requires the optional 'pulsar-client' package. Install it with `npm install pulsar-client`.",
        { cause: error },
      );
    }
    throw error;
  }
}

function clientConfigFromConfig(config: ConnectorConfig, prefix: string): PulsarServerClientConfig {
  const nativeConfig: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(config)) {
    if (!key.startsWith(prefix)) continue;
    const property = key.slice(prefix.length);
    if (property === 'authPluginClassName' || property === 'authParams' || property === 'auth.token') continue;
    if (clientStringProperties.has(property)) nativeConfig[property] = configString(value, key, property === 'serviceUrl');
    else if (clientIntegerProperties.has(property)) nativeConfig[property] = configInteger(value, 0, key, true);
    else if (clientBooleanProperties.has(property)) nativeConfig[property] = configBoolean(value, false, key);
    else nativeConfig[property] = value;
  }

  const directToken = config[prefix + 'auth.token'];
  const authPluginClassName = config[prefix + 'authPluginClassName'];
  const authParams = config[prefix + 'authParams'];
  nativeConfig.authentication = pulsarAuthentication(directToken, authPluginClassName, authParams);

  if (nativeConfig.serviceUrl === undefined) {
    throw new ConnectDataError('debezium.sink.pulsar.client.serviceUrl is required');
  }
  return nativeConfig as PulsarServerClientConfig;
}

function pulsarAuthentication(
  directToken: string | undefined,
  pluginClassName: string | undefined,
  authParams: string | undefined,
): NativeAuthentication | undefined {
  if (directToken !== undefined) {
    return new (loadPulsarClientBinding().AuthenticationToken)({ token: directToken });
  }
  if (pluginClassName === undefined || pluginClassName.length === 0) return undefined;
  const binding = loadPulsarClientBinding();

  const normalizedName = pluginClassName.toLowerCase();
  if (normalizedName.endsWith('authenticationtoken')) {
    const token = tokenFromAuthParams(authParams);
    if (token === undefined) throw new ConnectDataError('Pulsar token authentication requires a token in client.authParams');
    return new binding.AuthenticationToken({ token });
  }
  if (normalizedName.endsWith('authenticationathenz')) {
    if (authParams === undefined) throw new ConnectDataError('Pulsar Athenz authentication requires client.authParams');
    return new binding.AuthenticationAthenz(authParams);
  }

  const parameters = authParams === undefined ? {} : parseAuthenticationObject(authParams) ?? {};
  if (normalizedName.endsWith('authenticationtls')) {
    const certificatePath = stringProperty(parameters, ['certificatePath', 'tlsCertFile', 'tlsCertificateFilePath']);
    const privateKeyPath = stringProperty(parameters, ['privateKeyPath', 'tlsKeyFile', 'tlsPrivateKeyFilePath']);
    if (certificatePath === undefined || privateKeyPath === undefined) {
      throw new ConnectDataError('Pulsar TLS authentication requires certificate and private key paths in client.authParams');
    }
    return new binding.AuthenticationTls({ certificatePath, privateKeyPath });
  }
  if (normalizedName.includes('oauth2')) {
    const type = stringProperty(parameters, ['type']);
    const issuerUrl = stringProperty(parameters, ['issuer_url', 'issuerUrl']);
    if (type === undefined || issuerUrl === undefined) {
      throw new ConnectDataError('Pulsar OAuth2 authentication requires type and issuer URL in client.authParams');
    }
    return new binding.AuthenticationOauth2({
      type,
      issuer_url: issuerUrl,
      ...(stringProperty(parameters, ['client_id', 'clientId']) === undefined ? {} : {
        client_id: stringProperty(parameters, ['client_id', 'clientId'])!,
      }),
      ...(stringProperty(parameters, ['client_secret', 'clientSecret']) === undefined ? {} : {
        client_secret: stringProperty(parameters, ['client_secret', 'clientSecret'])!,
      }),
      ...(stringProperty(parameters, ['private_key', 'privateKey']) === undefined ? {} : {
        private_key: stringProperty(parameters, ['private_key', 'privateKey'])!,
      }),
      ...(stringProperty(parameters, ['audience']) === undefined ? {} : { audience: stringProperty(parameters, ['audience'])! }),
      ...(stringProperty(parameters, ['scope']) === undefined ? {} : { scope: stringProperty(parameters, ['scope'])! }),
    });
  }
  if (normalizedName.endsWith('authenticationbasic')) {
    const username = stringProperty(parameters, ['username']);
    const password = stringProperty(parameters, ['password']);
    if (username === undefined || password === undefined) {
      throw new ConnectDataError('Pulsar basic authentication requires username and password in client.authParams');
    }
    return new binding.AuthenticationBasic({ username, password });
  }
  throw new ConnectDataError(`Pulsar client authentication plugin '${pluginClassName}' is not available in the Node client`);
}

function parseAuthenticationObject(value: string): Record<string, unknown> | undefined {
  try {
    const parsed: unknown = JSON.parse(value);
    if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
  } catch {
    return undefined;
  }
  return undefined;
}

function stringProperty(values: Readonly<Record<string, unknown>>, names: readonly string[]): string | undefined {
  for (const name of names) {
    const value = values[name];
    if (typeof value === 'string') return value;
  }
  return undefined;
}

function producerConfigFromConfig(config: ConnectorConfig, prefix: string): PulsarServerProducerConfig {
  const nativeConfig: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(config)) {
    if (!key.startsWith(prefix)) continue;
    const property = key.slice(prefix.length);
    if (property === 'batcherBuilder' || property === 'topic' || property === 'schema') continue;
    if (producerStringProperties.has(property)) nativeConfig[property] = value;
    else if (producerIntegerProperties.has(property)) nativeConfig[property] = configInteger(value, 0, key, true);
    else if (producerBooleanProperties.has(property)) nativeConfig[property] = configBoolean(value, false, key);
    else if (producerJsonProperties.has(property)) nativeConfig[property] = parseJsonProperty(value, key);
    else nativeConfig[property] = value;
  }
  return nativeConfig as PulsarServerProducerConfig;
}

function buildMessage(record: PulsarServerRecord, nullKey: string): { value: NativeProducerMessage; stringValue: boolean } {
  const rawValue = record instanceof EngineChangeEvent ? record.value : record.value;
  const value = rawValue instanceof SourceRecord ? rawValue.value : rawValue;
  if (value !== null && value !== undefined && typeof value !== 'string' && !(value instanceof Uint8Array)) {
    throw new ConnectDataError('Pulsar sink requires a serialized string or byte-array value; select an Engine format');
  }
  const data = value === null || value === undefined
    ? Buffer.alloc(0)
    : typeof value === 'string'
      ? Buffer.from(value, 'utf8')
      : Buffer.from(value);
  const key = record instanceof EngineChangeEvent && record.format?.value !== 'connect'
    ? record.key
    : sourceRecordOf(record).key;
  if (key !== null && key !== undefined && typeof key !== 'string') {
    throw new ConnectDataError('Pulsar message key must be a serialized string; select a string Engine key format');
  }
  return {
    value: {
      data,
      partitionKey: key ?? nullKey,
      properties: serializedHeaders(record),
    },
    stringValue: typeof value === 'string',
  };
}

function serializedHeaders(record: PulsarServerRecord): Record<string, string> {
  const eventHeaders = record instanceof EngineChangeEvent && record.format?.value !== 'connect';
  const headers = eventHeaders ? record.headers : sourceRecordOf(record).headers;
  const properties: Record<string, string> = {};
  for (const header of headers) {
    if (header.value === null || header.value === undefined) continue;
    if (eventHeaders) {
      if (typeof header.value !== 'string') {
        throw new ConnectDataError(`Pulsar header '${header.key}' must be serialized as a string`);
      }
      properties[header.key] = header.value;
    } else {
      properties[header.key] = rawHeaderString(header.value);
    }
  }
  return properties;
}

function rawHeaderString(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  return String(value);
}

function sourceRecordOf(record: PulsarServerRecord): SourceRecord {
  return record instanceof EngineChangeEvent ? record.sourceRecord : record;
}

function destinationOf(record: PulsarServerRecord): string {
  const destination = record instanceof EngineChangeEvent ? record.destination : record.topic;
  if (destination === null || destination.length === 0) {
    throw new ConnectDataError('Pulsar output requires each source record to have a destination');
  }
  return destination;
}

function topicAddress(topicName: string, tenant: string, namespace: string): string {
  if (topicName.includes('://')) return topicName;
  return `persistent://${tenant}/${namespace}/${topicName}`;
}

function tokenFromAuthParams(authParams: string | undefined): string | undefined {
  if (authParams === undefined || authParams.length === 0) return undefined;
  if (authParams.startsWith('token:')) return authParams.slice('token:'.length);
  try {
    const parsed: unknown = JSON.parse(authParams);
    if (typeof parsed === 'object' && parsed !== null && 'token' in parsed && typeof parsed.token === 'string') {
      return parsed.token;
    }
  } catch {
    return authParams;
  }
  return undefined;
}

function parseJsonProperty(value: string, name: string): unknown {
  try {
    return JSON.parse(value);
  } catch (error) {
    throw new ConnectDataError(`${name} must contain valid JSON`, { cause: error });
  }
}

function configString(value: unknown, name: string, required = false): string | undefined {
  if (value === undefined || value === null || value === '') {
    if (required) throw new ConnectDataError(`${name} is required`);
    return undefined;
  }
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function configBoolean(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined || value === null || value === '') return defaultValue;
  if (value === true || value === 'true') return true;
  if (value === false || value === 'false') return false;
  throw new ConnectDataError(`${name} must be a boolean`);
}

function configInteger(value: unknown, defaultValue: number, name: string, allowZero = false): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  return allowZero ? nonNegativeInteger(result, name) : positiveInteger(result, name);
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return value;
}

function nonNegativeInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return value;
}

function nonEmptyString(value: string, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value;
}

async function awaitAllOrThrow(operations: readonly Promise<unknown>[]): Promise<void> {
  const results = await Promise.allSettled(operations);
  const failures = results.flatMap((result) => result.status === 'rejected' ? [result.reason] : []);
  if (failures.length > 0) {
    throw new ConnectDataError(`Pulsar did not acknowledge ${failures.length} message or flush operation(s)`, {
      cause: new AggregateError(failures, 'Pulsar batch delivery failed'),
    });
  }
}

async function withOptionalTimeout<T>(operation: Promise<T>, timeoutMs: number, message: string): Promise<T> {
  if (timeoutMs === 0) return operation;
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      operation,
      new Promise<T>((_resolve, reject) => {
        timer = setTimeout(() => reject(new ConnectDataError(message)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}
