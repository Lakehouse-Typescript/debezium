/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import { readFileSync } from 'node:fs';
import type { Client, ClientParams } from 'rabbitmq-stream-js-client';
import type { JksResult } from 'jks-js';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import type { RecordHeader, SourceRecord } from '../connect/record.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const rabbitStream = optionalDependency<typeof import('rabbitmq-stream-js-client')>('rabbitmq-stream-js-client');
const javaKeyStore = optionalDependency<typeof import('jks-js')>('jks-js');

export type RabbitMqStreamServerRecord = SourceRecord | EngineChangeEvent;

export interface RabbitMqStreamRetentionArguments {
  readonly 'max-age'?: string;
  readonly 'max-length-bytes'?: number;
  readonly 'stream-max-segment-size-bytes'?: number;
}

export interface RabbitMqStreamMessageOptions {
  readonly messageProperties: { readonly messageId: string };
  readonly applicationProperties: Readonly<Record<string, string>>;
}

export interface RabbitMqStreamProducerOptions {
  readonly name?: string;
  readonly batchSize: number;
  readonly filterValue?: string;
}

export interface RabbitMqStreamProducer {
  publish(
    content: Buffer,
    options: RabbitMqStreamMessageOptions,
    enqueueTimeoutMs: number,
    confirmTimeoutMs: number,
  ): Promise<void>;
  close(): Promise<void>;
}

export interface RabbitMqStreamServerClient {
  connect(): Promise<void>;
  createStream(stream: string, retention: RabbitMqStreamRetentionArguments): Promise<void>;
  createSuperStream(
    stream: string,
    retention: RabbitMqStreamRetentionArguments,
    bindingKeys: readonly string[] | undefined,
    partitions: number,
  ): Promise<void>;
  declarePublisher(stream: string, options: RabbitMqStreamProducerOptions): Promise<RabbitMqStreamProducer>;
  declareSuperStreamPublisher(stream: string, options: RabbitMqStreamProducerOptions): Promise<RabbitMqStreamProducer>;
  close(): Promise<void>;
}

export interface RabbitMqStreamSinkOptions {
  readonly host?: string;
  readonly port?: number;
  readonly connectionHost?: string;
  readonly connectionPort?: number;
  readonly username?: string;
  readonly password?: string;
  readonly virtualHost?: string;
  readonly tlsEnabled?: boolean;
  readonly tlsKeyStoreType?: string;
  readonly tlsKeyStoreCertificateFilePath?: string;
  readonly tlsKeyStoreKeyFilePath?: string;
  readonly tlsKeyStoreFilePath?: string;
  readonly tlsKeyStorePassword?: string;
  readonly tlsTrustStoreType?: string;
  readonly tlsTrustStoreFilePath?: string;
  readonly tlsTrustStorePassword?: string;
  readonly tlsVerifyHostname?: boolean;
  readonly rpcTimeoutMs?: number;
  readonly heartbeatSeconds?: number;
  readonly maxFrameSize?: number;
  readonly clientId?: string;
  readonly clientProperties?: Readonly<Record<string, string>>;
  readonly lazyInitialization?: boolean;
  readonly stream?: string;
  readonly streamMaxAge?: string;
  readonly streamMaxLength?: string;
  readonly streamMaxSegmentSize?: string;
  readonly superStreamEnabled?: boolean;
  readonly superStreamPartitions?: number;
  readonly superStreamBindingKeys?: readonly string[];
  readonly producerName?: string;
  readonly producerFilterValue?: string;
  readonly producerBatchSize?: number;
  readonly producerSubEntrySize?: number;
  readonly producerMaxUnconfirmedMessages?: number;
  readonly producerBatchPublishingDelayMs?: number;
  readonly producerConfirmTimeoutMs?: number;
  readonly producerEnqueueTimeoutMs?: number;
  readonly batchConfirmTimeoutMs?: number;
  readonly nullValue?: string;
  readonly format?: EngineSerializationFormat;
  readonly streamNameMapper?: (destination: string) => string;
  readonly client?: RabbitMqStreamServerClient;
}

const DEFAULT_RPC_TIMEOUT_MS = 10_000;
const DEFAULT_HEARTBEAT_SECONDS = 60;
const DEFAULT_STREAM_PARTITIONS = 3;
const DEFAULT_PRODUCER_BATCH_SIZE = 100;
const DEFAULT_PRODUCER_MAX_UNCONFIRMED = 10_000;
const DEFAULT_PRODUCER_BATCH_DELAY_MS = 100;
const DEFAULT_PRODUCER_CONFIRM_TIMEOUT_MS = 30_000;
const DEFAULT_PRODUCER_ENQUEUE_TIMEOUT_MS = 10_000;
const DEFAULT_BATCH_CONFIRM_TIMEOUT_MS = 30_000;

/** Publishes Debezium Server events to RabbitMQ Streams using the native stream protocol. */
export class RabbitMqStreamServerSink implements DebeziumServerSink<RabbitMqStreamServerRecord> {
  private readonly client: RabbitMqStreamServerClient;
  private readonly fixedStream: string | undefined;
  private readonly retention: RabbitMqStreamRetentionArguments;
  private readonly superStreamEnabled: boolean;
  private readonly superStreamPartitions: number;
  private readonly superStreamBindingKeys: readonly string[] | undefined;
  private readonly producerOptions: RabbitMqStreamProducerOptions;
  private readonly producerMaxUnconfirmedMessages: number;
  private readonly producerBatchPublishingDelayMs: number;
  private readonly producerConfirmTimeoutMs: number;
  private readonly producerEnqueueTimeoutMs: number;
  private readonly batchConfirmTimeoutMs: number;
  private readonly nullValue: string;
  private readonly format: EngineSerializationFormat;
  private readonly streamNameMapper: (destination: string) => string;
  private readonly lazyInitialization: boolean;
  private readonly producers = new Map<string, RabbitMqStreamProducer>();
  private started = false;
  private connected = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): RabbitMqStreamServerSink {
    const prefix = 'debezium.sink.rabbitmqstream.';
    const get = (name: string): unknown => configValue(config, prefix + name);
    const legacyHost = stringValue(get('connection.host'), prefix + 'connection.host');
    const legacyPort = optionalIntegerValue(get('connection.port'), prefix + 'connection.port');
    const streamMaxAge = stringValue(get('stream.maxAge'), prefix + 'stream.maxAge');
    const streamMaxLength = stringValue(get('stream.maxLength'), prefix + 'stream.maxLength');
    const streamMaxSegmentSize = stringValue(get('stream.maxSegmentSize'), prefix + 'stream.maxSegmentSize');
    const clientProperties = propertySubset(config, prefix + 'clientProperty.');
    const clientId = stringValue(get('id'), prefix + 'id') ?? 'rabbitmq-stream';
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';
    const bindingKeys = stringValue(get('superStream.bindingKeys'), prefix + 'superStream.bindingKeys')
      ?.split(',');

    return new RabbitMqStreamServerSink({
      host: stringValue(get('host'), prefix + 'host') ?? 'localhost',
      port: integerValue(get('port'), 5552, prefix + 'port'),
      ...(legacyHost === undefined ? {} : { connectionHost: legacyHost }),
      ...(legacyPort === undefined ? {} : { connectionPort: legacyPort }),
      username: stringValue(get('username'), prefix + 'username') ?? 'guest',
      password: stringValue(get('password'), prefix + 'password') ?? 'guest',
      virtualHost: stringValue(get('virtualHost'), prefix + 'virtualHost') ?? '/',
      tlsEnabled: booleanValue(get('tls.enable'), false, prefix + 'tls.enable'),
      ...optionalStringOption(get('tls.keyStore.type'), prefix + 'tls.keyStore.type', 'tlsKeyStoreType'),
      ...optionalStringOption(get('tls.keyStore.certificateFilePath'), prefix + 'tls.keyStore.certificateFilePath', 'tlsKeyStoreCertificateFilePath'),
      ...optionalStringOption(get('tls.keyStore.keyFilePath'), prefix + 'tls.keyStore.keyFilePath', 'tlsKeyStoreKeyFilePath'),
      ...optionalStringOption(get('tls.keyStore.filePath'), prefix + 'tls.keyStore.filePath', 'tlsKeyStoreFilePath'),
      ...optionalStringOption(get('tls.keyStore.password'), prefix + 'tls.keyStore.password', 'tlsKeyStorePassword'),
      ...optionalStringOption(get('tls.trustStore.type'), prefix + 'tls.trustStore.type', 'tlsTrustStoreType'),
      ...optionalStringOption(get('tls.trustStore.filePath'), prefix + 'tls.trustStore.filePath', 'tlsTrustStoreFilePath'),
      ...optionalStringOption(get('tls.trustStore.password'), prefix + 'tls.trustStore.password', 'tlsTrustStorePassword'),
      tlsVerifyHostname: booleanValue(get('tls.verify.hostname'), false, prefix + 'tls.verify.hostname'),
      rpcTimeoutMs: integerValue(get('rpcTimeout'), DEFAULT_RPC_TIMEOUT_MS / 1_000, prefix + 'rpcTimeout') * 1_000,
      heartbeatSeconds: integerValue(get('requestedHeartbeat'), DEFAULT_HEARTBEAT_SECONDS, prefix + 'requestedHeartbeat', true),
      maxFrameSize: integerValue(get('requestedMaxFrameSize'), 0, prefix + 'requestedMaxFrameSize', true),
      clientId,
      clientProperties,
      lazyInitialization: booleanValue(get('lazyInitialization'), false, prefix + 'lazyInitialization'),
      ...(stringValue(get('stream'), prefix + 'stream') === undefined ? {} : { stream: stringValue(get('stream'), prefix + 'stream')! }),
      ...(streamMaxAge === undefined ? {} : { streamMaxAge }),
      ...(streamMaxLength === undefined ? {} : { streamMaxLength }),
      ...(streamMaxSegmentSize === undefined ? {} : { streamMaxSegmentSize }),
      superStreamEnabled: booleanValue(get('superStream.enable'), false, prefix + 'superStream.enable'),
      superStreamPartitions: integerValue(get('superStream.partitions'), DEFAULT_STREAM_PARTITIONS, prefix + 'superStream.partitions'),
      ...(bindingKeys === undefined ? {} : { superStreamBindingKeys: bindingKeys }),
      ...optionalStringOption(get('producer.name'), prefix + 'producer.name', 'producerName'),
      ...optionalStringOption(get('producer.filterValue'), prefix + 'producer.filterValue', 'producerFilterValue'),
      producerBatchSize: integerValue(get('producer.batchSize'), DEFAULT_PRODUCER_BATCH_SIZE, prefix + 'producer.batchSize'),
      producerSubEntrySize: integerValue(get('producer.subEntrySize'), 1, prefix + 'producer.subEntrySize'),
      producerMaxUnconfirmedMessages: integerValue(get('producer.maxUnconfirmedMessages'), DEFAULT_PRODUCER_MAX_UNCONFIRMED, prefix + 'producer.maxUnconfirmedMessages'),
      producerBatchPublishingDelayMs: integerValue(get('producer.batchPublishingDelay'), DEFAULT_PRODUCER_BATCH_DELAY_MS, prefix + 'producer.batchPublishingDelay', true),
      producerConfirmTimeoutMs: integerValue(get('producer.confirmTimeout'), DEFAULT_PRODUCER_CONFIRM_TIMEOUT_MS / 1_000, prefix + 'producer.confirmTimeout', true) * 1_000,
      producerEnqueueTimeoutMs: integerValue(get('producer.enqueueTimeout'), DEFAULT_PRODUCER_ENQUEUE_TIMEOUT_MS / 1_000, prefix + 'producer.enqueueTimeout', true) * 1_000,
      batchConfirmTimeoutMs: integerValue(get('batchConfirmTimeout'), DEFAULT_BATCH_CONFIRM_TIMEOUT_MS / 1_000, prefix + 'batchConfirmTimeout', true) * 1_000,
      nullValue: stringValue(get('null.value'), prefix + 'null.value') ?? 'default',
      format,
      ...(clientProperties.connection_name === undefined ? {} : { clientId: clientProperties.connection_name }),
    });
  }

  constructor(options: RabbitMqStreamSinkOptions = {}) {
    this.fixedStream = options.stream;
    this.retention = retentionArguments(options.streamMaxAge, options.streamMaxLength, options.streamMaxSegmentSize);
    this.superStreamEnabled = options.superStreamEnabled ?? false;
    this.superStreamPartitions = positiveInteger(options.superStreamPartitions ?? DEFAULT_STREAM_PARTITIONS, 'superStreamPartitions');
    this.superStreamBindingKeys = options.superStreamBindingKeys === undefined
      ? undefined
      : Object.freeze([...options.superStreamBindingKeys]);
    const producerSubEntrySize = positiveInteger(options.producerSubEntrySize ?? 1, 'producerSubEntrySize');
    if (producerSubEntrySize !== 1) {
      throw new ConnectDataError('producer.subEntrySize values above 1 are not supported by the current RabbitMQ Stream client');
    }
    this.producerOptions = Object.freeze({
      ...(options.producerName === undefined ? {} : { name: options.producerName }),
      batchSize: positiveInteger(options.producerBatchSize ?? DEFAULT_PRODUCER_BATCH_SIZE, 'producerBatchSize'),
      ...(options.producerFilterValue === undefined ? {} : { filterValue: options.producerFilterValue }),
    });
    this.producerMaxUnconfirmedMessages = positiveInteger(
      options.producerMaxUnconfirmedMessages ?? DEFAULT_PRODUCER_MAX_UNCONFIRMED,
      'producerMaxUnconfirmedMessages',
    );
    this.producerBatchPublishingDelayMs = nonNegativeInteger(
      options.producerBatchPublishingDelayMs ?? DEFAULT_PRODUCER_BATCH_DELAY_MS,
      'producerBatchPublishingDelayMs',
    );
    this.producerConfirmTimeoutMs = nonNegativeInteger(
      options.producerConfirmTimeoutMs ?? DEFAULT_PRODUCER_CONFIRM_TIMEOUT_MS,
      'producerConfirmTimeoutMs',
    );
    this.producerEnqueueTimeoutMs = nonNegativeInteger(
      options.producerEnqueueTimeoutMs ?? DEFAULT_PRODUCER_ENQUEUE_TIMEOUT_MS,
      'producerEnqueueTimeoutMs',
    );
    this.batchConfirmTimeoutMs = nonNegativeInteger(options.batchConfirmTimeoutMs ?? DEFAULT_BATCH_CONFIRM_TIMEOUT_MS, 'batchConfirmTimeoutMs');
    this.nullValue = options.nullValue ?? 'default';
    this.format = options.format ?? 'json';
    this.streamNameMapper = options.streamNameMapper ?? ((destination) => destination);
    this.lazyInitialization = options.lazyInitialization ?? false;
    this.client = options.client ?? createRabbitMqStreamServerClient(options);
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  async start(): Promise<void> {
    if (this.closed) throw new ConnectDataError('RabbitMQ Stream sink is closed');
    if (this.started) throw new ConnectDataError('RabbitMQ Stream sink has already started');
    this.started = true;
    if (!this.lazyInitialization) await this.ensureConnected();
  }

  async writeBatch(
    records: readonly RabbitMqStreamServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<RabbitMqStreamServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('RabbitMQ Stream sink is closed');
    if (!this.started) throw new ConnectDataError('RabbitMQ Stream sink has not started');
    await this.ensureConnected();

    const grouped = new Map<string, PreparedStreamMessage[]>();
    for (const record of records) {
      const stream = this.fixedStream ?? this.streamNameMapper(destinationOf(record));
      if (stream.length === 0) throw new ConnectDataError('RabbitMQ Stream name mapper returned an empty stream name');
      const group = grouped.get(stream) ?? [];
      group.push(prepareStreamMessage(record, this.nullValue));
      grouped.set(stream, group);
    }

    const producers = await Promise.all([...grouped].map(async ([stream, messages]) => ({
      producer: await this.producerFor(stream),
      messages,
    })));
    let acknowledgementsEnabled = true;
    const errors: unknown[] = [];
    const publishGroups = producers.map(async ({ producer, messages }) => {
      if (messages.length < this.producerOptions.batchSize && this.producerBatchPublishingDelayMs > 0) {
        await delay(this.producerBatchPublishingDelayMs);
      }
      for (let offset = 0; offset < messages.length; offset += this.producerMaxUnconfirmedMessages) {
        const pending = messages.slice(offset, offset + this.producerMaxUnconfirmedMessages);
        const results = await Promise.allSettled(pending.map(async ({ record, content, options }) => {
          await producer.publish(content, options, this.producerEnqueueTimeoutMs, this.producerConfirmTimeoutMs);
          if (acknowledgementsEnabled) acknowledgeRecord?.(record);
        }));
        for (const result of results) {
          if (result.status === 'rejected') errors.push(result.reason);
        }
      }
    });

    try {
      await withTimeout(Promise.all(publishGroups), this.batchConfirmTimeoutMs, 'RabbitMQ Stream batch confirmation');
    } catch (error) {
      acknowledgementsEnabled = false;
      throw error;
    }
    if (errors.length > 0) {
      throw new ConnectDataError(`RabbitMQ Stream failed to confirm ${errors.length} record(s) in the batch`, {
        cause: new AggregateError(errors, 'RabbitMQ Stream publish failed'),
      });
    }
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    const errors: unknown[] = [];
    for (const producer of this.producers.values()) {
      await producer.close().catch((error: unknown) => errors.push(error));
    }
    this.producers.clear();
    await this.client.close().catch((error: unknown) => errors.push(error));
    this.connected = false;
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close RabbitMQ Stream resources');
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async ensureConnected(): Promise<void> {
    if (this.connected) return;
    await this.client.connect();
    this.connected = true;
  }

  private async producerFor(stream: string): Promise<RabbitMqStreamProducer> {
    const existing = this.producers.get(stream);
    if (existing !== undefined) return existing;

    if (this.superStreamEnabled) {
      await this.client.createSuperStream(stream, this.retention, this.superStreamBindingKeys, this.superStreamPartitions);
    } else {
      await this.client.createStream(stream, this.retention);
    }
    const producer = this.superStreamEnabled
      ? await this.client.declareSuperStreamPublisher(stream, this.producerOptions)
      : await this.client.declarePublisher(stream, this.producerOptions);
    this.producers.set(stream, producer);
    return producer;
  }
}

interface PreparedStreamMessage {
  readonly record: RabbitMqStreamServerRecord;
  readonly content: Buffer;
  readonly options: RabbitMqStreamMessageOptions;
}

interface RabbitMqStreamPublishReceipt {
  readonly publishingId: bigint;
  readonly publisherId: number;
  readonly connectionId: string;
}

interface NativeStreamMessageOptions {
  readonly messageProperties: { readonly messageId: string };
  readonly applicationProperties: Record<string, string>;
}

interface NativeStreamPublisher {
  send(content: Buffer, options: NativeStreamMessageOptions): Promise<RabbitMqStreamPublishReceipt>;
  close(): Promise<void>;
}

interface PendingConfirmation {
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
  readonly timer: ReturnType<typeof setTimeout>;
}

class StreamConfirmationTracker {
  private readonly pending = new Map<string, PendingConfirmation>();
  private readonly confirmed = new Set<string>();
  private readonly failures = new Map<string, Error>();

  confirmedByBroker(response: { readonly ok: boolean; readonly publishingIds: readonly bigint[]; readonly publisherId: number }, connectionId: string): void {
    for (const publishingId of response.publishingIds) {
      const key = confirmationKey(connectionId, response.publisherId, publishingId);
      if (response.ok) this.confirm(key);
      else this.fail(key, new ConnectDataError(`RabbitMQ Stream rejected publishing ID ${publishingId}`));
    }
  }

  failedByBroker(publisherId: number, publishingId: bigint, code: number, connectionId: string): void {
    this.fail(
      confirmationKey(connectionId, publisherId, publishingId),
      new ConnectDataError(`RabbitMQ Stream rejected publishing ID ${publishingId} with code ${code}`),
    );
  }

  waitFor(receipt: RabbitMqStreamPublishReceipt, timeoutMs: number): Promise<void> {
    const key = confirmationKey(receipt.connectionId, receipt.publisherId, receipt.publishingId);
    const failure = this.failures.get(key);
    if (failure !== undefined) {
      this.failures.delete(key);
      return Promise.reject(failure);
    }
    if (this.confirmed.delete(key)) return Promise.resolve();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(key);
        reject(new ConnectDataError(`RabbitMQ Stream publish ${receipt.publishingId} was not confirmed within ${timeoutMs} ms`));
      }, timeoutMs);
      this.pending.set(key, {
        resolve: () => {
          clearTimeout(timer);
          resolve();
        },
        reject: (error) => {
          clearTimeout(timer);
          reject(error);
        },
        timer,
      });
    });
  }

  failAll(error: Error): void {
    for (const pending of this.pending.values()) {
      clearTimeout(pending.timer);
      pending.reject(error);
    }
    this.pending.clear();
  }

  private confirm(key: string): void {
    const pending = this.pending.get(key);
    if (pending === undefined) this.confirmed.add(key);
    else {
      this.pending.delete(key);
      pending.resolve();
    }
  }

  private fail(key: string, error: Error): void {
    const pending = this.pending.get(key);
    if (pending === undefined) this.failures.set(key, error);
    else {
      this.pending.delete(key);
      pending.reject(error);
    }
  }
}

function createRabbitMqStreamServerClient(options: RabbitMqStreamSinkOptions): RabbitMqStreamServerClient {
  const tracker = new StreamConfirmationTracker();
  const host = options.connectionHost ?? options.host ?? 'localhost';
  const port = integerValue(options.connectionPort, options.port ?? 5552, 'port');
  const hostname = host;
  const username = options.username ?? 'guest';
  const password = options.password ?? 'guest';
  const virtualHost = options.virtualHost ?? '/';
  const heartbeat = nonNegativeInteger(options.heartbeatSeconds ?? DEFAULT_HEARTBEAT_SECONDS, 'heartbeatSeconds');
  const rpcTimeoutMs = positiveInteger(options.rpcTimeoutMs ?? DEFAULT_RPC_TIMEOUT_MS, 'rpcTimeoutMs');
  const maxFrameSize = nonNegativeInteger(options.maxFrameSize ?? 0, 'maxFrameSize');
  const connectionName = options.clientProperties?.connection_name ?? options.clientId ?? 'rabbitmq-stream';

  const clientParams: ClientParams = {
    hostname,
    port,
    username,
    password,
    vhost: virtualHost,
    heartbeat,
    socketTimeout: rpcTimeoutMs,
    addressResolver: { enabled: true, endpoint: { host, port } },
    connectionName,
    listeners: {
      publish_confirm: (response, connectionId) => tracker.confirmedByBroker(response, connectionId),
      publish_error: (response, connectionId) => tracker.failedByBroker(
        response.publisherId,
        response.publishingError.publishingId,
        response.publishingError.code,
        connectionId,
      ),
    },
  };
  if (maxFrameSize > 0) clientParams.frameMax = maxFrameSize;
  if (options.tlsEnabled) clientParams.ssl = makeTlsOptions(options);

  let client: Client | undefined;
  let restartOperation: Promise<void> | undefined;
  let closing = false;
  const restart = (): void => {
    if (closing || client === undefined || restartOperation !== undefined) return;
    restartOperation = client.restart()
      .catch((error: unknown) => {
        tracker.failAll(error instanceof Error ? error : new Error(String(error)));
      })
      .finally(() => {
        restartOperation = undefined;
      });
  };
  clientParams.listeners = {
    ...clientParams.listeners,
    connection_closed: () => restart(),
  };

  const activeClient = (): Client => {
    if (client === undefined) throw new ConnectDataError('RabbitMQ Stream client is not connected');
    return client;
  };
  const wrapPublisher = (publisher: NativeStreamPublisher): RabbitMqStreamProducer => ({
    async publish(content, messageOptions, enqueueTimeoutMs, confirmTimeoutMs): Promise<void> {
      const nativeOptions: NativeStreamMessageOptions = {
        messageProperties: { messageId: messageOptions.messageProperties.messageId },
        applicationProperties: { ...messageOptions.applicationProperties },
      };
      const receipt = await withTimeout(publisher.send(content, nativeOptions), enqueueTimeoutMs, 'RabbitMQ Stream enqueue');
      await tracker.waitFor(receipt, confirmTimeoutMs);
    },
    close: () => publisher.close(),
  });

  return {
    async connect(): Promise<void> {
      if (client !== undefined) return;
      client = await rabbitStream.connect(clientParams);
    },
    async createStream(stream, retention): Promise<void> {
      await activeClient().createStream({ stream, arguments: { ...retention } });
    },
    async createSuperStream(stream, retention, bindingKeys, partitions): Promise<void> {
      await activeClient().createSuperStream({ streamName: stream, arguments: { ...retention } }, bindingKeys === undefined ? undefined : [...bindingKeys], partitions);
    },
    async declarePublisher(stream, producerOptions): Promise<RabbitMqStreamProducer> {
      const filter = filterFunction(producerOptions.filterValue);
      const publisherParams: Parameters<Client['declarePublisher']>[0] = {
        stream,
        maxChunkLength: producerOptions.batchSize,
        ...(producerOptions.name === undefined ? {} : { publisherRef: producerOptions.name }),
      };
      const publisher = await activeClient().declarePublisher(publisherParams, filter);
      return wrapPublisher(publisher);
    },
    async declareSuperStreamPublisher(stream, producerOptions): Promise<RabbitMqStreamProducer> {
      const filter = filterFunction(producerOptions.filterValue);
      const publisherParams: Parameters<Client['declareSuperStreamPublisher']>[0] = {
        superStream: stream,
        routingStrategy: 'key',
        ...(producerOptions.name === undefined ? {} : { publisherRef: producerOptions.name }),
        ...(filter === undefined ? {} : { filter }),
      };
      const publisher = await activeClient().declareSuperStreamPublisher(
        publisherParams,
        (_content, messageOptions) => messageOptions.messageProperties?.messageId,
      );
      return wrapPublisher(publisher);
    },
    async close(): Promise<void> {
      closing = true;
      tracker.failAll(new ConnectDataError('RabbitMQ Stream client closed before confirmation'));
      const current = client;
      client = undefined;
      if (current !== undefined) await current.close();
    },
  };
}

function filterFunction(filterValue: string | undefined): Parameters<Client['declarePublisher']>[1] {
  if (filterValue === undefined) return undefined;
  return (message) => {
    const value = message.applicationProperties?.[filterValue];
    return value === undefined ? undefined : String(value);
  };
}

function makeTlsOptions(options: RabbitMqStreamSinkOptions): NonNullable<ClientParams['ssl']> {
  const tls: Record<string, unknown> = {};
  const keyStoreType = normalizeStoreType(options.tlsKeyStoreType, 'tls.keyStore.type');
  const trustStoreType = normalizeStoreType(options.tlsTrustStoreType, 'tls.trustStore.type');

  if (keyStoreType !== undefined) {
    if (keyStoreType === 'PEM') {
      if (options.tlsKeyStoreCertificateFilePath === undefined || options.tlsKeyStoreKeyFilePath === undefined) {
        throw new ConnectDataError('tls.keyStore.certificateFilePath and tls.keyStore.keyFilePath are required for PEM');
      }
      tls.cert = readFileSync(options.tlsKeyStoreCertificateFilePath, 'utf8');
      tls.key = readFileSync(options.tlsKeyStoreKeyFilePath, 'utf8');
      if (options.tlsKeyStorePassword !== undefined) tls.passphrase = options.tlsKeyStorePassword;
    } else {
      if (options.tlsKeyStoreFilePath === undefined) {
        throw new ConnectDataError(`tls.keyStore.filePath is required for ${keyStoreType}`);
      }
      const entries = readKeyStore(options.tlsKeyStoreFilePath, options.tlsKeyStorePassword);
      const entry = Object.values(entries).find((candidate) => candidate.cert !== undefined && candidate.key !== undefined);
      if (entry?.cert === undefined || entry.key === undefined) {
        throw new ConnectDataError(`No private key and certificate entry was found in ${options.tlsKeyStoreFilePath}`);
      }
      tls.cert = entry.cert;
      tls.key = entry.key;
    }
  }

  if (trustStoreType !== undefined) {
    if (options.tlsTrustStoreFilePath === undefined) {
      throw new ConnectDataError(`tls.trustStore.filePath is required when tls.trustStore.type is ${trustStoreType}`);
    }
    if (trustStoreType === 'PEM') {
      tls.ca = readFileSync(options.tlsTrustStoreFilePath, 'utf8');
    } else {
      const entries = readKeyStore(options.tlsTrustStoreFilePath, options.tlsTrustStorePassword);
      const authorities = Object.values(entries).flatMap((entry) => entry.ca === undefined ? [] : [entry.ca]);
      if (authorities.length === 0) {
        throw new ConnectDataError(`No trusted certificate entries were found in ${options.tlsTrustStoreFilePath}`);
      }
      tls.ca = authorities;
    }
  }

  if (!(options.tlsVerifyHostname ?? false)) tls.checkServerIdentity = () => undefined;
  return tls as NonNullable<ClientParams['ssl']>;
}

function readKeyStore(path: string, password: string | undefined): JksResult {
  try {
    return javaKeyStore.toPem(readFileSync(path), password ?? '');
  } catch (error) {
    throw new ConnectDataError(`Could not read RabbitMQ TLS key store '${path}'`, { cause: error });
  }
}

function normalizeStoreType(value: string | undefined, name: string): 'PEM' | 'PKCS12' | 'JKS' | undefined {
  if (value === undefined) return undefined;
  const normalized = value.toUpperCase();
  if (normalized !== 'PEM' && normalized !== 'PKCS12' && normalized !== 'JKS') {
    throw new ConnectDataError(`${name} must be PEM, PKCS12, or JKS`);
  }
  return normalized;
}

function prepareStreamMessage(record: RabbitMqStreamServerRecord, nullValue: string): PreparedStreamMessage {
  const key = stringValueOf(recordKey(record), 'RabbitMQ Stream message key');
  const value = record instanceof EngineChangeEvent ? record.value : record.value;
  const content = messageBytes(value ?? nullValue);
  const applicationProperties: Record<string, string> = {};
  const headers: readonly RecordHeader[] | readonly { readonly key: string; readonly value: unknown }[] = record.headers;
  for (const header of headers) {
    applicationProperties[header.key] = stringValueOf(header.value, `RabbitMQ Stream header '${header.key}'`);
  }
  return {
    record,
    content,
    options: Object.freeze({
      messageProperties: Object.freeze({ messageId: key }),
      applicationProperties: Object.freeze(applicationProperties),
    }),
  };
}

function destinationOf(record: RabbitMqStreamServerRecord): string {
  const destination = record instanceof EngineChangeEvent ? record.destination : record.topic;
  if (destination === null || destination.length === 0) throw new ConnectDataError('RabbitMQ Stream output requires each record to have a destination');
  return destination;
}

function recordKey(record: RabbitMqStreamServerRecord): unknown {
  return record instanceof EngineChangeEvent ? record.key : record.key;
}

function stringValueOf(value: unknown, name: string): string {
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a serialized string`);
  return value;
}

function messageBytes(value: unknown): Buffer {
  if (typeof value === 'string') return Buffer.from(value, 'utf8');
  if (value instanceof Uint8Array) return Buffer.from(value);
  throw new ConnectDataError(`Unexpected RabbitMQ Stream message data type '${value === null ? 'null' : typeof value}'`);
}

function retentionArguments(maxAge: string | undefined, maxLength: string | undefined, maxSegmentSize: string | undefined): RabbitMqStreamRetentionArguments {
  const retention: {
    'max-age'?: string;
    'max-length-bytes'?: number;
    'stream-max-segment-size-bytes'?: number;
  } = {};
  if (maxAge !== undefined) retention['max-age'] = maxAgeToRabbitValue(maxAge);
  if (maxLength !== undefined) retention['max-length-bytes'] = byteCapacity(maxLength, 'stream.maxLength');
  if (maxSegmentSize !== undefined) retention['stream-max-segment-size-bytes'] = byteCapacity(maxSegmentSize, 'stream.maxSegmentSize');
  return Object.freeze(retention);
}

function maxAgeToRabbitValue(value: string): string {
  const match = /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$/i.exec(value);
  if (match === null || !match.slice(1).some((part) => part !== undefined)) {
    throw new ConnectDataError(`stream.maxAge must be an ISO-8601 duration: ${value}`);
  }
  const days = Number(match[1] ?? 0);
  const hours = Number(match[2] ?? 0);
  const minutes = Number(match[3] ?? 0);
  const seconds = Number(match[4] ?? 0);
  const totalSeconds = days * 86_400 + hours * 3_600 + minutes * 60 + seconds;
  if (!Number.isFinite(totalSeconds) || totalSeconds <= 0) throw new ConnectDataError('stream.maxAge must be a positive duration');
  if (seconds === 0 && minutes === 0 && hours === 0) return `${days}D`;
  if (seconds === 0 && minutes === 0 && days === 0) return `${hours}h`;
  if (seconds === 0 && hours === 0 && days === 0) return `${minutes}m`;
  return `${Math.ceil(totalSeconds)}s`;
}

function byteCapacity(value: string, name: string): number {
  const match = /^(\d+)(kb|mb|gb|tb)?$/i.exec(value);
  if (match === null) throw new ConnectDataError(`${name} must be a byte count or a whole number with KB, MB, GB, or TB`);
  const size = Number(match[1]);
  const multipliers: Readonly<Record<string, number>> = {
    '': 1,
    kb: 1_000,
    mb: 1_000_000,
    gb: 1_000_000_000,
    tb: 1_000_000_000_000,
  };
  const bytes = size * multipliers[(match[2] ?? '').toLowerCase()]!;
  if (!Number.isSafeInteger(bytes)) throw new ConnectDataError(`${name} exceeds the safe integer range`);
  return bytes;
}

function confirmationKey(connectionId: string, publisherId: number, publishingId: bigint): string {
  return `${connectionId}:${publisherId}:${publishingId}`;
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, operation: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([
    promise,
    new Promise<T>((_resolve, reject) => {
      timer = setTimeout(() => reject(new ConnectDataError(`${operation} timed out after ${timeoutMs} ms`)), timeoutMs);
    }),
  ]).finally(() => {
    if (timer !== undefined) clearTimeout(timer);
  });
}

function configValue(config: ConnectorConfig, name: string): unknown {
  const direct = config[name];
  if (direct !== undefined) return direct;
  const folded = name.toLowerCase();
  const match = Object.keys(config).find((key) => key.toLowerCase() === folded);
  return match === undefined ? undefined : config[match];
}

function propertySubset(config: ConnectorConfig, prefix: string): Readonly<Record<string, string>> {
  const lowerPrefix = prefix.toLowerCase();
  const properties: Record<string, string> = {};
  for (const [key, value] of Object.entries(config)) {
    if (!key.toLowerCase().startsWith(lowerPrefix)) continue;
    if (typeof value !== 'string') throw new ConnectDataError(`${key} must be a string`);
    properties[key.slice(prefix.length)] = value;
  }
  return Object.freeze(properties);
}

function stringValue(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function optionalStringOption(value: unknown, name: string, option: keyof RabbitMqStreamSinkOptions): Partial<RabbitMqStreamSinkOptions> {
  const result = stringValue(value, name);
  return result === undefined ? {} : { [option]: result };
}

function integerValue(value: unknown, defaultValue: number, name: string, allowZero = false): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  return allowZero ? nonNegativeInteger(result, name) : positiveInteger(result, name);
}

function optionalIntegerValue(value: unknown, name: string): number | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  return nonNegativeInteger(Number(value), name);
}

function booleanValue(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined || value === null || value === '') return defaultValue;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new ConnectDataError(`${name} must be a boolean`);
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return value;
}

function nonNegativeInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return value;
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
