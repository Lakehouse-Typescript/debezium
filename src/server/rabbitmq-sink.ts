/// <reference lib="esnext.disposable" preserve="true" />
import { readFileSync } from 'node:fs';
import { optionalDependency } from '../core/optional-dependency.js';
import type { ChannelModel, ConfirmChannel, Options, RecoveryOptions, RecoveringChannelModel, SocketOptions } from 'amqplib';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { EngineChangeEvent, engineFormatSelectionFromConfig, type EngineFormatSelection, type EngineSerializationFormat } from '../engine/record-format.js';
import { SourceRecord, type RecordHeader } from '../connect/record.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

const optionalAmqplib = optionalDependency<typeof import('amqplib')>('amqplib');

export type RabbitMqServerRecord = SourceRecord | EngineChangeEvent;
export type RabbitMqRoutingKeySource = 'static' | 'topic' | 'key';

export interface RabbitMqPublishOptions {
  readonly deliveryMode: number;
  readonly headers: Readonly<Record<string, unknown>>;
}

export interface RabbitMqServerClient {
  connect(): Promise<void>;
  assertQueue(queue: string, durable: boolean): Promise<void>;
  publish(exchange: string, routingKey: string, content: Buffer, options: RabbitMqPublishOptions): boolean;
  waitForDrain(timeoutMs: number): Promise<void>;
  waitForConfirms(timeoutMs: number): Promise<void>;
  close(): Promise<void>;
}

export interface RabbitMqServerSinkOptions {
  readonly host?: string;
  readonly port?: number;
  readonly username?: string;
  readonly password?: string;
  readonly virtualHost?: string;
  readonly heartbeatSeconds?: number;
  readonly connectionTimeoutMs?: number;
  readonly frameMax?: number;
  readonly channelMax?: number;
  readonly automaticRecoveryEnabled?: boolean;
  readonly networkRecoveryIntervalMs?: number;
  readonly clientProperties?: Readonly<Record<string, unknown>>;
  readonly tlsEnabled?: boolean;
  readonly tlsVerifyHostname?: boolean;
  readonly tlsCaFilePath?: string;
  readonly tlsCertificateFilePath?: string;
  readonly tlsKeyFilePath?: string;
  readonly tlsKeyFilePassword?: string;
  readonly tlsKeyStoreFilePath?: string;
  readonly tlsKeyStorePassword?: string;
  readonly exchange?: string;
  readonly routingKey?: string;
  readonly routingKeySource?: string;
  readonly autoCreateRoutingKey?: boolean;
  readonly routingKeyDurable?: boolean;
  readonly deliveryMode?: number;
  readonly ackTimeoutMs?: number;
  readonly nullValue?: string;
  readonly format?: EngineSerializationFormat;
  readonly streamNameMapper?: (destination: string) => string;
  readonly client?: RabbitMqServerClient;
}

const DEFAULT_ACK_TIMEOUT_MS = 30_000;
const DEFAULT_CONNECTION_TIMEOUT_MS = 60_000;
const DEFAULT_NETWORK_RECOVERY_INTERVAL_MS = 5_000;

/** Publishes Debezium Server events to RabbitMQ exchanges using AMQP publisher confirms. */
export class RabbitMqServerSink implements DebeziumServerSink<RabbitMqServerRecord> {
  private readonly client: RabbitMqServerClient;
  private readonly exchange: string;
  private readonly routingKey: string;
  private readonly routingKeySource: string;
  private readonly autoCreateRoutingKey: boolean;
  private readonly routingKeyDurable: boolean;
  private readonly deliveryMode: number;
  private readonly ackTimeoutMs: number;
  private readonly nullValue: string;
  private readonly format: EngineSerializationFormat;
  private readonly streamNameMapper: (destination: string) => string;
  private started = false;
  private closed = false;

  static fromConfig(config: ConnectorConfig): RabbitMqServerSink {
    const prefix = 'debezium.sink.rabbitmq.';
    const connectionPrefix = prefix + 'connection.';
    const get = (name: string): unknown => configValue(config, prefix + name);
    const connection = (name: string): unknown => configValue(config, connectionPrefix + name);
    const clientProperties = parseObject(connection('clientProperties'), connectionPrefix + 'clientProperties');
    const frameMax = optionalIntegerValue(connection('requestedFrameMax'), connectionPrefix + 'requestedFrameMax');
    const channelMax = optionalIntegerValue(connection('requestedChannelMax'), connectionPrefix + 'requestedChannelMax');
    const format = engineFormatSelectionFromConfig(config)?.value ?? 'json';

    return new RabbitMqServerSink({
      host: stringValue(connection('host'), connectionPrefix + 'host') ?? 'localhost',
      port: integerValue(connection('port'), 5672, connectionPrefix + 'port'),
      username: stringValue(connection('username'), connectionPrefix + 'username') ?? 'guest',
      password: stringValue(connection('password'), connectionPrefix + 'password') ?? 'guest',
      virtualHost: stringValue(connection('virtualHost'), connectionPrefix + 'virtualHost') ?? '/',
      heartbeatSeconds: integerValue(connection('requestedHeartbeat'), 60, connectionPrefix + 'requestedHeartbeat', true),
      connectionTimeoutMs: integerValue(connection('connectionTimeout'), DEFAULT_CONNECTION_TIMEOUT_MS, connectionPrefix + 'connectionTimeout', true),
      ...(frameMax === undefined ? {} : { frameMax }),
      ...(channelMax === undefined ? {} : { channelMax }),
      automaticRecoveryEnabled: booleanValue(connection('automaticRecoveryEnabled'), true, connectionPrefix + 'automaticRecoveryEnabled'),
      networkRecoveryIntervalMs: integerValue(connection('networkRecoveryInterval'), DEFAULT_NETWORK_RECOVERY_INTERVAL_MS, connectionPrefix + 'networkRecoveryInterval'),
      ...(clientProperties === undefined ? {} : { clientProperties }),
      tlsEnabled: booleanValue(connection('ssl.enabled'), false, connectionPrefix + 'ssl.enabled'),
      tlsVerifyHostname: booleanValue(connection('ssl.verify.hostname'), false, connectionPrefix + 'ssl.verify.hostname'),
      ...optionalStringOption(connection('ssl.trustStore'), connectionPrefix + 'ssl.trustStore', 'tlsCaFilePath'),
      ...optionalStringOption(connection('ssl.certificateFilePath'), connectionPrefix + 'ssl.certificateFilePath', 'tlsCertificateFilePath'),
      ...optionalStringOption(connection('ssl.keyFilePath'), connectionPrefix + 'ssl.keyFilePath', 'tlsKeyFilePath'),
      ...optionalStringOption(connection('ssl.keyFilePassword'), connectionPrefix + 'ssl.keyFilePassword', 'tlsKeyFilePassword'),
      ...optionalStringOption(connection('ssl.keyStore'), connectionPrefix + 'ssl.keyStore', 'tlsKeyStoreFilePath'),
      ...optionalStringOption(connection('ssl.keyStorePassword'), connectionPrefix + 'ssl.keyStorePassword', 'tlsKeyStorePassword'),
      exchange: stringValue(get('exchange'), prefix + 'exchange') ?? '',
      routingKey: stringValue(get('routingKey'), prefix + 'routingKey') ?? '',
      routingKeySource: stringValue(get('routingKey.source'), prefix + 'routingKey.source') ?? 'static',
      autoCreateRoutingKey: booleanValue(get('autoCreateRoutingKey'), false, prefix + 'autoCreateRoutingKey'),
      routingKeyDurable: booleanValue(get('routingKeyDurable'), true, prefix + 'routingKeyDurable'),
      deliveryMode: integerValue(get('deliveryMode'), 2, prefix + 'deliveryMode'),
      ackTimeoutMs: integerValue(get('ackTimeout'), DEFAULT_ACK_TIMEOUT_MS, prefix + 'ackTimeout', true),
      nullValue: stringValue(get('null.value'), prefix + 'null.value') ?? 'default',
      format,
    });
  }

  constructor(options: RabbitMqServerSinkOptions = {}) {
    this.exchange = options.exchange ?? '';
    this.routingKey = options.routingKey ?? '';
    this.routingKeySource = options.routingKeySource ?? 'static';
    this.autoCreateRoutingKey = options.autoCreateRoutingKey ?? false;
    this.routingKeyDurable = options.routingKeyDurable ?? true;
    this.deliveryMode = integerValue(options.deliveryMode, 2, 'deliveryMode');
    if (this.deliveryMode !== 1 && this.deliveryMode !== 2) {
      throw new ConnectDataError('deliveryMode must be 1 or 2');
    }
    this.ackTimeoutMs = nonNegativeInteger(options.ackTimeoutMs ?? DEFAULT_ACK_TIMEOUT_MS, 'ackTimeoutMs');
    this.nullValue = options.nullValue ?? 'default';
    this.format = options.format ?? 'json';
    this.streamNameMapper = options.streamNameMapper ?? ((destination) => destination);
    this.client = options.client ?? createRabbitMqServerClient(options);
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.format === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.format, header: 'json' };
  }

  async start(): Promise<void> {
    if (this.closed) throw new ConnectDataError('RabbitMQ server sink is closed');
    if (this.started) throw new ConnectDataError('RabbitMQ server sink has already started');
    await this.client.connect();
    this.started = true;
  }

  async writeBatch(
    records: readonly RabbitMqServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<RabbitMqServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('RabbitMQ server sink is closed');
    if (!this.started) throw new ConnectDataError('RabbitMQ server sink has not started');

    for (const record of records) {
      const destination = destinationOf(record);
      const mappedDestination = this.streamNameMapper(destination);
      if (mappedDestination.length === 0) throw new ConnectDataError('RabbitMQ stream name mapper returned an empty destination');
      const exchange = this.exchange.length === 0 ? mappedDestination : this.exchange;
      const routingKey = this.routingKeyFor(record, mappedDestination);

      if (this.autoCreateRoutingKey && this.routingKeySource === 'topic') {
        await this.client.assertQueue(routingKey, this.routingKeyDurable);
      }

      const content = messageBytes(valueOf(record) ?? this.nullValue);
      const accepted = this.client.publish(exchange, routingKey, content, {
        deliveryMode: this.deliveryMode,
        headers: messageHeaders(record),
      });
      if (!accepted) await this.client.waitForDrain(this.ackTimeoutMs);
    }

    await this.client.waitForConfirms(this.ackTimeoutMs);
    for (const record of records) acknowledgeRecord?.(record);
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.started = false;
    await this.client.close();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private routingKeyFor(record: RabbitMqServerRecord, destination: string): string {
    switch (this.routingKeySource) {
      case 'static':
        return this.routingKey;
      case 'topic':
        return destination;
      case 'key':
        return stringOrBytes(recordKey(record), 'RabbitMQ routing key');
      default:
        return '';
    }
  }
}

function createRabbitMqServerClient(options: RabbitMqServerSinkOptions): RabbitMqServerClient {
  const host = options.host ?? 'localhost';
  const port = integerValue(options.port, 5672, 'port');
  const username = options.username ?? 'guest';
  const password = options.password ?? 'guest';
  const virtualHost = options.virtualHost ?? '/';
  const connectionTimeoutMs = nonNegativeInteger(options.connectionTimeoutMs ?? DEFAULT_CONNECTION_TIMEOUT_MS, 'connectionTimeoutMs');
  const heartbeatSeconds = nonNegativeInteger(options.heartbeatSeconds ?? 60, 'heartbeatSeconds');
  const networkRecoveryIntervalMs = positiveInteger(options.networkRecoveryIntervalMs ?? DEFAULT_NETWORK_RECOVERY_INTERVAL_MS, 'networkRecoveryIntervalMs');
  const automaticRecoveryEnabled = options.automaticRecoveryEnabled ?? true;

  const connectOptions: Options.Connect = {
    protocol: options.tlsEnabled ? 'amqps' : 'amqp',
    hostname: host,
    port,
    username,
    password,
    vhost: virtualHost,
    heartbeat: heartbeatSeconds,
  };
  if (options.frameMax !== undefined) connectOptions.frameMax = nonNegativeInteger(options.frameMax, 'frameMax');
  if (options.channelMax !== undefined) connectOptions.channelMax = nonNegativeInteger(options.channelMax, 'channelMax');

  const socketOptions: SocketOptions & { recovery?: RecoveryOptions | true } = {
    timeout: connectionTimeoutMs,
    keepAlive: true,
    noDelay: true,
    ...(options.clientProperties === undefined ? {} : { clientProperties: { ...options.clientProperties } }),
  };
  if (options.tlsEnabled) applyTlsOptions(socketOptions, options);

  const knownQueues = new Map<string, boolean>();
  if ((options.autoCreateRoutingKey ?? false) && (options.routingKeySource ?? 'static') !== 'topic') {
    knownQueues.set(options.routingKey ?? '', options.routingKeyDurable ?? true);
  }

  let connection: ChannelModel | RecoveringChannelModel | undefined;
  let channel: ConfirmChannel | undefined;

  const setup = async (model: ChannelModel): Promise<void> => {
    const createdChannel = await model.createConfirmChannel();
    createdChannel.on('error', () => {});
    createdChannel.on('handler-error', () => {});
    channel = createdChannel;
    for (const [queue, durable] of knownQueues) {
      await createdChannel.assertQueue(queue, { durable, exclusive: false, autoDelete: false });
    }
  };

  if (automaticRecoveryEnabled) {
    const recoveryOptions: RecoveryOptions = {
      initialDelay: networkRecoveryIntervalMs,
      maxDelay: networkRecoveryIntervalMs,
      maxRetries: Infinity,
      initialMaxRetries: 0,
      waitForConnect: false,
      setup,
    };
    socketOptions.recovery = recoveryOptions;
  }

  const activeChannel = (): ConfirmChannel => {
    if (channel === undefined) throw new ConnectDataError('RabbitMQ confirm channel is not connected');
    return channel;
  };

  return {
    async connect(): Promise<void> {
      if (automaticRecoveryEnabled) {
        const recoveringConnection = await optionalAmqplib.connect(connectOptions, socketOptions as SocketOptions & { recovery: RecoveryOptions });
        recoveringConnection.on('error', () => {});
        recoveringConnection.on('handler-error', () => {});
        connection = recoveringConnection;
        await recoveringConnection.waitForConnect();
      } else {
        const directConnection = await optionalAmqplib.connect(connectOptions, socketOptions);
        directConnection.on('error', () => {});
        directConnection.on('handler-error', () => {});
        const connectedChannel = await directConnection.createConfirmChannel();
        connectedChannel.on('error', () => {});
        connectedChannel.on('handler-error', () => {});
        connection = directConnection;
        channel = connectedChannel;
        for (const [queue, durable] of knownQueues) {
          await connectedChannel.assertQueue(queue, { durable, exclusive: false, autoDelete: false });
        }
      }
    },
    async assertQueue(queue: string, durable: boolean): Promise<void> {
      knownQueues.set(queue, durable);
      await waitUntilConnected(connection);
      await activeChannel().assertQueue(queue, { durable, exclusive: false, autoDelete: false });
    },
    publish(exchange: string, routingKey: string, content: Buffer, publishOptions: RabbitMqPublishOptions): boolean {
      return activeChannel().publish(exchange, routingKey, content, {
        deliveryMode: publishOptions.deliveryMode,
        headers: { ...publishOptions.headers },
      });
    },
    async waitForDrain(timeoutMs: number): Promise<void> {
      await waitForChannelDrain(activeChannel(), timeoutMs);
    },
    async waitForConfirms(timeoutMs: number): Promise<void> {
      await waitUntilConnected(connection);
      await withTimeout(activeChannel().waitForConfirms(), timeoutMs, 'RabbitMQ publisher confirm');
    },
    async close(): Promise<void> {
      channel = undefined;
      const currentConnection = connection;
      connection = undefined;
      if (currentConnection !== undefined) await currentConnection.close();
    },
  };
}

function applyTlsOptions(socketOptions: SocketOptions, options: RabbitMqServerSinkOptions): void {
  const caPath = options.tlsCaFilePath;
  const certificatePath = options.tlsCertificateFilePath;
  const keyPath = options.tlsKeyFilePath;
  const keyStorePath = options.tlsKeyStoreFilePath;
  if (caPath !== undefined) socketOptions.ca = readFileSync(caPath);
  if (keyStorePath !== undefined) {
    socketOptions.pfx = readFileSync(keyStorePath);
    if (options.tlsKeyStorePassword !== undefined) socketOptions.passphrase = options.tlsKeyStorePassword;
  } else {
    if (certificatePath !== undefined) socketOptions.cert = readFileSync(certificatePath);
    if (keyPath !== undefined) socketOptions.key = readFileSync(keyPath);
    if (options.tlsKeyFilePassword !== undefined) socketOptions.passphrase = options.tlsKeyFilePassword;
  }
  if (!(options.tlsVerifyHostname ?? false)) socketOptions.checkServerIdentity = () => undefined;
}

async function waitUntilConnected(connection: ChannelModel | RecoveringChannelModel | undefined): Promise<void> {
  if (connection !== undefined && 'waitForConnect' in connection) await connection.waitForConnect();
}

function waitForChannelDrain(channel: ConfirmChannel, timeoutMs: number): Promise<void> {
  return new Promise((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const cleanup = (): void => {
      if (timer !== undefined) clearTimeout(timer);
      channel.off('drain', onDrain);
      channel.off('error', onError);
      channel.off('close', onClose);
    };
    const onDrain = (): void => {
      cleanup();
      resolve();
    };
    const onError = (error: Error): void => {
      cleanup();
      reject(error);
    };
    const onClose = (): void => {
      cleanup();
      reject(new ConnectDataError('RabbitMQ channel closed before its write buffer drained'));
    };
    channel.once('drain', onDrain);
    channel.once('error', onError);
    channel.once('close', onClose);
    timer = setTimeout(() => {
      cleanup();
      reject(new ConnectDataError(`RabbitMQ write buffer did not drain within ${timeoutMs} ms`));
    }, timeoutMs);
  });
}

async function withTimeout<T>(promise: Promise<T>, timeoutMs: number, operation: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<T>((_resolve, reject) => {
        timer = setTimeout(() => reject(new ConnectDataError(`${operation} timed out after ${timeoutMs} ms`)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function destinationOf(record: RabbitMqServerRecord): string {
  const destination = record instanceof EngineChangeEvent ? record.destination : record.topic;
  if (destination === null || destination.length === 0) {
    throw new ConnectDataError('RabbitMQ output requires each source record to have a destination');
  }
  return destination;
}

function valueOf(record: RabbitMqServerRecord): unknown {
  return record instanceof EngineChangeEvent ? record.value : record.value;
}

function recordKey(record: RabbitMqServerRecord): unknown {
  return record instanceof EngineChangeEvent ? record.key : record.key;
}

function messageBytes(value: unknown): Buffer {
  if (typeof value === 'string') return Buffer.from(value, 'utf8');
  if (value instanceof Uint8Array) return Buffer.from(value);
  throw new ConnectDataError(`Unexpected RabbitMQ message data type '${value === null ? 'null' : typeof value}'`);
}

function stringOrBytes(value: unknown, name: string): string {
  if (value === null || value === undefined) return '';
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  throw new ConnectDataError(`${name} must be a serialized string or byte array`);
}

function messageHeaders(record: RabbitMqServerRecord): Readonly<Record<string, unknown>> {
  const headers: Record<string, unknown> = {};
  const recordHeaders: readonly RecordHeader[] | readonly { readonly key: string; readonly value: unknown }[] = record.headers;
  for (const header of recordHeaders) headers[header.key] = header.value ?? null;
  return Object.freeze(headers);
}

function configValue(config: ConnectorConfig, name: string): unknown {
  const exact = config[name];
  if (exact !== undefined) return exact;
  const foldedName = name.toLowerCase();
  const key = Object.keys(config).find((candidate) => candidate.toLowerCase() === foldedName);
  return key === undefined ? undefined : config[key];
}

function stringValue(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function optionalStringOption(value: unknown, name: string, option: keyof RabbitMqServerSinkOptions): Partial<RabbitMqServerSinkOptions> {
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

function parseObject(value: unknown, name: string): Readonly<Record<string, unknown>> | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value === 'object' && !Array.isArray(value)) return Object.freeze({ ...(value as Record<string, unknown>) });
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a JSON object`);
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    throw new ConnectDataError(`${name} must be valid JSON`, { cause: error });
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new ConnectDataError(`${name} must be a JSON object`);
  }
  return Object.freeze({ ...(parsed as Record<string, unknown>) });
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return value;
}

function nonNegativeInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return value;
}
