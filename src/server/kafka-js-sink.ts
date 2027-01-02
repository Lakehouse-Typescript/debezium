/// <reference lib="esnext.disposable" preserve="true" />
import { KafkaDelivery } from '../connect/kafka-delivery.js';
import {
  Kafka,
  type IHeaders,
  type KafkaConfig,
  type Message,
  type Producer,
  type ProducerBatch,
  type ProducerConfig,
  type TopicMessages,
} from 'kafkajs';
import { ConnectDataError } from '../connect/data.js';
import type { ConnectorConfig } from '../connect/connector.js';
import {
  fromConnectDataAsync,
  fromConnectHeaderAsync,
  JsonConverter,
  type Converter,
  type HeaderConverter,
} from '../connect/converter.js';
import {
  createConnectConverterSet,
  ConverterRegistry,
} from '../connect/converter-registry.js';
import { SourceRecord } from '../connect/record.js';
import type { SourceConversionHandler } from '../connect/source-worker.js';
import {
  createBuiltInKafkaProducerInterceptorRegistry,
  KafkaProducerInterceptorRegistry,
  type KafkaProducerInterceptor,
  type KafkaProducerRecord,
} from '../connect/producer-interceptor.js';
import { EngineChangeEvent } from '../engine/record-format.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

export type KafkaJsServerRecord = SourceRecord | EngineChangeEvent;

const DEFAULT_MAX_BATCH_BYTES = 900 * 1024;

export interface KafkaJsServerSinkOptions {
  readonly kafka: KafkaConfig;
  readonly producer?: ProducerConfig;
  readonly send?: Omit<ProducerBatch, 'topicMessages'>;
  /** Estimated maximum bytes per send. An oversized individual record is sent on its own. */
  readonly maxBatchBytes?: number;
  readonly keyConverter?: Converter;
  readonly valueConverter?: Converter;
  readonly headerConverter?: HeaderConverter;
  readonly converterConfig?: Readonly<Record<string, unknown>>;
  readonly converterRegistry?: ConverterRegistry;
  readonly producerInterceptorClasses?: readonly string[];
  readonly producerInterceptorConfig?: Readonly<Record<string, unknown>>;
  readonly producerInterceptorRegistry?: KafkaProducerInterceptorRegistry;
}

export function createKafkaJsServerSinkFromConfig(config: ConnectorConfig): KafkaJsServerSink {
  const prefix = 'debezium.sink.kafka.producer.';
  const get = (name: string): string | undefined => optionalString(config[prefix + name], prefix + name);
  const bootstrapServers = get('bootstrap.servers');
  if (bootstrapServers === undefined || bootstrapServers.trim().length === 0) {
    throw new ConnectDataError(`${prefix}bootstrap.servers is required`);
  }
  const brokers = bootstrapServers.split(',').map((broker) => broker.trim()).filter((broker) => broker.length > 0);
  if (brokers.length === 0) throw new ConnectDataError(`${prefix}bootstrap.servers must contain a broker`);

  const kafka: KafkaConfig = {
    brokers,
    ...(get('client.id') === undefined ? {} : { clientId: get('client.id')! }),
    ...(get('request.timeout.ms') === undefined ? {} : { requestTimeout: positiveNumber(get('request.timeout.ms')!, `${prefix}request.timeout.ms`) }),
    ...(get('connection.timeout.ms') === undefined ? {} : { connectionTimeout: positiveNumber(get('connection.timeout.ms')!, `${prefix}connection.timeout.ms`) }),
  };
  const securityProtocol = get('security.protocol')?.toUpperCase();
  if (securityProtocol?.includes('SSL')) kafka.ssl = true;
  if (securityProtocol?.includes('SASL')) {
    const mechanism = get('sasl.mechanism')?.toUpperCase();
    const jaas = get('sasl.jaas.config') ?? '';
    const username = jaasCredential(jaas, 'username');
    const password = jaasCredential(jaas, 'password');
    if (username === undefined || password === undefined) {
      throw new ConnectDataError('Kafka SASL configuration requires username and password in sasl.jaas.config');
    }
    if (mechanism === 'PLAIN') kafka.sasl = { mechanism: 'plain', username, password };
    else if (mechanism === 'SCRAM-SHA-256') kafka.sasl = { mechanism: 'scram-sha-256', username, password };
    else if (mechanism === 'SCRAM-SHA-512') kafka.sasl = { mechanism: 'scram-sha-512', username, password };
    else throw new ConnectDataError(`Unsupported Kafka SASL mechanism '${mechanism ?? ''}'`);
  }

  const acksValue = get('acks') ?? 'all';
  const acks = acksValue.toLowerCase() === 'all' ? -1 : Number(acksValue);
  if (![-1, 0, 1].includes(acks)) throw new ConnectDataError(`${prefix}acks must be -1, 0, 1, or all`);
  // Like the Java producer, idempotence is on unless another setting rules it out.
  const canBeIdempotent = acks === -1 && Number(get('retries') ?? 1) !== 0;
  const producer: ProducerConfig = {
    idempotent: booleanProperty(get('enable.idempotence'), canBeIdempotent, `${prefix}enable.idempotence`),
    ...(get('max.in.flight.requests.per.connection') === undefined ? {} : {
      maxInFlightRequests: positiveNumber(get('max.in.flight.requests.per.connection')!, `${prefix}max.in.flight.requests.per.connection`),
    }),
    ...(get('retries') === undefined && get('retry.backoff.ms') === undefined ? {} : {
      retry: {
        ...(get('retries') === undefined ? {} : { retries: nonNegativeNumber(get('retries')!, `${prefix}retries`) }),
        ...(get('retry.backoff.ms') === undefined ? {} : { initialRetryTime: nonNegativeNumber(get('retry.backoff.ms')!, `${prefix}retry.backoff.ms`) }),
      },
    }),
  };
  const waitTimeout = nonNegativeNumber(config['debezium.sink.kafka.wait.message.delivery.timeout.ms'] ?? '0',
    'debezium.sink.kafka.wait.message.delivery.timeout.ms');
  const interceptorClasses = parseProducerInterceptorClasses(
    config[prefix + 'interceptor.classes'], `${prefix}interceptor.classes`,
  );
  const maxBatchBytes = optionalString(config['debezium.sink.kafka.batch.max.bytes'], 'debezium.sink.kafka.batch.max.bytes');
  return new KafkaJsServerSink({
    kafka,
    producer,
    headerConverter: new JsonConverter(),
    send: { acks, ...(waitTimeout === 0 ? {} : { timeout: waitTimeout }) },
    ...(maxBatchBytes === undefined ? {} : { maxBatchBytes: positiveNumber(maxBatchBytes, 'debezium.sink.kafka.batch.max.bytes') }),
    producerInterceptorClasses: interceptorClasses,
    producerInterceptorConfig: config,
  });
}

export class KafkaJsServerSink implements DebeziumServerSink<KafkaJsServerRecord> {
  private readonly delivery = new KafkaDelivery();
  private readonly producer: Producer;
  private readonly keyConverter: Converter;
  private readonly valueConverter: Converter;
  private readonly headerConverter: HeaderConverter;
  private readonly producerInterceptors: readonly KafkaProducerInterceptor[];
  private readonly maxBatchBytes: number;
  private conversionHandler: SourceConversionHandler | undefined;
  private connectionAttempted = false;
  private connected = false;
  private closed = false;
  private closeOperation: Promise<void> | null = null;

  constructor(private readonly options: KafkaJsServerSinkOptions) {
    this.maxBatchBytes = options.maxBatchBytes ?? DEFAULT_MAX_BATCH_BYTES;
    if (!Number.isSafeInteger(this.maxBatchBytes) || this.maxBatchBytes <= 0) {
      throw new ConnectDataError('Kafka maxBatchBytes must be a positive safe integer');
    }
    const kafka = new Kafka(options.kafka);
    this.producer = kafka.producer(this.delivery.config({
      allowAutoTopicCreation: true,
      idempotent: true,
      ...options.producer,
    }));
    this.producerInterceptors = (options.producerInterceptorRegistry ?? createBuiltInKafkaProducerInterceptorRegistry())
      .create(options.producerInterceptorClasses ?? [], options.producerInterceptorConfig);
    const converters = createConnectConverterSet({
      ...(options.converterConfig === undefined ? {} : { config: options.converterConfig }),
      ...(options.converterRegistry === undefined ? {} : { registry: options.converterRegistry }),
      ...(options.keyConverter === undefined ? {} : { keyConverter: options.keyConverter }),
      ...(options.valueConverter === undefined ? {} : { valueConverter: options.valueConverter }),
      ...(options.headerConverter === undefined ? {} : { headerConverter: options.headerConverter }),
    });
    this.keyConverter = converters.key;
    this.valueConverter = converters.value;
    this.headerConverter = converters.header;
  }

  useConversionHandler(handler: SourceConversionHandler): void {
    this.conversionHandler = handler;
  }

  async start(): Promise<void> {
    if (this.closed) throw new ConnectDataError('Kafka server sink is closed');
    if (this.connected) return;
    this.connectionAttempted = true;
    await this.producer.connect();
    this.connected = true;
  }

  async writeBatch(
    records: readonly KafkaJsServerRecord[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<KafkaJsServerRecord>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('Kafka server sink is closed');
    if (!this.connected) throw new ConnectDataError('Kafka server sink is not connected');
    if (records.length === 0) return;

    const messagesByTopic = new Map<string, Message[]>();
    for (const record of records) {
      const sourceRecord = record instanceof EngineChangeEvent ? record.sourceRecord : record;
      const topic = record instanceof EngineChangeEvent ? record.destination ?? sourceRecord.topic : record.topic;
      if (topic === null) throw new ConnectDataError('Kafka output requires each source record to have a topic');
      const converting = record instanceof EngineChangeEvent && !(record.value instanceof SourceRecord)
        ? this.convertFormattedEvent(record, sourceRecord)
        : this.convertSourceRecord(sourceRecord);
      const message = converting instanceof Promise ? await converting : converting;
      if (message === undefined) continue;
      const messages = messagesByTopic.get(topic);
      if (messages === undefined) messagesByTopic.set(topic, [message]);
      else messages.push(message);
    }

    const prepared = await this.interceptProducerRecords(
      [...messagesByTopic].map(([topic, messages]) => ({ topic, messages })),
    );
    const pending = new Set(prepared.records);
    try {
      for (const batch of splitKafkaSendBatches(prepared.topicMessages, prepared.records, this.maxBatchBytes)) {
        await this.delivery.sendBatch(this.producer, {
          topicMessages: batch.topicMessages,
          acks: -1,
          ...this.options.send,
        });
        for (const record of batch.records) pending.delete(record);
        await this.acknowledgeProducerInterceptors(batch.records);
      }
    } catch (error) {
      try {
        await this.acknowledgeProducerInterceptors([...pending], error);
      } catch (interceptorError) {
        throw new AggregateError([error, interceptorError], 'Kafka producer send and interceptor acknowledgement failed');
      }
      throw error;
    }
    for (const record of records) acknowledgeRecord?.(record);
  }

  supportsTombstoneEvents(): boolean {
    return true;
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closed = true;
    this.closeOperation = this.closeResources();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private convertSourceRecord(record: SourceRecord): Message | Promise<Message | undefined> {
    if (record.topic === null) throw new ConnectDataError('Kafka output requires each source record to have a topic');
    if (this.conversionHandler !== undefined || record.headers.length > 0 || this.keyConverter.fromConnectDataAsync || this.valueConverter.fromConnectDataAsync) {
      return this.convertSourceRecordAsync(record);
    }
    return {
      key: toKafkaBytes(this.keyConverter.fromConnectData(record.topic, record.keySchema, record.key, record.headers)),
      value: toKafkaBytes(this.valueConverter.fromConnectData(record.topic, record.valueSchema, record.value, record.headers)),
      ...(record.kafkaPartition === null ? {} : { partition: record.kafkaPartition }),
      ...(record.timestamp === null ? {} : { timestamp: String(record.timestamp) }),
    };
  }

  private async convertSourceRecordAsync(record: SourceRecord): Promise<Message | undefined> {
    const { topic } = record;
    if (topic === null) throw new ConnectDataError('Kafka output requires each source record to have a topic');
    const convert: SourceConversionHandler = this.conversionHandler
      ?? (async (_record, _stage, operation) => ({ value: await operation() }));
    const key = await convert(record, 'KEY_CONVERTER', async () =>
      fromConnectDataAsync(this.keyConverter, topic, record.keySchema, record.key, record.headers));
    if (key === undefined) return undefined;
    const value = await convert(record, 'VALUE_CONVERTER', async () =>
      fromConnectDataAsync(this.valueConverter, topic, record.valueSchema, record.value, record.headers));
    if (value === undefined) return undefined;
    const headers = record.headers.length === 0
      ? { value: undefined }
      : await convert(record, 'HEADER_CONVERTER', () => this.convertSourceHeaders(record));
    if (headers === undefined) return undefined;
    return {
      key: toKafkaBytes(key.value),
      value: toKafkaBytes(value.value),
      ...(record.kafkaPartition === null ? {} : { partition: record.kafkaPartition }),
      ...(record.timestamp === null ? {} : { timestamp: String(record.timestamp) }),
      ...(headers.value === undefined ? {} : { headers: headers.value }),
    };
  }

  private async convertFormattedEvent(record: EngineChangeEvent, sourceRecord: SourceRecord): Promise<Message> {
    const topic = record.destination ?? sourceRecord.topic;
    if (topic === null) throw new ConnectDataError('Kafka output requires each source record to have a topic');
    const headers = record.format?.header === 'connect'
      ? sourceRecord.headers.length > 0
        ? await this.convertSourceHeaders(sourceRecord)
        : undefined
      : record.headers.length > 0
      ? this.convertFormattedHeaders(record.headers)
      : sourceRecord.headers.length > 0
        ? await this.convertSourceHeaders(sourceRecord)
        : undefined;
    const key = record.format?.key === 'connect'
      ? await fromConnectDataAsync(this.keyConverter, topic, sourceRecord.keySchema, record.key, sourceRecord.headers)
      : serializedKafkaBytes(record.key, 'key');
    return {
      key: toKafkaBytes(key),
      value: serializedKafkaBytes(record.value, 'value'),
      ...(record.partition === null ? {} : { partition: record.partition }),
      ...(sourceRecord.timestamp === null ? {} : { timestamp: String(sourceRecord.timestamp) }),
      ...(headers === undefined ? {} : { headers }),
    };
  }

  private convertFormattedHeaders(headers: readonly { readonly key: string; readonly value: unknown }[]): IHeaders {
    const result: IHeaders = Object.create(null) as IHeaders;
    for (const header of headers) {
      const value = serializedKafkaBytes(header.value, `header ${header.key}`);
      const previous = result[header.key];
      if (previous === undefined) result[header.key] = value ?? Buffer.alloc(0);
      else if (Array.isArray(previous)) result[header.key] = [...previous, value ?? Buffer.alloc(0)];
      else result[header.key] = [previous, value ?? Buffer.alloc(0)];
    }
    return result;
  }

  private async convertSourceHeaders(record: SourceRecord): Promise<IHeaders> {
    const headers: IHeaders = Object.create(null) as IHeaders;
    for (const header of record.headers) {
      const converted = await fromConnectHeaderAsync(this.headerConverter,
        record.topic!,
        header.key,
        header.schema ?? null,
        header.value ?? null,
      );
      const value = Buffer.from(converted ?? Buffer.alloc(0));
      const previous = headers[header.key];
      if (previous === undefined) headers[header.key] = value;
      else if (Array.isArray(previous)) headers[header.key] = [...previous, value];
      else headers[header.key] = [previous, value];
    }
    return headers;
  }

  private async interceptProducerRecords(topicMessages: readonly TopicMessages[]): Promise<{
    readonly topicMessages: TopicMessages[];
    readonly records: readonly InterceptedKafkaProducerRecord[];
  }> {
    if (this.producerInterceptors.length === 0) {
      return { topicMessages: [...topicMessages], records: [] };
    }
    const records: InterceptedKafkaProducerRecord[] = [];
    for (const topicMessage of topicMessages) {
      for (const message of topicMessage.messages) {
        let current: KafkaProducerRecord = { topic: topicMessage.topic, message };
        const acknowledgements: ProducerInterceptorAcknowledgement[] = [];
        try {
          for (const interceptor of this.producerInterceptors) {
            const intercepted = await interceptor.onSend(current);
            if (intercepted === null || typeof intercepted !== 'object' || typeof intercepted.topic !== 'string' ||
              intercepted.topic.trim().length === 0 || intercepted.message === undefined) {
              throw new ConnectDataError('Kafka producer interceptor returned an invalid record');
            }
            current = intercepted;
            acknowledgements.push({ interceptor, record: current });
          }
        } catch (error) {
          const pending = [...records, { record: current, acknowledgements }];
          try {
            await this.acknowledgeProducerInterceptors(pending, error);
          } catch (interceptorError) {
            throw new AggregateError([error, interceptorError], 'Kafka producer interceptor processing failed');
          }
          throw error;
        }
        records.push({ record: current, acknowledgements });
      }
    }

    const messagesByTopic = new Map<string, Message[]>();
    for (const { record } of records) {
      const messages = messagesByTopic.get(record.topic);
      if (messages === undefined) messagesByTopic.set(record.topic, [record.message]);
      else messages.push(record.message);
    }
    return {
      topicMessages: [...messagesByTopic].map(([topic, messages]) => ({ topic, messages })),
      records,
    };
  }

  private async acknowledgeProducerInterceptors(
    records: readonly InterceptedKafkaProducerRecord[],
    error?: unknown,
  ): Promise<void> {
    const errors: unknown[] = [];
    for (const { acknowledgements } of records) {
      for (const { interceptor, record } of [...acknowledgements].reverse()) {
        try {
          await interceptor.onAcknowledgement?.(record, error);
        } catch (interceptorError) {
          errors.push(interceptorError);
        }
      }
    }
    if (errors.length > 0) {
      throw new AggregateError(errors, 'Kafka producer interceptor acknowledgement failed');
    }
  }

  private async closeResources(): Promise<void> {
    const errors: unknown[] = [];
    if (this.connectionAttempted) {
      await this.producer.disconnect().catch((error: unknown) => errors.push(error));
    }
    for (const interceptor of this.producerInterceptors) {
      try {
        await interceptor.close?.();
      } catch (error) {
        errors.push(error);
      }
    }
    const closedConverters = new Set<unknown>([this.keyConverter, this.valueConverter]);
    for (const converter of closedConverters) {
      if (converter === undefined || converter === null || typeof converter !== 'object' ||
        !('close' in converter) || typeof converter.close !== 'function') continue;
      try {
        converter.close();
      } catch (error) {
        errors.push(error);
      }
    }
    if (!closedConverters.has(this.headerConverter)) {
      const closeHeaderConverter = this.headerConverter.close;
      if (closeHeaderConverter !== undefined) {
        try {
          closeHeaderConverter.call(this.headerConverter);
        } catch (error) {
          errors.push(error);
        }
      }
    }
    if (errors.length > 0) throw new AggregateError(errors, 'Could not close Kafka server sink resources');
  }
}

function toKafkaBytes(value: Uint8Array | null): Buffer | null {
  return value === null ? null : Buffer.from(value);
}

function serializedKafkaBytes(value: unknown, field: string): Buffer | null {
  if (value === null || value === undefined) return null;
  if (typeof value === 'string') return Buffer.from(value, 'utf8');
  if (value instanceof Uint8Array) return Buffer.from(value);
  throw new ConnectDataError(`Formatted Kafka ${field} must be a string or byte array`);
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' && typeof value !== 'number') throw new ConnectDataError(`${name} must be a string`);
  return String(value);
}

function parseProducerInterceptorClasses(value: unknown, name: string): readonly string[] {
  if (value === undefined || value === null || value === '') return [];
  const classNames = Array.isArray(value)
    ? value
    : typeof value === 'string'
      ? value.split(',')
      : undefined;
  if (classNames === undefined || classNames.some((className) => typeof className !== 'string')) {
    throw new ConnectDataError(`${name} must be a comma-separated string or an array of class names`);
  }
  return classNames.map((className) => (className as string).trim()).filter((className) => className.length > 0);
}

interface ProducerInterceptorAcknowledgement {
  readonly interceptor: KafkaProducerInterceptor;
  readonly record: KafkaProducerRecord;
}

interface InterceptedKafkaProducerRecord {
  readonly record: KafkaProducerRecord;
  readonly acknowledgements: readonly ProducerInterceptorAcknowledgement[];
}

interface KafkaSendBatch {
  readonly topicMessages: TopicMessages[];
  readonly records: InterceptedKafkaProducerRecord[];
}

function* splitKafkaSendBatches(
  topics: readonly TopicMessages[],
  records: readonly InterceptedKafkaProducerRecord[],
  maxBytes: number,
): Generator<KafkaSendBatch> {
  const recordsByTopic = new Map<string, InterceptedKafkaProducerRecord[]>();
  for (const record of records) {
    const topicRecords = recordsByTopic.get(record.record.topic);
    if (topicRecords === undefined) recordsByTopic.set(record.record.topic, [record]);
    else topicRecords.push(record);
  }

  let batch: KafkaSendBatch = { topicMessages: [], records: [] };
  let batchBytes = 128;
  for (const { topic, messages } of topics) {
    const topicRecords = recordsByTopic.get(topic);
    const topicBytes = 64 + Buffer.byteLength(topic);
    for (const [index, message] of messages.entries()) {
      const messageBytes = estimateKafkaMessageBytes(message);
      const needsTopic = batch.topicMessages.at(-1)?.topic !== topic;
      if (batch.topicMessages.length > 0 && batchBytes + messageBytes + (needsTopic ? topicBytes : 0) > maxBytes) {
        yield batch;
        batch = { topicMessages: [], records: [] };
        batchBytes = 128;
      }
      let currentTopic = batch.topicMessages.at(-1);
      if (currentTopic?.topic !== topic) {
        currentTopic = { topic, messages: [] };
        batch.topicMessages.push(currentTopic);
        batchBytes += topicBytes;
      }
      currentTopic.messages.push(message);
      batchBytes += messageBytes;
      const record = topicRecords?.[index];
      if (record !== undefined) batch.records.push(record);
    }
  }
  if (batch.topicMessages.length > 0) yield batch;
}

function estimateKafkaMessageBytes(message: Message): number {
  const bytes = (value: Buffer | string | null | undefined): number =>
    value == null ? 0 : typeof value === 'string' ? Buffer.byteLength(value) : value.byteLength;
  // Include conservative framing allowances for the record and each header.
  let size = 64 + bytes(message.key) + bytes(message.value) + bytes(message.timestamp);
  for (const [name, values] of Object.entries(message.headers ?? {})) {
    const entries = Array.isArray(values) ? values : [values];
    for (const value of entries) size += 16 + Buffer.byteLength(name) + bytes(value);
  }
  return size;
}

function positiveNumber(value: string, name: string): number {
  const result = Number(value);
  if (!Number.isSafeInteger(result) || result <= 0) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return result;
}

function nonNegativeNumber(value: string, name: string): number {
  const result = Number(value);
  if (!Number.isSafeInteger(result) || result < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return result;
}

function booleanProperty(value: string | undefined, defaultValue: boolean, name: string): boolean {
  if (value === undefined) return defaultValue;
  if (value === 'true') return true;
  if (value === 'false') return false;
  throw new ConnectDataError(`${name} must be true or false`);
}

function jaasCredential(jaas: string, name: string): string | undefined {
  const match = new RegExp(`\\b${name}\\s*=\\s*"((?:\\\\.|[^"\\\\])*)"`).exec(jaas);
  return match?.[1]?.replace(/\\(["\\])/g, '$1');
}
