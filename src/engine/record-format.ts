import {
  fromConnectDataAsync,
  fromConnectHeaderAsync,
  type Converter,
  type HeaderConverter,
} from '../connect/converter.js';
import type { ConnectorConfig } from '../connect/connector.js';
import { ConnectDataError, Schema } from '../connect/data.js';
import { createBuiltInConverterRegistry, type ConverterRegistry } from '../connect/converter-registry.js';
import type { RecordHeader, SourceRecord } from '../connect/record.js';

export type EngineSerializationFormat =
  | 'connect'
  | 'json'
  | 'json-byte-array'
  | 'simple-string'
  | 'binary'
  | 'cloud-events'
  | 'avro'
  | 'protobuf'
  | 'json-schema'
  | 'client-provided';

export interface EngineFormatSelection {
  readonly value: EngineSerializationFormat;
  readonly key?: EngineSerializationFormat;
  readonly header?: 'connect' | 'json' | 'json-byte-array' | 'simple-string' | 'client-provided';
}

export interface EngineEventHeader<T> {
  readonly key: string;
  readonly value: T;
}

/** Converted Engine event with the original Connect record retained for offset-aware handling. */
export class EngineChangeEvent<K = unknown, V = unknown, H = unknown> {
  readonly key: K | null;
  readonly value: V | null;
  readonly headers: readonly EngineEventHeader<H>[];
  readonly destination: string | null;
  readonly partition: number | null;

  constructor(
    key: K | null,
    value: V | null,
    headers: readonly EngineEventHeader<H>[],
    readonly sourceRecord: SourceRecord,
    readonly format?: EngineFormatSelection,
  ) {
    this.key = key;
    this.value = value;
    this.headers = Object.freeze([...headers]);
    this.destination = sourceRecord.topic;
    this.partition = sourceRecord.kafkaPartition;
    Object.freeze(this);
  }

  get record(): V | null {
    return this.value;
  }
}

export interface EngineRecordFormatter<R> {
  format(record: SourceRecord): R | null | Promise<R | null>;
  close(): void;
}

export function createEngineRecordFormatter<R>(
  selection: EngineFormatSelection,
  config: ConnectorConfig,
  registry: ConverterRegistry = createBuiltInConverterRegistry(),
): EngineRecordFormatter<R> {
  if (selection.value === 'connect') {
    return {
      format: (record) => new EngineChangeEvent<null, SourceRecord, unknown>(
        null,
        record,
        record.headers.map((header) => Object.freeze({ key: header.key, value: header.value })),
        record,
        selection,
      ) as R,
      close() {},
    };
  }

  const keyFormat = selection.key;
  const headerFormat = selection.header;
  const keyConverter = keyFormat === undefined || keyFormat === 'connect'
    ? undefined
    : createFormatConverter(keyFormat, 'key', config, registry);
  let valueConverter: Converter | undefined;
  let headerConverter: HeaderConverter | undefined;
  try {
    valueConverter = createFormatConverter(selection.value, 'value', config, registry);
    headerConverter = headerFormat === undefined || headerFormat === 'connect'
      ? undefined
      : createFormatHeaderConverter(headerFormat, config, registry);
  } catch (error) {
    const closeErrors: unknown[] = [];
    try {
      keyConverter?.close();
    } catch (closeError) {
      closeErrors.push(closeError);
    }
    try {
      valueConverter?.close();
    } catch (closeError) {
      closeErrors.push(closeError);
    }
    if (closeErrors.length > 0) {
      throw new AggregateError([error, ...closeErrors], 'Engine converter setup and cleanup both failed');
    }
    throw error;
  }
  let closed = false;

  return {
    async format(record) {
      if (closed) throw new ConnectDataError('Engine record formatter is closed');
      const topic = record.topic ?? 'debezium';
      const convertedHeaders: RecordHeader[] = [];
      const eventHeaders: EngineEventHeader<unknown>[] = [];
      if (headerFormat === 'connect') {
        for (const header of record.headers) {
          eventHeaders.push(Object.freeze({ key: header.key, value: header.value ?? null }));
          convertedHeaders.push(header);
        }
      } else if (headerConverter !== undefined) {
        for (const header of record.headers) {
          const bytes = await fromConnectHeaderAsync(
            headerConverter, topic, header.key, header.schema ?? null, header.value ?? null,
          );
          if (bytes === null) continue;
          const output = headerFormat === 'json' || headerFormat === 'simple-string'
            ? Buffer.from(bytes).toString('utf8')
            : bytes;
          eventHeaders.push(Object.freeze({ key: header.key, value: output }));
          convertedHeaders.push(Object.freeze({
            key: header.key,
            schema: Schema.BYTES_SCHEMA,
            value: bytes,
          }));
        }
      }

      const keyBytes = keyConverter === undefined
        ? null
        : await fromConnectDataAsync(keyConverter, topic, record.keySchema, record.key, convertedHeaders);
      const valueBytes = await fromConnectDataAsync(valueConverter!, topic, record.valueSchema, record.value, convertedHeaders);
      const key = keyFormat === 'connect'
        ? record.key
        : keyBytes === null
          ? null
          : outputValue(keyBytes, keyFormat === 'json' || keyFormat === 'simple-string');
      const value = valueBytes === null
        ? null
        : outputValue(valueBytes, selection.value === 'json' || selection.value === 'simple-string' ||
          selection.value === 'cloud-events');
      return new EngineChangeEvent(
        key,
        value,
        eventHeaders,
        record,
        selection,
      ) as R;
    },
    close() {
      if (closed) return;
      closed = true;
      const errors: unknown[] = [];
      try {
        keyConverter?.close();
      } catch (error) {
        errors.push(error);
      }
      try {
        valueConverter?.close();
      } catch (error) {
        errors.push(error);
      }
      try {
        headerConverter?.close?.();
      } catch (error) {
        errors.push(error);
      }
      if (errors.length > 0) throw new AggregateError(errors, 'Could not close Engine format converters');
    },
  };
}

function createFormatConverter(
  format: Exclude<EngineSerializationFormat, 'connect'>,
  role: 'key' | 'value',
  config: ConnectorConfig,
  registry: ConverterRegistry,
): Converter {
  const scoped = converterConfig(config, role);
  const converterName = configuredConverterName(config, role, scoped, format);
  if (format === 'avro' && scoped['schema.name.adjustment.mode'] === undefined) {
    scoped['schema.name.adjustment.mode'] = 'avro';
  }
  return registry.createConverter(converterName, scoped, role === 'key');
}

function createFormatHeaderConverter(
  format: Exclude<NonNullable<EngineFormatSelection['header']>, 'connect'>,
  config: ConnectorConfig,
  registry: ConverterRegistry,
): HeaderConverter {
  const scoped = converterConfig(config, 'header');
  scoped['converter.type'] = 'header';
  const converterName = configuredConverterName(config, 'header', scoped, format);
  return registry.createHeaderConverter(converterName, scoped);
}

function converterConfig(
  config: ConnectorConfig,
  role: 'key' | 'value' | 'header',
): Record<string, unknown> {
  return {
    ...serverFormatConverterConfig(config, role),
    ...propertiesWithPrefix(config, 'converter'),
    ...propertiesWithPrefix(config, role + '.converter'),
  };
}

function serverFormatConverterConfig(
  config: ConnectorConfig,
  role: 'key' | 'value' | 'header',
): Record<string, unknown> {
  const formatPrefix = 'debezium.format.';
  const rolePrefix = `${formatPrefix}${role}.`;
  const globalProperties: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(config)) {
    if (!name.startsWith(formatPrefix)) continue;
    const suffix = name.slice(formatPrefix.length);
    if (suffix === 'key' || suffix === 'value' || suffix === 'header' ||
      suffix.startsWith('key.') || suffix.startsWith('value.') || suffix.startsWith('header.')) continue;
    globalProperties[suffix] = value;
  }
  return {
    ...globalProperties,
    ...propertiesWithPrefix(config, rolePrefix.slice(0, -1)),
  };
}

/** Maps Debezium Server format properties to the Engine's typed format selection. */
export function engineFormatSelectionFromConfig(config: ConnectorConfig): EngineFormatSelection | undefined {
  if (!Object.keys(config).some((name) => name.startsWith('debezium.format.'))) return undefined;
  const value = formatName(config['debezium.format.value'], 'value');
  if (value === 'connect') return Object.freeze({ value });
  const key = formatName(config['debezium.format.key'], 'key');
  const header = formatName(config['debezium.format.header'], 'header');
  if (header !== 'connect' && header !== 'json' && header !== 'json-byte-array' &&
    header !== 'simple-string' && header !== 'client-provided') {
    throw new ConnectDataError(`Unsupported header serialization format '${header}'`);
  }
  return Object.freeze({ value, key, header });
}

function formatName(value: unknown, role: 'key' | 'value' | 'header'): EngineSerializationFormat {
  if (value === undefined || value === null) return 'json';
  if (typeof value !== 'string') throw new ConnectDataError(`debezium.format.${role} must be a string`);
  const aliases: Readonly<Record<string, EngineSerializationFormat>> = {
    json: 'json',
    jsonbytearray: 'json-byte-array',
    'json-byte-array': 'json-byte-array',
    cloudevents: 'cloud-events',
    'cloud-events': 'cloud-events',
    avro: 'avro',
    protobuf: 'protobuf',
    jsonschema: 'json-schema',
    'json-schema': 'json-schema',
    binary: 'binary',
    connect: 'connect',
    simplestring: 'simple-string',
    'simple-string': 'simple-string',
    clientprovided: 'client-provided',
    'client-provided': 'client-provided',
  };
  const normalized = aliases[value.toLowerCase()];
  if (normalized === undefined) throw new ConnectDataError(`Unknown format '${value}' for option 'debezium.format.${role}'`);
  if (role === 'header' && (normalized === 'avro' || normalized === 'protobuf' || normalized === 'json-schema' || normalized === 'binary' || normalized === 'cloud-events')) {
    throw new ConnectDataError(`Unsupported header serialization format '${value}'`);
  }
  return normalized;
}

function configuredConverterName(
  config: ConnectorConfig,
  role: 'key' | 'value' | 'header',
  scoped: Readonly<Record<string, unknown>>,
  format: EngineSerializationFormat,
): string {
  const className = config[role + '.converter'] ?? scoped['class'];
  if (className !== undefined) {
    if (typeof className !== 'string' || className.trim().length === 0) {
      throw new ConnectDataError(role + '.converter.class must be a non-empty converter class name');
    }
    return className;
  }
  if (format === 'client-provided') {
    throw new ConnectDataError(role + '.converter.class is required for client-provided Engine formats');
  }
  switch (format) {
    case 'json':
    case 'json-byte-array':
      return role !== 'header' && typeof scoped['apicurio.registry.url'] === 'string'
        ? 'io.apicurio.registry.utils.converter.ExtJsonConverter'
        : 'org.apache.kafka.connect.json.JsonConverter';
    case 'simple-string':
      return 'org.apache.kafka.connect.storage.StringConverter';
    case 'binary':
      return 'io.debezium.converters.BinaryDataConverter';
    case 'cloud-events':
      return 'io.debezium.converters.CloudEventsConverter';
    case 'avro':
      return typeof scoped['apicurio.registry.url'] === 'string'
        ? 'io.apicurio.registry.utils.converter.AvroConverter'
        : 'io.confluent.connect.avro.AvroConverter';
    case 'protobuf':
      return 'io.confluent.connect.protobuf.ProtobufConverter';
    case 'json-schema':
      return 'io.confluent.connect.json.JsonSchemaConverter';
    case 'connect':
      throw new ConnectDataError('Connect format does not use a data converter');
  }
}

function propertiesWithPrefix(config: ConnectorConfig, prefix: string): Record<string, unknown> {
  const marker = prefix + '.';
  return Object.fromEntries(Object.entries(config)
    .filter(([name]) => name.startsWith(marker))
    .map(([name, value]) => [name.slice(marker.length), value]));
}

function outputValue(bytes: Uint8Array, asString: boolean): string | Uint8Array {
  return asString ? Buffer.from(bytes).toString('utf8') : bytes;
}
