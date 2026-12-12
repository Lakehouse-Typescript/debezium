import { ConnectDataError } from './data.js';
import { JsonConverter, type Converter, type HeaderConverter } from './converter.js';
import { ByteArrayConverter, SimpleHeaderConverter, StringConverter } from './native-converters.js';
import { BinaryDataConverter, DebeziumByteArrayConverter } from './debezium-converters.js';
import { CloudEventsConverter } from './cloud-events-converter.js';
import { AvroConverter } from './avro-converter.js';
import { ProtobufConverter } from './protobuf-converter.js';
import { JsonSchemaConverter } from './json-schema-converter.js';

export const ConverterClassName = Object.freeze({
  json: 'org.apache.kafka.connect.json.JsonConverter',
  string: 'org.apache.kafka.connect.storage.StringConverter',
  byteArray: 'org.apache.kafka.connect.converters.ByteArrayConverter',
  simpleHeader: 'org.apache.kafka.connect.storage.SimpleHeaderConverter',
  avro: 'io.confluent.connect.avro.AvroConverter',
  apicurioAvro: 'io.apicurio.registry.utils.converter.AvroConverter',
  protobuf: 'io.confluent.connect.protobuf.ProtobufConverter',
  jsonSchema: 'io.confluent.connect.json.JsonSchemaConverter',
  debeziumByteArray: 'io.debezium.converters.ByteArrayConverter',
  binaryData: 'io.debezium.converters.BinaryDataConverter',
  cloudEvents: 'io.debezium.converters.CloudEventsConverter',
});

type ConverterFactory = () => Converter;
type HeaderConverterFactory = () => HeaderConverter;

/** Creates Kafka Connect converters from the class names used in connector configuration. */
export class ConverterRegistry {
  private readonly converterFactories = new Map<string, ConverterFactory>();
  private readonly headerConverterFactories = new Map<string, HeaderConverterFactory>();

  registerConverter(name: string, create: ConverterFactory, aliases: readonly string[] = []): this {
    registerNames(this.converterFactories, name, create, aliases, 'converter');
    return this;
  }

  registerHeaderConverter(name: string, create: HeaderConverterFactory, aliases: readonly string[] = []): this {
    registerNames(this.headerConverterFactories, name, create, aliases, 'header converter');
    return this;
  }

  createConverter(
    name: string,
    config: Readonly<Record<string, unknown>> = {},
    isKey = false,
  ): Converter {
    const factory = this.converterFactories.get(name);
    if (factory === undefined) throw new ConnectDataError(`Converter ${name} is not registered`);
    const converter = factory();
    if (!isConverter(converter)) throw new ConnectDataError(`Converter ${name} returned an invalid converter`);
    converter.configure(config, isKey);
    return converter;
  }

  createHeaderConverter(
    name: string,
    config: Readonly<Record<string, unknown>> = {},
  ): HeaderConverter {
    const factory = this.headerConverterFactories.get(name);
    if (factory === undefined) throw new ConnectDataError(`Header converter ${name} is not registered`);
    const converter = factory();
    if (!isHeaderConverter(converter)) {
      throw new ConnectDataError(`Header converter ${name} returned an invalid converter`);
    }
    converter.configure?.(config);
    return converter;
  }

  converterNames(): readonly string[] {
    return Object.freeze([...this.converterFactories.keys()].sort());
  }

  headerConverterNames(): readonly string[] {
    return Object.freeze([...this.headerConverterFactories.keys()].sort());
  }
}

export interface ConnectConverterSet {
  readonly key: Converter;
  readonly value: Converter;
  readonly header: HeaderConverter;
}

export interface ConnectConverterSetOptions {
  /** Full connector properties, including key.converter and key.converter.* settings. */
  readonly config?: Readonly<Record<string, unknown>>;
  readonly registry?: ConverterRegistry;
  readonly keyConverter?: Converter;
  readonly valueConverter?: Converter;
  readonly headerConverter?: HeaderConverter;
  /** Additional settings for a supplied converter instance. */
  readonly keyConverterConfig?: Readonly<Record<string, unknown>>;
  readonly valueConverterConfig?: Readonly<Record<string, unknown>>;
  readonly headerConverterConfig?: Readonly<Record<string, unknown>>;
}

/** Resolves key, value, and header converters using Kafka Connect's prefixed properties. */
export function createConnectConverterSet(options: ConnectConverterSetOptions = {}): ConnectConverterSet {
  const config = options.config ?? {};
  const registry = options.registry ?? createBuiltInConverterRegistry();
  return Object.freeze({
    key: resolveConverter(registry, config, 'key', options.keyConverter, options.keyConverterConfig),
    value: resolveConverter(registry, config, 'value', options.valueConverter, options.valueConverterConfig),
    header: resolveHeaderConverter(registry, config, options.headerConverter, options.headerConverterConfig),
  });
}

export function createBuiltInConverterRegistry(): ConverterRegistry {
  const registry = new ConverterRegistry();
  const jsonFactory = () => new JsonConverter();
  const stringFactory = () => new StringConverter();
  const byteArrayFactory = () => new ByteArrayConverter();

  registry
    .registerConverter(ConverterClassName.json, jsonFactory, ['JsonConverter'])
    .registerConverter(ConverterClassName.string, stringFactory, ['StringConverter'])
    .registerConverter(ConverterClassName.byteArray, byteArrayFactory, ['ByteArrayConverter'])
    .registerConverter(ConverterClassName.avro, () => new AvroConverter(), ['AvroConverter'])
    .registerConverter(ConverterClassName.protobuf, () => new ProtobufConverter(), ['ProtobufConverter'])
    .registerConverter(ConverterClassName.jsonSchema, () => new JsonSchemaConverter(), ['JsonSchemaConverter'])
    .registerConverter(ConverterClassName.apicurioAvro, () => new AvroConverter())
    .registerHeaderConverter(ConverterClassName.json, jsonFactory, ['JsonConverter'])
    .registerHeaderConverter(ConverterClassName.string, stringFactory, ['StringConverter'])
    .registerHeaderConverter(ConverterClassName.byteArray, byteArrayFactory, ['ByteArrayConverter'])
    .registerHeaderConverter(ConverterClassName.simpleHeader, () => new SimpleHeaderConverter(), ['SimpleHeaderConverter']);

  const createDelegate = (name: string, config: Readonly<Record<string, unknown>>, isKey: boolean) =>
    registry.createConverter(name, config, isKey);
  const debeziumByteArrayFactory = () => new DebeziumByteArrayConverter(createDelegate);
  registry
    .registerConverter(ConverterClassName.debeziumByteArray, debeziumByteArrayFactory, ['DebeziumByteArrayConverter'])
    .registerHeaderConverter(ConverterClassName.debeziumByteArray, debeziumByteArrayFactory, ['DebeziumByteArrayConverter'])
    .registerConverter(ConverterClassName.binaryData, () => new BinaryDataConverter(registry), ['BinaryDataConverter'])
    .registerHeaderConverter(ConverterClassName.binaryData, () => new BinaryDataConverter(registry), ['BinaryDataConverter'])
    .registerConverter(
      ConverterClassName.cloudEvents,
      () => new CloudEventsConverter({ createAvroConverter: createDelegate }),
      ['CloudEventsConverter'],
    );

  return registry;
}

function resolveConverter(
  registry: ConverterRegistry,
  config: Readonly<Record<string, unknown>>,
  role: 'key' | 'value',
  provided: Converter | undefined,
  additionalConfig: Readonly<Record<string, unknown>> | undefined,
): Converter {
  const scoped = scopedConverterConfig(config, `${role}.converter`, additionalConfig);
  if (provided !== undefined) {
    if (!isConverter(provided)) throw new ConnectDataError(`${role} converter instance is invalid`);
    if (Object.keys(scoped).length > 0) provided.configure(scoped, role === 'key');
    return provided;
  }
  const name = configuredName(config, `${role}.converter`, ConverterClassName.json);
  return registry.createConverter(name, scoped, role === 'key');
}

function resolveHeaderConverter(
  registry: ConverterRegistry,
  config: Readonly<Record<string, unknown>>,
  provided: HeaderConverter | undefined,
  additionalConfig: Readonly<Record<string, unknown>> | undefined,
): HeaderConverter {
  const scoped = scopedConverterConfig(config, 'header.converter', additionalConfig);
  if (provided !== undefined) {
    if (!isHeaderConverter(provided)) throw new ConnectDataError('Header converter instance is invalid');
    if (Object.keys(scoped).length > 0) provided.configure?.(scoped);
    return provided;
  }
  const name = configuredName(config, 'header.converter', ConverterClassName.simpleHeader);
  return registry.createHeaderConverter(name, scoped);
}

function scopedConverterConfig(
  config: Readonly<Record<string, unknown>>,
  prefix: string,
  additional: Readonly<Record<string, unknown>> | undefined,
): Readonly<Record<string, unknown>> {
  return Object.freeze({
    ...propertiesWithPrefix(config, 'converter'),
    ...propertiesWithPrefix(config, prefix),
    ...(additional ?? {}),
  });
}

function propertiesWithPrefix(
  config: Readonly<Record<string, unknown>>,
  prefix: string,
): Record<string, unknown> {
  const marker = `${prefix}.`;
  return Object.fromEntries(Object.entries(config)
    .filter(([key]) => key.startsWith(marker))
    .map(([key, value]) => [key.slice(marker.length), value]));
}

function configuredName(
  config: Readonly<Record<string, unknown>>,
  key: string,
  defaultName: string,
): string {
  const value = config[key];
  if (value === undefined) return defaultName;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new ConnectDataError(`${key} must be a non-empty converter class name`);
  }
  return value;
}

function registerNames<T>(
  registry: Map<string, T>,
  name: string,
  factory: T,
  aliases: readonly string[],
  kind: string,
): void {
  if (typeof name !== 'string' || name.trim().length === 0) {
    throw new ConnectDataError(`${kind} name must be a non-empty string`);
  }
  if (!Array.isArray(aliases)) throw new ConnectDataError(`${kind} ${name} aliases must be an array`);
  if (typeof factory !== 'function') throw new ConnectDataError(`${kind} ${name} must provide a factory`);
  const names = [name, ...aliases];
  if (new Set(names).size !== names.length) throw new ConnectDataError(`${kind} ${name} repeats a name or alias`);
  for (const alias of aliases) {
    if (typeof alias !== 'string' || alias.trim().length === 0) {
      throw new ConnectDataError(`${kind} ${name} has an empty alias`);
    }
  }
  for (const candidate of names) {
    if (registry.has(candidate)) throw new ConnectDataError(`${kind} name ${candidate} is already registered`);
  }
  for (const candidate of names) registry.set(candidate, factory);
}

function isConverter(value: unknown): value is Converter {
  if (typeof value !== 'object' || value === null) return false;
  const candidate = value as Partial<Converter>;
  return typeof candidate.configure === 'function' && typeof candidate.fromConnectData === 'function' &&
    typeof candidate.toConnectData === 'function' && typeof candidate.close === 'function';
}

function isHeaderConverter(value: unknown): value is HeaderConverter {
  if (typeof value !== 'object' || value === null) return false;
  const candidate = value as Partial<HeaderConverter>;
  return typeof candidate.fromConnectHeader === 'function' && typeof candidate.toConnectHeader === 'function';
}
