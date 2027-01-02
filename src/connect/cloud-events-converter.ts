/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from './data.js';
import { Envelope, EnvelopeFieldName } from './envelope.js';
import {
  fromConnectDataAsync,
  toConnectDataAsync,
  type Converter,
  type SchemaAndValue,
} from './converter.js';
import { JsonConverter, parseConnectJson, stringifyConnectJson } from './converter.js';
import type { RecordHeader } from './record.js';

type SerializerType = 'json' | 'avro';
type MetadataSourceValue = 'value' | 'header' | 'generate';

type MetadataSources = {
  readonly global: 'value' | 'header';
  readonly id: MetadataSourceValue;
  readonly type: MetadataSourceValue;
  readonly traceParent: MetadataSourceValue;
  readonly dataSchemaName: MetadataSourceValue;
};

export type CloudEventsAvroConverterFactory = (
  name: string,
  config: Readonly<Record<string, unknown>>,
  isKey: boolean,
) => Converter;

export interface CloudEventsConverterOptions {
  readonly createAvroConverter?: CloudEventsAvroConverterFactory;
}

const DEFAULT_METADATA_SOURCE = 'value,id:generate,type:generate,traceparent:header,dataSchemaName:generate';
const DATA_SCHEMA_SUFFIX = '-data';
const DEBEZIUM_EXTENSION_PREFIX = 'iodebezium';
const SCHEMA_REGISTRY_PATH = '/schemas/ids/';
const TRANSACTION_EXTENSION_PREFIX = 'tx';

/** Debezium CloudEvents converter with structured JSON and delegated Avro serialization. */
export class CloudEventsConverter implements Converter {
  private readonly createAvroConverter: CloudEventsAvroConverterFactory | undefined;
  private serializerType: SerializerType = 'json';
  private dataSerializerType: SerializerType = 'json';
  private schemaNameAdjustmentMode: 'none' | 'avro' | 'avro_unicode' = 'avro';
  private extensionAttributesEnable = true;
  private tracingAttributesEnable = false;
  private dataSchemaNameFromHeaderEnable = false;
  private cloudEventsSchemaName: string | undefined;
  private metadataSources: MetadataSources = parseMetadataSources(DEFAULT_METADATA_SOURCE, false, false);
  private schemaRegistryUrls: readonly string[] = [];
  private apicurioRegistry = false;
  private cloudEventsJsonConverter: JsonConverter | undefined;
  private dataJsonConverter: JsonConverter | undefined;
  private avroConverter: Converter | undefined;

  constructor(options: CloudEventsConverterOptions = {}) {
    this.createAvroConverter = options.createAvroConverter;
  }

  configure(config: Readonly<Record<string, unknown>>, _isKey: boolean): void {
    this.close();
    this.serializerType = serializerType(config['serializer.type'], 'json', 'serializer.type');
    this.dataSerializerType = serializerType(config['data.serializer.type'], 'json', 'data.serializer.type');
    if (this.serializerType === 'avro' && this.dataSerializerType !== 'avro') {
      throw new ConnectDataError("CloudEvents serializer.type 'avro' requires data.serializer.type 'avro'");
    }

    const nameAdjustmentMode = config['schema.name.adjustment.mode'] ?? 'avro';
    if (typeof nameAdjustmentMode !== 'string' ||
      !['none', 'avro', 'avro_unicode'].includes(nameAdjustmentMode.trim().toLowerCase())) {
      throw new ConnectDataError('schema.name.adjustment.mode must be none, avro, or avro_unicode');
    }
    this.schemaNameAdjustmentMode = nameAdjustmentMode.trim().toLowerCase() as typeof this.schemaNameAdjustmentMode;
    this.extensionAttributesEnable = readBoolean(config['extension.attributes.enable'], true, 'extension.attributes.enable');
    this.tracingAttributesEnable = readBoolean(
      config['opentelemetry.tracing.attributes.enable'],
      false,
      'opentelemetry.tracing.attributes.enable',
    );
    this.dataSchemaNameFromHeaderEnable = readBoolean(
      config['schema.data.name.source.header.enable'],
      false,
      'schema.data.name.source.header.enable',
    );
    this.cloudEventsSchemaName = optionalString(config['schema.cloudevents.name'], 'schema.cloudevents.name');
    this.metadataSources = parseMetadataSources(
      config['metadata.source'] ?? DEFAULT_METADATA_SOURCE,
      this.tracingAttributesEnable,
      this.dataSchemaNameFromHeaderEnable,
    );

    const jsonConfig = propertiesWithPrefix(config, 'json.');
    this.cloudEventsJsonConverter = new JsonConverter();
    this.cloudEventsJsonConverter.configure({ ...jsonConfig, 'schemas.enable': false }, false);
    this.dataJsonConverter = new JsonConverter();
    this.dataJsonConverter.configure(jsonConfig, false);

    if (this.serializerType === 'avro' || this.dataSerializerType === 'avro') {
      const apicurioUrl = config['avro.apicurio.registry.url'];
      const confluentUrl = config['avro.schema.registry.url'];
      this.apicurioRegistry = typeof apicurioUrl === 'string' && apicurioUrl.trim().length > 0;
      const urls = typeof apicurioUrl === 'string' ? apicurioUrl : confluentUrl;
      if (typeof urls !== 'string' || urls.trim().length === 0) {
        throw new ConnectDataError('CloudEvents Avro serialization requires avro.schema.registry.url or avro.apicurio.registry.url');
      }
      this.schemaRegistryUrls = Object.freeze(urls.split(',').map((url) => url.trim()).filter(Boolean));
      if (this.schemaRegistryUrls.length === 0) throw new ConnectDataError('CloudEvents Avro schema registry URL list is empty');
      if (this.createAvroConverter === undefined) {
        throw new ConnectDataError('An Avro converter must be registered to serialize CloudEvents with Avro');
      }
      const converterName = optionalString(config['avro.converter.type'], 'avro.converter.type') ??
        (typeof apicurioUrl === 'string'
          ? 'io.apicurio.registry.utils.converter.AvroConverter'
          : 'io.confluent.connect.avro.AvroConverter');
      this.avroConverter = this.createAvroConverter(converterName, propertiesWithPrefix(config, 'avro.'), false);
    }
  }

  fromConnectData(
    topic: string,
    schema: Schema | null,
    value: unknown,
    headers: readonly RecordHeader[] = [],
  ): Uint8Array | null {
    if (schema === null || value === null) return null;
    if (this.serializerType === 'avro' || this.dataSerializerType === 'avro') {
      throw new ConnectDataError('CloudEvents Avro conversion is asynchronous; use fromConnectDataAsync');
    }
    if (this.metadataSources.global === 'value' && !Envelope.isEnvelopeSchema(schema)) return null;
    if (schema.type !== 'struct') throw new ConnectDataError('CloudEvents converter requires a struct schema');
    if (!(value instanceof Struct)) throw new ConnectDataError('CloudEvents converter requires a struct value');

    if (this.metadataSources.global === 'header' &&
      (lastHeader(headers, EnvelopeFieldName.SOURCE) === undefined ||
        lastHeader(headers, EnvelopeFieldName.OPERATION) === undefined)) return null;

    const source = this.metadataSources.global === 'header'
      ? requireStructHeader(headers, EnvelopeFieldName.SOURCE)
      : requireStructField(value, EnvelopeFieldName.SOURCE);
    const operation = this.metadataSources.global === 'header'
      ? requireStringHeader(headers, EnvelopeFieldName.OPERATION)
      : requireStringField(value, EnvelopeFieldName.OPERATION);
    const transaction = this.metadataSources.global === 'header'
      ? optionalStructHeader(headers, EnvelopeFieldName.TRANSACTION)
      : optionalStructField(value, EnvelopeFieldName.TRANSACTION);
    const transactionSchema = this.metadataSources.global === 'header'
      ? transaction?.schema ?? null
      : schema.field(EnvelopeFieldName.TRANSACTION)?.schema ?? null;
    const connectorType = requireStringField(source, 'connector');
    const sourceName = sourceField(source, 'name');
    const eventId = this.eventId(source, headers);
    const eventType = this.eventType(connectorType, headers);
    const eventTime = formatEventTime(sourceField(source, 'ts_ms'));
    const dataSchema = this.dataSchema(connectorType, schema, headers);
    const data = copyFields(value, dataSchema);
    const event = this.buildCloudEvent(
      source,
      operation,
      transaction,
      transactionSchema,
      sourceName,
      eventId,
      eventType,
      eventTime,
      'application/json',
      undefined,
      dataSchema,
      data,
      headers,
    );
    const jsonEvent = structToPlainObject(event.value, event.schema);
    const serializedData = this.dataJsonConverter!.fromConnectData(topic, dataSchema, data);
    if (serializedData === null) throw new ConnectDataError('JSON converter returned no data for a non-null CloudEvent payload');
    jsonEvent['data'] = parseConnectJson(serializedData);
    return Buffer.from(stringifyConnectJson(jsonEvent), 'utf8');
  }

  async fromConnectDataAsync(
    topic: string,
    schema: Schema | null,
    value: unknown,
    headers: readonly RecordHeader[] = [],
  ): Promise<Uint8Array | null> {
    if (this.serializerType !== 'avro' && this.dataSerializerType !== 'avro') {
      return this.fromConnectData(topic, schema, value, headers);
    }
    if (schema === null || value === null) return null;
    if (this.metadataSources.global === 'value' && !Envelope.isEnvelopeSchema(schema)) return null;
    if (schema.type !== 'struct') throw new ConnectDataError('CloudEvents converter requires a struct schema');
    if (!(value instanceof Struct)) throw new ConnectDataError('CloudEvents converter requires a struct value');
    if (this.metadataSources.global === 'header' &&
      (lastHeader(headers, EnvelopeFieldName.SOURCE) === undefined ||
        lastHeader(headers, EnvelopeFieldName.OPERATION) === undefined)) return null;

    const source = this.metadataSources.global === 'header'
      ? requireStructHeader(headers, EnvelopeFieldName.SOURCE)
      : requireStructField(value, EnvelopeFieldName.SOURCE);
    const operation = this.metadataSources.global === 'header'
      ? requireStringHeader(headers, EnvelopeFieldName.OPERATION)
      : requireStringField(value, EnvelopeFieldName.OPERATION);
    const transaction = this.metadataSources.global === 'header'
      ? optionalStructHeader(headers, EnvelopeFieldName.TRANSACTION)
      : optionalStructField(value, EnvelopeFieldName.TRANSACTION);
    const transactionSchema = this.metadataSources.global === 'header'
      ? transaction?.schema ?? null
      : schema.field(EnvelopeFieldName.TRANSACTION)?.schema ?? null;
    const connectorType = requireStringField(source, 'connector');
    const sourceName = sourceField(source, 'name');
    const eventId = this.eventId(source, headers);
    const eventType = this.eventType(connectorType, headers);
    const eventTime = formatEventTime(sourceField(source, 'ts_ms'));
    const dataSchema = this.dataSchema(connectorType, schema, headers);
    const data = copyFields(value, dataSchema);
    const dataContentType = this.dataSerializerType === 'json' ? 'application/json' : 'application/avro';
    let dataSchemaUri: string | undefined;
    let dataBytes: Uint8Array | null = null;

    if (this.dataSerializerType === 'avro') {
      dataBytes = await fromConnectDataAsync(
        this.requireAvroConverter(),
        this.serializerType === 'avro' ? `${topic}${DATA_SCHEMA_SUFFIX}` : topic,
        dataSchema,
        data,
      );
      if (dataBytes === null) throw new ConnectDataError('Avro converter returned no data for a non-null CloudEvent payload');
      dataSchemaUri = this.dataSchemaUri(dataBytes);
    }

    if (this.serializerType === 'avro') {
      if (dataBytes === null) throw new ConnectDataError('Avro CloudEvents require an Avro data payload');
      const event = this.buildCloudEvent(
        source, operation, transaction, transactionSchema, sourceName, eventId, eventType, eventTime,
        dataContentType, dataSchemaUri, dataSchema, dataBytes, headers,
      );
      return fromConnectDataAsync(this.requireAvroConverter(), topic, event.schema, event.value);
    }

    const event = this.buildCloudEvent(
      source, operation, transaction, transactionSchema, sourceName, eventId, eventType, eventTime,
      dataContentType, dataSchemaUri, dataSchema, dataBytes, headers,
    );
    const jsonEvent = structToPlainObject(event.value, event.schema);
    return Buffer.from(stringifyConnectJson(jsonEvent), 'utf8');
  }

  toConnectData(topic: string, value: Uint8Array | null): SchemaAndValue {
    if (value === null) return Object.freeze({ schema: null, value: null });
    if (this.serializerType === 'avro' || this.dataSerializerType === 'avro') {
      throw new ConnectDataError('CloudEvents Avro conversion is asynchronous; use toConnectDataAsync');
    }
    const parsed = this.cloudEventsJsonConverter!.toConnectData(topic, value).value;
    validateCloudEvent(parsed);
    if (!isRecord(parsed)) throw new ConnectDataError('CloudEvent must be a JSON object');
    const event: Record<string, unknown> = { ...parsed };
    if (Object.hasOwn(event, 'data') && event['data'] !== null) {
      const encodedData = Buffer.from(stringifyConnectJson(event['data']), 'utf8');
      event['data'] = this.dataJsonConverter!.toConnectData(topic, encodedData).value;
    }
    return Object.freeze({ schema: null, value: Object.freeze(event) });
  }

  async toConnectDataAsync(topic: string, value: Uint8Array | null): Promise<SchemaAndValue> {
    if (this.serializerType === 'avro') {
      return value === null
        ? Object.freeze({ schema: null, value: null })
        : this.fromAvroCloudEvent(topic, value);
    }
    if (value === null) return Object.freeze({ schema: null, value: null });
    const parsed = this.cloudEventsJsonConverter!.toConnectData(topic, value).value;
    validateCloudEvent(parsed);
    if (!isRecord(parsed)) throw new ConnectDataError('CloudEvent must be a JSON object');
    const event: Record<string, unknown> = { ...parsed };
    if (Object.hasOwn(event, 'data') && event['data'] !== null) {
      if (this.dataSerializerType === 'json') {
        const encodedData = Buffer.from(stringifyConnectJson(event['data']), 'utf8');
        event['data'] = this.dataJsonConverter!.toConnectData(topic, encodedData).value;
      } else {
        const encodedData = event['data'];
        if (typeof encodedData !== 'string') throw new ConnectDataError('CloudEvent Avro data must be Base64 text');
        event['data'] = (await toConnectDataAsync(
          this.requireAvroConverter(), topic, Buffer.from(encodedData, 'base64'),
        )).value;
      }
    }
    return Object.freeze({ schema: null, value: Object.freeze(event) });
  }

  close(): void {
    this.cloudEventsJsonConverter?.close();
    this.dataJsonConverter?.close();
    this.cloudEventsJsonConverter = undefined;
    this.dataJsonConverter = undefined;
    const avroConverter = this.avroConverter;
    this.avroConverter = undefined;
    avroConverter?.close();
    this.schemaRegistryUrls = [];
    this.apicurioRegistry = false;
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private eventId(source: Struct, headers: readonly RecordHeader[]): string {
    if (this.metadataSources.id === 'header') return requireStringHeader(headers, 'id');
    if (this.metadataSources.id === 'generate') return generatedEventId(source);
    throw new ConnectDataError('CloudEvents id cannot be read from the Debezium record value');
  }

  private eventType(connectorType: string, headers: readonly RecordHeader[]): string {
    if (this.metadataSources.type === 'header') return requireStringHeader(headers, 'type');
    if (this.metadataSources.type === 'generate') return `io.debezium.connector.${connectorType}.DataChangeEvent`;
    throw new ConnectDataError('CloudEvents type cannot be read from the Debezium record value');
  }

  private dataSchema(connectorType: string, envelopeSchema: Schema, headers: readonly RecordHeader[]): Schema {
    let name = `io.debezium.connector.${connectorType}.Data`;
    if (this.metadataSources.dataSchemaName === 'header' && this.dataSchemaNameFromHeaderEnable) {
      name = requireStringHeader(headers, 'dataSchemaName');
    }
    const names: string[] = [EnvelopeFieldName.BEFORE, EnvelopeFieldName.AFTER];
    if (connectorType === 'mongodb' && envelopeSchema.field('updateDescription') !== undefined) {
      names.push('updateDescription');
    }
    const fields: SchemaFieldDefinition[] = names.map((fieldName) => {
      const field = envelopeSchema.field(fieldName);
      if (field === undefined) throw new ConnectDataError(`Debezium envelope schema does not contain ${fieldName}`);
      return { name: fieldName, schema: field.schema };
    });
    return Schema.struct(fields, { name });
  }

  private buildCloudEvent(
    source: Struct,
    operation: string,
    transaction: Struct | null,
    transactionSchema: Schema | null,
    sourceName: unknown,
    id: string,
    type: string,
    time: string,
    dataContentType: string,
    dataSchemaUri: string | undefined,
    dataSchema: Schema,
    data: unknown,
    headers: readonly RecordHeader[],
  ): { readonly schema: Schema; readonly value: Struct } {
    const fields: SchemaFieldDefinition[] = [
      { name: 'id', schema: Schema.STRING_SCHEMA },
      { name: 'source', schema: Schema.STRING_SCHEMA },
      { name: 'specversion', schema: Schema.STRING_SCHEMA },
      { name: 'type', schema: Schema.STRING_SCHEMA },
      { name: 'time', schema: Schema.STRING_SCHEMA },
      { name: 'datacontenttype', schema: Schema.STRING_SCHEMA },
    ];
    if (dataSchemaUri !== undefined) fields.push({ name: 'dataschema', schema: Schema.STRING_SCHEMA });
    if (this.tracingAttributesEnable) {
      fields.push({ name: 'traceparent', schema: Schema.primitive('string', { optional: true }) });
    }
    const extensions = this.extensionAttributesEnable
      ? extensionFields(source.schema, transactionSchema)
      : [];
    fields.push(...extensions.map((extension) => ({ name: extension.name, schema: extension.schema })));
    fields.push({
      name: 'data',
      schema: this.dataSerializerType === 'avro' ? Schema.BYTES_SCHEMA : dataSchema,
    });
    const schemaName = this.cloudEventsSchemaName ??
      `${stringValue(sourceName)}.${stringValue(sourceField(source, 'db'))}.CloudEvents.Envelope`;
    const schema = Schema.struct(fields, { name: adjustSchemaName(schemaName, this.schemaNameAdjustmentMode) });
    const event = new Struct(schema)
      .put('id', id)
      .put('source', `/debezium/${requireStringField(source, 'connector')}/${stringValue(sourceName)}`)
      .put('specversion', '1.0')
      .put('type', type)
      .put('time', time)
      .put('datacontenttype', dataContentType);
    if (dataSchemaUri !== undefined) event.put('dataschema', dataSchemaUri);
    if (this.tracingAttributesEnable) {
      const traceParent = this.metadataSources.traceParent === 'header'
        ? optionalStringHeader(headers, 'traceparent')
        : null;
      event.put('traceparent', traceParent);
    }
    if (this.extensionAttributesEnable) {
      event.put(adjustExtensionName(EnvelopeFieldName.OPERATION), operation);
      for (const field of source.schema.fields) {
        const sourceValue = source.get(field.name);
        event.put(adjustExtensionName(field.name), extensionValue(field.schema, sourceValue));
      }
      if (transaction !== null) {
        for (const field of transaction.schema.fields) {
          const transactionValue = transaction.get(field.name);
          event.put(adjustExtensionName(`${TRANSACTION_EXTENSION_PREFIX}${field.name}`),
            extensionValue(field.schema, transactionValue));
        }
      }
    }
    event.put('data', data);
    return Object.freeze({ schema, value: event });
  }

  private dataSchemaUri(serializedData: Uint8Array): string {
    if (serializedData.length < 5) throw new ConnectDataError('Avro converter returned a message without a schema ID prefix');
    const schemaId = Buffer.from(serializedData).readInt32BE(1);
    return this.schemaRegistryUrls.map((registryUrl) => {
      const url = new URL(registryUrl);
      if (this.apicurioRegistry) {
        const registryApi = '/apis/registry/v3';
        const compatibilityApi = '/apis/ccompat/v7';
        const registryIndex = url.pathname.indexOf(registryApi);
        if (registryIndex >= 0) url.pathname = `${url.pathname.slice(0, registryIndex)}${compatibilityApi}`;
        else if (!url.pathname.endsWith(compatibilityApi)) {
          url.pathname = `${url.pathname.replace(/\/$/, '')}${compatibilityApi}`;
        }
      }
      url.pathname = `${url.pathname.replace(/\/$/, '')}${SCHEMA_REGISTRY_PATH}${schemaId}`;
      return url.toString();
    }).join(',');
  }

  private requireAvroConverter(): Converter {
    const converter = this.avroConverter;
    if (converter === undefined) throw new ConnectDataError('Avro serialization is not configured for CloudEvents');
    return converter;
  }

  private async fromAvroCloudEvent(topic: string, value: Uint8Array): Promise<SchemaAndValue> {
    const serialized = await toConnectDataAsync(this.requireAvroConverter(), topic, value);
    if (serialized.schema === null || !(serialized.value instanceof Struct)) {
      throw new ConnectDataError('Avro CloudEvent must decode to a schema-aware struct');
    }
    validateCloudEventStruct(serialized.value);
    const data = serialized.value.get<unknown>('data');
    if (!(data instanceof Uint8Array)) throw new ConnectDataError('Avro CloudEvent data must be bytes');
    const decodedData = await toConnectDataAsync(this.requireAvroConverter(), `${topic}${DATA_SCHEMA_SUFFIX}`, data);
    if (decodedData.schema === null) throw new ConnectDataError('Avro CloudEvent data did not include a schema');
    const fields = serialized.schema.fields.map((field): SchemaFieldDefinition => ({
      name: field.name,
      schema: field.name === 'data' ? decodedData.schema! : field.schema,
    }));
    const schema = Schema.struct(fields, schemaOptions(serialized.schema));
    const event = new Struct(schema);
    for (const field of serialized.schema.fields) {
      event.put(field.name, field.name === 'data' ? decodedData.value : serialized.value.get(field.name));
    }
    return Object.freeze({ schema, value: event });
  }
}

function generatedEventId(source: Struct): string {
  const connector = requireStringField(source, 'connector');
  switch (connector) {
    case 'postgresql':
      return `name:${stringValue(sourceField(source, 'name'))};lsn:${stringValue(sourceField(source, 'lsn'))};` +
        `txId:${stringValue(sourceField(source, 'txId'))};sequence:${stringValue(sourceField(source, 'sequence'))}`;
    case 'mysql':
    case 'mariadb':
      return `name:${stringValue(sourceField(source, 'name'))};file:${stringValue(sourceField(source, 'file'))};` +
        `pos:${stringValue(sourceField(source, 'pos'))}`;
    case 'mongodb':
      return `name:${stringValue(sourceField(source, 'name'))};ts:${stringValue(sourceField(source, 'ts_ms'))};` +
        `ord:${stringValue(sourceField(source, 'ord'))}`;
    case 'oracle':
      return `name:${stringValue(sourceField(source, 'name'))};scn:${stringValue(sourceField(source, 'scn'))};` +
        `commit_scn:${stringValue(sourceField(source, 'commit_scn'))};lcr_position:${stringValue(sourceField(source, 'lcr_position'))}`;
    case 'sqlserver':
      return `name:${stringValue(sourceField(source, 'name'))};change_lsn:${stringValue(sourceField(source, 'change_lsn'))};` +
        `commit_lsn:${stringValue(sourceField(source, 'commit_lsn'))};event_serial_no:${stringValue(sourceField(source, 'event_serial_no'))}`;
    default:
      throw new ConnectDataError(`No CloudEvents ID maker is registered for connector type ${connector}`);
  }
}

function extensionFields(sourceSchema: Schema, transactionSchema: Schema | null): readonly { name: string; schema: Schema }[] {
  const fields = [{ name: adjustExtensionName(EnvelopeFieldName.OPERATION), schema: Schema.STRING_SCHEMA }];
  for (const field of sourceSchema.fields) {
    fields.push({ name: adjustExtensionName(field.name), schema: extensionSchema(field.schema, false) });
  }
  if (transactionSchema !== null) {
    for (const field of transactionSchema.fields) {
      fields.push({
        name: adjustExtensionName(`${TRANSACTION_EXTENSION_PREFIX}${field.name}`),
        schema: extensionSchema(field.schema, true),
      });
    }
  }
  return fields;
}

function extensionSchema(schema: Schema, alwaysOptional: boolean): Schema {
  const options = schema.optional || alwaysOptional ? { optional: true } : {};
  switch (schema.type) {
    case 'boolean': return Schema.primitive('boolean', options);
    case 'int8':
    case 'int16':
    case 'int32': return Schema.primitive('int32', options);
    case 'int64':
    case 'string': return Schema.primitive('string', options);
    default:
      throw new ConnectDataError(`CloudEvents extension attribute cannot use ${schema.type} values`);
  }
}

function extensionValue(schema: Schema, value: unknown): unknown {
  if (value === null) return null;
  if (schema.type === 'int64') return stringValue(value);
  if (schema.type === 'int8' || schema.type === 'int16' || schema.type === 'int32') return Number(value);
  return value;
}

function adjustExtensionName(name: string): string {
  return DEBEZIUM_EXTENSION_PREFIX + [...name].filter((character) => /^[A-Za-z0-9]$/.test(character)).join('');
}

function adjustSchemaName(name: string, mode: 'none' | 'avro' | 'avro_unicode'): string {
  if (mode === 'none') return name;
  let result = '';
  for (let index = 0; index < name.length; index++) {
    const unit = name.charCodeAt(index);
    const first = index === 0;
    const isLetter = (unit >= 65 && unit <= 90) || (unit >= 97 && unit <= 122);
    const isDigit = unit >= 48 && unit <= 57;
    if ((first ? isLetter || (mode === 'avro' && unit === 95) : isLetter || isDigit || unit === 46 ||
      (mode === 'avro' && unit === 95))) {
      result += name[index];
    } else if (mode === 'avro_unicode') {
      result += `_u${unit.toString(16).padStart(unit <= 255 ? 4 : 1, '0')}`;
    } else {
      result += first && isDigit ? `_${name[index]}` : '_';
    }
  }
  return result;
}

function propertiesWithPrefix(config: Readonly<Record<string, unknown>>, prefix: string): Record<string, unknown> {
  return Object.fromEntries(Object.entries(config)
    .filter(([key]) => key.startsWith(prefix))
    .map(([key, value]) => [key.slice(prefix.length), value]));
}

function serializerType(value: unknown, fallback: SerializerType, name: string): SerializerType {
  if (value === undefined) return fallback;
  if (typeof value === 'string' && value.trim().toLowerCase() === 'json') return 'json';
  if (typeof value === 'string' && value.trim().toLowerCase() === 'avro') return 'avro';
  throw new ConnectDataError(`${name} must be json or avro`);
}

function parseMetadataSources(
  value: unknown,
  tracingEnabled: boolean,
  dataSchemaNameFromHeaderEnabled: boolean,
): MetadataSources {
  const entries = typeof value === 'string'
    ? value.split(',').map((entry) => entry.trim()).filter(Boolean)
    : Array.isArray(value) && value.every((entry) => typeof entry === 'string')
      ? value.map((entry) => entry.trim()).filter(Boolean)
      : null;
  if (entries === null || entries.length === 0 || (entries[0] !== 'value' && entries[0] !== 'header')) {
    throw new ConnectDataError('metadata.source must start with value or header');
  }
  const global = entries[0];
  let id: MetadataSourceValue = global;
  let type: MetadataSourceValue = global;
  let traceParent: MetadataSourceValue = global;
  let dataSchemaName: MetadataSourceValue = global;
  for (const entry of entries.slice(1)) {
    const separator = entry.indexOf(':');
    if (separator < 1 || separator === entry.length - 1) throw new ConnectDataError(`metadata.source entry ${entry} must use field:source`);
    const field = entry.slice(0, separator);
    const source = entry.slice(separator + 1).toLowerCase();
    if (source !== 'header' && source !== 'generate') {
      throw new ConnectDataError(`metadata.source ${field} must use header or generate`);
    }
    if (field === 'id') id = source;
    else if (field === 'type') type = source;
    else if (field === 'traceparent') traceParent = source;
    else if (field === 'dataSchemaName') dataSchemaName = source;
    else throw new ConnectDataError(`metadata.source field ${field} is not supported`);
  }
  if (traceParent === 'header' && !tracingEnabled) traceParent = 'generate';
  if (dataSchemaName === 'header' && !dataSchemaNameFromHeaderEnabled) dataSchemaName = 'generate';
  return Object.freeze({ global, id, type, traceParent, dataSchemaName });
}

function readBoolean(value: unknown, fallback: boolean, name: string): boolean {
  if (value === undefined) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && /^(true|false)$/i.test(value)) return value.toLowerCase() === 'true';
  throw new ConnectDataError(`${name} must be true or false`);
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value;
}

function sourceField(source: Struct, name: string): unknown {
  if (source.schema.field(name) === undefined) {
    throw new ConnectDataError(`Source metadata does not contain field ${name}`);
  }
  return source.get(name);
}

function requireStringField(struct: Struct, name: string): string {
  const value = sourceField(struct, name);
  if (typeof value !== 'string') throw new ConnectDataError(`CloudEvents field ${name} must be a string`);
  return value;
}

function requireStructField(struct: Struct, name: string): Struct {
  const value = sourceField(struct, name);
  if (!(value instanceof Struct)) throw new ConnectDataError(`Debezium envelope field ${name} must be a struct`);
  return value;
}

function optionalStructField(struct: Struct, name: string): Struct | null {
  const field = struct.schema.field(name);
  if (field === undefined) return null;
  const value = struct.get(name);
  if (value === null) return null;
  if (!(value instanceof Struct)) throw new ConnectDataError(`Debezium envelope field ${name} must be a struct or null`);
  return value;
}

function lastHeader(headers: readonly RecordHeader[], name: string): RecordHeader | undefined {
  for (let index = headers.length - 1; index >= 0; index--) {
    const header = headers[index];
    if (header?.key === name) return header;
  }
  return undefined;
}

function requireStringHeader(headers: readonly RecordHeader[], name: string): string {
  const header = lastHeader(headers, name);
  if (header === undefined || typeof header.value !== 'string') {
    throw new ConnectDataError(`Header ${name} must contain a string value`);
  }
  return header.value;
}

function optionalStringHeader(headers: readonly RecordHeader[], name: string): string | null {
  const header = lastHeader(headers, name);
  if (header === undefined || header.value === null || header.value === undefined) return null;
  if (typeof header.value !== 'string') throw new ConnectDataError(`Header ${name} must contain a string value`);
  return header.value;
}

function requireStructHeader(headers: readonly RecordHeader[], name: string): Struct {
  const value = lastHeader(headers, name)?.value;
  if (!(value instanceof Struct)) throw new ConnectDataError(`Header ${name} must contain a struct value`);
  return value;
}

function optionalStructHeader(headers: readonly RecordHeader[], name: string): Struct | null {
  const value = lastHeader(headers, name)?.value;
  if (value === undefined || value === null) return null;
  if (!(value instanceof Struct)) throw new ConnectDataError(`Header ${name} must contain a struct value`);
  return value;
}

function formatEventTime(value: unknown): string {
  const milliseconds = typeof value === 'bigint' ? Number(value) : value;
  if (typeof milliseconds !== 'number' || !Number.isFinite(milliseconds)) {
    throw new ConnectDataError('Debezium source ts_ms must be a finite number');
  }
  const date = new Date(milliseconds);
  if (Number.isNaN(date.getTime())) throw new ConnectDataError('Debezium source ts_ms is outside the supported date range');
  return date.toISOString();
}

function stringValue(value: unknown): string {
  return value === null || value === undefined ? 'null' : String(value);
}

function copyFields(source: Struct, schema: Schema): Struct {
  const value = new Struct(schema);
  for (const field of schema.fields) value.put(field.name, source.get(field.name));
  return value;
}

function structToPlainObject(value: Struct, schema: Schema): Record<string, unknown> {
  const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const field of schema.fields) {
    const member = value.get(field.name);
    if (field.name === 'data' && member instanceof Struct) {
      result[field.name] = structToPlainObject(member, field.schema);
    } else if (field.schema.type === 'int64' && member !== null) {
      result[field.name] = stringValue(member);
    } else {
      result[field.name] = member;
    }
  }
  return result;
}

function schemaOptions(schema: Schema): SchemaOptions {
  return {
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
    ...(Object.keys(schema.parameters).length === 0 ? {} : { parameters: schema.parameters }),
    ...(schema.optional ? { optional: true } : {}),
  };
}

function validateCloudEvent(value: unknown): void {
  if (!isRecord(value)) throw new ConnectDataError('CloudEvent must be a JSON object');
  for (const name of ['id', 'source', 'specversion', 'type']) {
    if (typeof value[name] !== 'string' || value[name].length === 0) {
      throw new ConnectDataError(`CloudEvent requires a non-empty string ${name} attribute`);
    }
  }
  if (value['specversion'] !== '1.0') throw new ConnectDataError('CloudEvent specversion must be 1.0');
}

function validateCloudEventStruct(value: Struct): void {
  for (const name of ['id', 'source', 'specversion', 'type']) {
    const member = value.get(name);
    if (typeof member !== 'string' || member.length === 0) {
      throw new ConnectDataError(`CloudEvent requires a non-empty string ${name} attribute`);
    }
  }
  if (value.get('specversion') !== '1.0') throw new ConnectDataError('CloudEvent specversion must be 1.0');
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
