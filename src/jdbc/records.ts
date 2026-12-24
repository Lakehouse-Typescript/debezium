import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import { Envelope } from '../connect/envelope.js';
import type { SinkRecord } from '../connect/sink-record.js';
import type { NormalizedJdbcSinkOptions } from './config.js';
import type { JdbcChangeField, JdbcTableIdentifier } from './dialect.js';

export type JdbcChangeOperation = 'write' | 'delete' | 'truncate' | 'ignore';

export interface JdbcSinkChange {
  readonly operation: JdbcChangeOperation;
  readonly table: JdbcTableIdentifier;
  readonly fields: ReadonlyMap<string, JdbcChangeField>;
  readonly keys: ReadonlyMap<string, JdbcChangeField>;
  readonly keyColumns: readonly string[];
}

const UNRESOLVED_TABLE: JdbcTableIdentifier = Object.freeze({ name: '' });

export function resolveJdbcSinkChange(record: SinkRecord, options: NormalizedJdbcSinkOptions): JdbcSinkChange {
  if (record.valueSchema?.name?.includes('SchemaChangeValue') === true) {
    return Object.freeze({ operation: 'ignore', table: UNRESOLVED_TABLE, fields: new Map(), keys: new Map(), keyColumns: Object.freeze([]) });
  }

  const originalValue = unwrapCloudEvent(record.value, record.valueSchema);
  const valueStruct = asStruct(originalValue);
  const envelope = valueStruct !== null && (Envelope.isEnvelopeSchema(valueStruct.schema) ||
    (valueStruct.schema.field('before') !== undefined && valueStruct.schema.field('after') !== undefined &&
      valueStruct.schema.field('source') !== undefined))
    ? valueStruct
    : null;
  const source = envelope !== null && envelope.schema.field('source') !== undefined ? envelope.get('source') : null;
  const table = tryResolveTable(record.topic, options, source);
  if (table === null && record.value !== null) {
    throw new ConnectDataError(`collection.name.format needs a source block, which the record from topic ${record.topic} does not have`);
  }
  if (table === null) {
    return Object.freeze({ operation: 'ignore', table: UNRESOLVED_TABLE, fields: new Map(), keys: new Map(), keyColumns: Object.freeze([]) });
  }
  const operationValue = envelope !== null && envelope.schema.field('op') !== undefined
    ? envelope.get('op')
    : null;
  const operation = typeof operationValue === 'string' ? operationValue : null;
  if (operation === 't') {
    return Object.freeze({ operation: 'truncate', table, fields: new Map(), keys: new Map(), keyColumns: Object.freeze([]) });
  }
  const isDelete = operation === 'd' || originalValue === null;
  if (isDelete && (!options.deleteEnabled || (record.value === null && !hasTombstoneKey(record, options)))) {
    return Object.freeze({ operation: 'ignore', table, fields: new Map(), keys: new Map(), keyColumns: Object.freeze([]) });
  }
  const payload = envelope === null
    ? originalValue
    : operation === 'd'
      ? envelope.get('before')
      : operation === null
        ? originalValue
        : envelope.get('after');
  const payloadFields = filterPayloadFields(
    fieldMap(payload, envelope === null ? record.valueSchema : nestedSchema(envelope, operation === 'd' ? 'before' : 'after')),
    record.topic,
    options,
  );
  const keys = resolveKeyFields(record, payload, options);
  const keyColumns = Object.freeze([...keys.keys()]);
  const fields = new Map(payloadFields);
  for (const [name, key] of keys) fields.set(name, key);

  if (isDelete) {
    return Object.freeze({
      operation: 'delete',
      table,
      fields,
      keys,
      keyColumns,
    });
  }
  return Object.freeze({ operation: 'write', table, fields, keys, keyColumns });
}

/** A null value has no key fields, and Debezium tombstones only carry headers that a transformation added. */
function hasTombstoneKey(record: SinkRecord, options: NormalizedJdbcSinkOptions): boolean {
  if (options.primaryKeyMode !== 'record_header') return options.primaryKeyMode === 'record_key';
  const names = new Set(record.headers.map((header) => header.key));
  return options.primaryKeyFields.length === 0 ? names.size > 0 : options.primaryKeyFields.every((field) => names.has(field));
}

function filterPayloadFields(
  fields: ReadonlyMap<string, JdbcChangeField>,
  topic: string,
  options: NormalizedJdbcSinkOptions,
): Map<string, JdbcChangeField> {
  const include = options.fieldIncludeList;
  const exclude = options.fieldExcludeList;
  if (include.length === 0 && exclude.length === 0) return new Map(fields);
  const matches = (field: string, selectors: NormalizedJdbcSinkOptions['fieldIncludeList']): boolean =>
    selectors.some((selector) => selector.field === field && (selector.topic === null || selector.topic === topic));
  return new Map([...fields].filter(([name]) => include.length > 0
    ? matches(name, include)
    : !matches(name, exclude)));
}

export function resolveTable(topic: string, options: NormalizedJdbcSinkOptions): JdbcTableIdentifier {
  const table = tryResolveTable(topic, options, undefined);
  if (table === null) throw new ConnectDataError(`Could not resolve a table name for topic ${topic}`);
  return table;
}

function tryResolveTable(
  topic: string,
  options: NormalizedJdbcSinkOptions,
  source: unknown,
): JdbcTableIdentifier | null {
  const parts = topic.split('.');
  const originalTable = parts.at(-1) ?? topic;
  const originalSchema = parts.length > 1 ? parts.at(-2)! : '';
  const formattedCollection = formatName(
    options.collectionNameFormat,
    topic.replaceAll('.', '_'),
    originalSchema,
    originalTable,
  );
  const sourceResolved = resolveSourceFields(formattedCollection, source);
  if (sourceResolved === null) return null;
  const collectionParts = sourceResolved.split('.');
  const schema = collectionParts.length > 1 ? collectionParts.at(-2)! : '';
  const sourceTable = collectionParts.at(-1) ?? originalTable;
  const formattedTable = formatName(options.collectionTableFormat, sourceResolved, schema, sourceTable);
  return Object.freeze({ name: schema.length === 0 ? formattedTable : `${schema}.${formattedTable}` });
}

function resolveKeyFields(
  record: SinkRecord,
  payload: unknown,
  options: NormalizedJdbcSinkOptions,
): Map<string, JdbcChangeField> {
  let source: Map<string, JdbcChangeField>;
  switch (options.primaryKeyMode) {
    case 'none':
      return new Map();
    case 'kafka':
      source = new Map([
        ['__connect_topic', { name: '__connect_topic', schema: Schema.STRING_SCHEMA, value: record.originalTopic }],
        ['__connect_partition', { name: '__connect_partition', schema: Schema.INT32_SCHEMA, value: record.originalKafkaPartition }],
        ['__connect_offset', { name: '__connect_offset', schema: Schema.INT64_SCHEMA, value: record.originalKafkaOffset }],
      ]);
      break;
    case 'record_key':
      source = fieldMap(record.key, record.keySchema);
      if (record.keySchema !== null && record.keySchema.type !== 'struct' && options.primaryKeyFields.length === 1) {
        const fieldName = options.primaryKeyFields[0]!;
        source = new Map([[fieldName, { name: fieldName, schema: record.keySchema, value: record.key }]]);
      }
      break;
    case 'record_value':
      source = fieldMap(payload, payloadSchema(record, payload));
      break;
    case 'record_header':
      source = new Map(record.headers.map((header) => [header.key, {
        name: header.key,
        schema: header.schema ?? null,
        value: header.value ?? null,
      }]));
      break;
  }
  if (source.size === 0) throw new ConnectDataError(`primary.key.mode ${options.primaryKeyMode} requires key fields`);
  const requestedFields = options.primaryKeyFields.length === 0
    ? [...source.keys()]
    : options.primaryKeyFields;
  const selected = new Map<string, JdbcChangeField>();
  for (const fieldName of requestedFields) {
    const field = source.get(fieldName);
    if (field === undefined) throw new ConnectDataError(`Primary key field ${fieldName} is missing from ${options.primaryKeyMode}`);
    selected.set(fieldName, field);
  }
  return selected;
}

function payloadSchema(record: SinkRecord, payload: unknown): Schema | null {
  if (payload instanceof Struct) return payload.schema;
  return record.valueSchema;
}

function nestedSchema(envelope: Struct, fieldName: 'before' | 'after'): Schema | null {
  const schema = envelope.schema.field(fieldName)?.schema;
  return schema?.type === 'struct' ? schema : null;
}

function fieldMap(value: unknown, schema: Schema | null): Map<string, JdbcChangeField> {
  if (value instanceof Struct) {
    return new Map(value.schema.fields.map((field) => [field.name, {
      name: field.name,
      schema: field.schema,
      value: value.has(field.name)
        ? value.get(field.name)
        : field.schema.hasDefaultValue ? field.schema.defaultValue : null,
    }]));
  }
  if (isRecord(value)) {
    const values = new Map<string, JdbcChangeField>();
    for (const [name, fieldValue] of Object.entries(value)) {
      values.set(name, { name, schema: schema?.field(name)?.schema ?? null, value: fieldValue });
    }
    return values;
  }
  if (schema?.type === 'struct' && value === null) return new Map();
  return new Map();
}

function asStruct(value: unknown): Struct | null {
  return value instanceof Struct ? value : null;
}

function unwrapCloudEvent(value: unknown, schema: Schema | null): unknown {
  if (value instanceof Struct && schema?.name?.includes('CloudEvents.Envelope') && value.schema.field('data') !== undefined) {
    return value.get('data');
  }
  if (isRecord(value) && schema?.name?.includes('CloudEvents.Envelope') && Object.hasOwn(value, 'data')) {
    return value.data;
  }
  return value;
}

function formatName(format: string, topic: string, schema: string, table: string): string {
  return format
    .replaceAll('${topic}', () => topic)
    .replaceAll('${schema}', () => schema)
    .replaceAll('${table}', () => table);
}

function resolveSourceFields(format: string, source: unknown): string | null {
  const placeholders = [...format.matchAll(/\$\{source\.([^}]+)}/g)];
  if (placeholders.length === 0) return format;
  if (!(source instanceof Struct)) return null;
  let result = format;
  for (const placeholder of placeholders) {
    const fieldName = placeholder[1]!;
    const field = source.schema.field(fieldName);
    if (field === undefined) throw new ConnectDataError(`collection.name.format source field ${fieldName} does not exist`);
    const value = source.get(fieldName);
    if (typeof value !== 'string') throw new ConnectDataError(`collection.name.format source field ${fieldName} must be a string`);
    result = result.replaceAll(placeholder[0]!, () => value);
  }
  return result;
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}
