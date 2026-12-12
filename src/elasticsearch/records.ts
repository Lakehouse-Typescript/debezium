import { ConnectDataError, Struct } from '../connect/data.js';
import type { SinkRecord } from '../connect/sink-record.js';
import type { NormalizedElasticsearchOptions } from './config.js';

export type ElasticsearchSinkOperation =
  | { readonly type: 'write'; readonly index: string; readonly id: string | undefined; readonly document: unknown; readonly method: string; readonly pipeline: string | undefined }
  | { readonly type: 'delete'; readonly index: string; readonly id: string }
  | { readonly type: 'truncate'; readonly index: string }
  | { readonly type: 'skip'; readonly reason: string };

const ENVELOPE_OPERATIONS = new Set(['c', 'r', 'u', 'd', 't', 'm']);

export function resolveElasticsearchSinkOperation(
  record: SinkRecord,
  options: NormalizedElasticsearchOptions,
): ElasticsearchSinkOperation {
  const value = record.value;
  if (value === null) return resolveTombstone(record, options);

  const envelopeOperation = stringValue(getField(value, 'op'));
  const isEnvelope = envelopeOperation !== null && ENVELOPE_OPERATIONS.has(envelopeOperation) &&
    (hasField(value, 'after') || hasField(value, 'source'));
  const flatOp = stringValue(getMarker(record, value, '__op'));
  const flatDeleted = truthy(getMarker(record, value, '__deleted'));
  const isFlattened = flatOp !== null || hasField(value, '__op') || hasField(value, '__deleted') ||
    record.headers.some((header) => header.key === '__op' || header.key === '__deleted');

  if (options.eventFormat === 'debezium' && !isEnvelope && !isFlattened) {
    throw new ConnectDataError('event.format=debezium requires an envelope or flattened Debezium record');
  }
  if (options.eventFormat === 'plain') return createWrite(record, value, sourceFrom(value), options);

  if (isEnvelope) {
    switch (envelopeOperation) {
      case 'c':
      case 'r':
      case 'u':
        return createWrite(record, getField(value, 'after'), getField(value, 'source'), options, envelopeOperation);
      case 'd':
        return createDelete(record, options, getField(value, 'before'), getField(value, 'source'));
      case 't': {
        const index = resolveIndex(record, getField(value, 'source'), options);
        return options.truncateMode === 'ignore'
          ? Object.freeze({ type: 'skip', reason: 'truncate events are disabled' })
          : options.truncateMode === 'fail'
            ? (() => { throw new ConnectDataError('Truncate event received while truncate.mode=fail'); })()
            : Object.freeze({ type: 'truncate', index });
      }
      case 'm': return Object.freeze({ type: 'skip', reason: 'logical message event' });
      default: throw new ConnectDataError('Unknown Debezium envelope operation ' + String(envelopeOperation));
    }
  }

  if (isFlattened) {
    if (flatDeleted || flatOp === 'd') return createDelete(record, options, value, sourceFrom(value));
    if (flatOp !== null && !ENVELOPE_OPERATIONS.has(flatOp)) {
      throw new ConnectDataError('Unknown flattened Debezium operation ' + flatOp);
    }
    if (flatOp === 'm') return Object.freeze({ type: 'skip', reason: 'logical message event' });
    if (flatOp === 't') {
      const index = resolveIndex(record, sourceFrom(value), options);
      return options.truncateMode === 'ignore'
        ? Object.freeze({ type: 'skip', reason: 'truncate events are disabled' })
        : options.truncateMode === 'fail'
          ? (() => { throw new ConnectDataError('Truncate event received while truncate.mode=fail'); })()
          : Object.freeze({ type: 'truncate', index });
    }
    const document = withoutFlattenedMarkers(value);
    return createWrite(record, document, sourceFrom(value), options, flatOp ?? undefined);
  }

  return createWrite(record, value, undefined, options);
}

function resolveTombstone(record: SinkRecord, options: NormalizedElasticsearchOptions): ElasticsearchSinkOperation {
  const mode = options.tombstoneMode === 'auto' ? 'delete' : options.tombstoneMode;
  if (mode === 'ignore') return Object.freeze({ type: 'skip', reason: 'tombstone ignored' });
  if (mode === 'fail') throw new ConnectDataError('Tombstone received while tombstone.mode=fail');
  return createDelete(record, options);
}

function createDelete(record: SinkRecord, options: NormalizedElasticsearchOptions, payload?: unknown, source?: unknown): ElasticsearchSinkOperation {
  if (!options.deleteEnabled) return Object.freeze({ type: 'skip', reason: 'delete.enabled=false' });
  const id = resolveDocumentId(record, payload, options);
  if (id === undefined) throw new ConnectDataError('Delete event requires a document ID');
  return Object.freeze({ type: 'delete', index: resolveIndex(record, source, options), id });
}

function createWrite(
  record: SinkRecord,
  value: unknown,
  source: unknown,
  options: NormalizedElasticsearchOptions,
  operationCode?: string,
): ElasticsearchSinkOperation {
  const document = applyFieldFilters(toJsonValue(value), options);
  if (document === null || typeof document !== 'object' || Array.isArray(document)) {
    throw new ConnectDataError('Elasticsearch sink requires a structured document value');
  }
  const withMetadata = addMetadata(document as Record<string, unknown>, record, options, record.value);
  const idPayload = value;
  const id = resolveDocumentId(record, idPayload, options);
  const method = operationCode === undefined ? options.writeMethod : resolveWriteMethod(operationCode, options);
  const pipeline = method === 'index' || method === 'create' ? options.ingestPipeline : undefined;
  return Object.freeze({
    type: 'write',
    index: resolveIndex(record, source, options),
    id,
    document: withMetadata,
    method,
    pipeline,
  });
}

function resolveWriteMethod(operationCode: string, options: NormalizedElasticsearchOptions): string {
  return options.writeMethodPerOperation[operationCode] ?? options.writeMethod;
}

function resolveDocumentId(record: SinkRecord, payload: unknown, options: NormalizedElasticsearchOptions): string | undefined {
  let value: unknown;
  switch (options.primaryKeyMode) {
    case 'none': return undefined;
    case 'kafka': value = [record.topic, record.kafkaPartition, record.kafkaOffset.toString()]; break;
    case 'record_key': value = record.key; break;
    case 'record_value': value = payload; break;
    case 'record_header': value = new Map(record.headers.map((header) => [header.key, header.value])); break;
  }
  if (value === null || value === undefined) {
    throw new ConnectDataError('Document ID source is null for primary.key.mode=' + options.primaryKeyMode);
  }
  let id: string;
  if (options.primaryKeyMode === 'kafka') {
    id = (value as readonly unknown[]).map(stringifyIdPart).join(options.documentIdSeparator);
  } else if (options.primaryKeyMode === 'record_key' && isScalar(value)) {
    id = stringifyIdPart(value);
  } else if (options.primaryKeyMode === 'record_key' && isBytes(value)) {
    id = Buffer.from(value).toString('base64');
  } else {
    const fields = entries(value);
    const names = options.primaryKeyFields.length > 0
      ? options.primaryKeyFields
      : options.primaryKeyMode === 'record_key' && value instanceof Struct
        ? value.schema.fields.map((field) => field.name)
        : fields.map(([name]) => name);
    if (names.length === 0) throw new ConnectDataError('No fields are available to create a document ID');
    id = names.map((name) => {
      const fieldValue = getField(value, name);
      if (fieldValue === null || fieldValue === undefined) throw new ConnectDataError('Document ID field ' + name + ' is null or missing');
      return stringifyIdPart(fieldValue);
    }).join(options.documentIdSeparator);
  }
  if (Buffer.byteLength(id, 'utf8') > 512) throw new ConnectDataError('Elasticsearch document IDs cannot exceed 512 UTF-8 bytes');
  return id;
}

function resolveIndex(record: SinkRecord, source: unknown, options: NormalizedElasticsearchOptions): string {
  const override = options.topicToResourceMapping.get(record.topic);
  const sourceRecord = isObject(source) ? source : inferSourceFromTopic(record.topic);
  const replacements: Record<string, unknown> = {
    topic: record.topic.replaceAll('.', '_'),
    'source.db': getField(sourceRecord, 'db'),
    'source.schema': getField(sourceRecord, 'schema'),
    'source.table': getField(sourceRecord, 'table') ?? getField(sourceRecord, 'collection'),
    'source.collection': getField(sourceRecord, 'collection'),
    database: getField(sourceRecord, 'db'),
    schema: getField(sourceRecord, 'schema'),
    table: getField(sourceRecord, 'table') ?? getField(sourceRecord, 'collection'),
  };
  let name = override ?? options.collectionNameFormat;
  name = name.replace(/\$\{([^}]+)\}/g, (_match, placeholder: string) => {
    const value = replacements[placeholder];
    return value === null || value === undefined ? '' : String(value);
  });
  if (name.length === 0) throw new ConnectDataError('Resolved Elasticsearch resource name is empty for topic ' + record.topic);
  if (!isValidResourceName(name)) {
    if (options.invalidNameHandling === 'fail') throw new ConnectDataError('Invalid Elasticsearch resource name: ' + name);
    const replacement = options.resourceNameReplacement.length === 0 ? '_' : options.resourceNameReplacement;
    name = name.toLowerCase().replace(/[^a-z0-9._+-]/g, replacement).replace(/^[._+-]+/, '').slice(0, 255);
    if (name.length === 0 || name === '.' || name === '..') name = 'index';
  }
  return name;
}

function inferSourceFromTopic(topic: string): Readonly<Record<string, unknown>> {
  const parts = topic.split('.');
  return {
    db: parts.length >= 3 ? parts[parts.length - 3] : undefined,
    schema: parts.length >= 2 ? parts[parts.length - 2] : undefined,
    table: parts.at(-1),
    collection: parts.at(-1),
  };
}

function isValidResourceName(name: string): boolean {
  return Buffer.byteLength(name, 'utf8') <= 255 && name === name.toLowerCase() &&
    !name.startsWith('_') && !name.startsWith('-') && !name.startsWith('+') &&
    name !== '.' && name !== '..' && /^[a-z0-9._+-]+$/.test(name);
}

function addMetadata(document: Record<string, unknown>, record: SinkRecord, options: NormalizedElasticsearchOptions, eventValue: unknown): Record<string, unknown> {
  let result = document;
  if (options.documentMetadataFields.length > 0) {
    result = { ...document };
    const metadata: Record<string, unknown> = {
      key: toJsonValue(record.key),
      topic: record.topic,
      partition: record.kafkaPartition,
      offset: record.kafkaOffset.toString(),
      timestamp: record.timestamp,
    };
    for (const name of options.documentMetadataFields) {
      result[options.documentMetadataPrefix + name] = metadata[name];
    }
  }
  if (options.resourceType === 'data_stream' && !Object.hasOwn(result, '@timestamp')) {
    const sourceTimestamp = getField(eventValue, 'ts_ms');
    const timestamp = record.timestamp ?? (typeof sourceTimestamp === 'number'
      ? sourceTimestamp
      : typeof sourceTimestamp === 'bigint' && sourceTimestamp <= 8_640_000_000_000_000n && sourceTimestamp >= -8_640_000_000_000_000n
        ? Number(sourceTimestamp)
        : null);
    if (timestamp === null || !Number.isFinite(timestamp)) {
      throw new ConnectDataError('Elasticsearch data stream records require a timestamp or an @timestamp field');
    }
    result = { ...result, '@timestamp': new Date(timestamp).toISOString() };
  }
  return result;
}

function applyFieldFilters(value: unknown, options: NormalizedElasticsearchOptions): unknown {
  if (Array.isArray(value)) return value.map((entry) => applyFieldFilters(entry, options));
  if (!isObject(value)) return value;
  const result: Record<string, unknown> = {};
  for (const [name, child] of Object.entries(value)) {
    const included = options.fieldIncludeList.length === 0 || options.fieldIncludeList.some((pattern) => matchesField(pattern, name));
    const excluded = options.fieldExcludeList.some((pattern) => matchesField(pattern, name));
    if (!included || excluded || name === '__op' || name === '__deleted') continue;
    result[name] = applyFieldFilters(child, options);
  }
  return result;
}

function matchesField(pattern: string, name: string): boolean {
  const escaped = pattern.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replaceAll('\\*', '.*');
  return new RegExp('^' + escaped + '$').test(name);
}

function withoutFlattenedMarkers(value: unknown): unknown {
  const plain = toJsonValue(value);
  if (!isObject(plain)) return plain;
  const result = { ...plain };
  delete result.__op;
  delete result.__deleted;
  return result;
}

function getMarker(record: SinkRecord, value: unknown, name: string): unknown {
  if (hasField(value, name)) return getField(value, name);
  for (let index = record.headers.length - 1; index >= 0; index--) {
    const header = record.headers[index];
    if (header?.key === name) return header.value;
  }
  return undefined;
}

function sourceFrom(value: unknown): unknown {
  return getField(value, 'source');
}

function getField(value: unknown, name: string): unknown {
  if (value instanceof Struct) {
    if (value.schema.field(name) === undefined) return undefined;
    return value.get(name);
  }
  if (value instanceof Map) return value.get(name);
  if (isObject(value)) return value[name];
  return undefined;
}

function hasField(value: unknown, name: string): boolean {
  if (value instanceof Struct) return value.schema.field(name) !== undefined;
  if (value instanceof Map) return value.has(name);
  return isObject(value) && Object.hasOwn(value, name);
}

function entries(value: unknown): readonly (readonly [string, unknown])[] {
  if (value instanceof Struct) return value.entries();
  if (value instanceof Map) return [...value.entries()].map(([name, child]) => [String(name), child] as const);
  if (isObject(value)) return Object.entries(value);
  return [];
}

function toJsonValue(value: unknown): unknown {
  if (value instanceof Struct) return Object.fromEntries(value.entries().map(([name, child]) => [name, toJsonValue(child)]));
  if (value instanceof Map) return Object.fromEntries([...value.entries()].map(([name, child]) => [String(name), toJsonValue(child)]));
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (typeof value === 'bigint') return value.toString();
  if (value instanceof Date) return value.toISOString();
  if (Array.isArray(value)) return value.map(toJsonValue);
  if (isObject(value)) return Object.fromEntries(Object.entries(value).map(([name, child]) => [name, toJsonValue(child)]));
  return value;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array) && !(value instanceof Date);
}

function isScalar(value: unknown): boolean {
  return typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint';
}

function isBytes(value: unknown): value is Uint8Array {
  return value instanceof Uint8Array;
}

function stringifyIdPart(value: unknown): string {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof Date) return value.toISOString();
  if (typeof value === 'bigint') return value.toString();
  if (isScalar(value)) return String(value);
  const json = JSON.stringify(toJsonValue(value));
  if (json === undefined) throw new ConnectDataError('Document ID field cannot be serialized');
  return json;
}

function stringValue(value: unknown): string | null {
  return typeof value === 'string' ? value : null;
}

function truthy(value: unknown): boolean {
  if (typeof value === 'boolean') return value;
  return typeof value === 'string' && value.toLowerCase() === 'true';
}
