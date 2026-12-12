import {
  ConfigDefinition,
  ConfigValidators,
  ConfigValidationError,
} from '../config/configuration.js';
import { ConfigurationError } from '../core/errors.js';

export type ElasticsearchEventFormat = 'auto' | 'debezium' | 'plain';
export type ElasticsearchTombstoneMode = 'auto' | 'ignore' | 'delete' | 'fail';
export type ElasticsearchPrimaryKeyMode = 'none' | 'kafka' | 'record_key' | 'record_value' | 'record_header';
export type ElasticsearchWriteMethod = 'upsert' | 'index' | 'create' | 'update';
export type ElasticsearchTruncateMode = 'ignore' | 'delete_by_query' | 'recreate' | 'fail';
export type ElasticsearchResourceType = 'index' | 'alias_index' | 'data_stream' | 'alias_data_stream';

export interface NormalizedElasticsearchOptions {
  readonly connectionUrl: string | undefined;
  readonly cloudId: string | undefined;
  readonly username: string | undefined;
  readonly password: string | undefined;
  readonly apiKey: string | undefined;
  readonly bearerToken: string | undefined;
  readonly requestTimeoutMs: number;
  readonly tlsCa: string | undefined;
  readonly tlsRejectUnauthorized: boolean;
  readonly eventFormat: ElasticsearchEventFormat;
  readonly tombstoneMode: ElasticsearchTombstoneMode;
  readonly primaryKeyMode: ElasticsearchPrimaryKeyMode;
  readonly primaryKeyFields: readonly string[];
  readonly documentIdSeparator: string;
  readonly documentIdNonKeyOrdering: 'last_write_wins' | 'version' | undefined;
  readonly writeMethod: ElasticsearchWriteMethod;
  readonly writeMethodPerOperation: Readonly<Record<string, ElasticsearchWriteMethod>>;
  readonly deleteEnabled: boolean;
  readonly truncateMode: ElasticsearchTruncateMode;
  readonly truncateAllowedResources: readonly string[];
  readonly truncateAllowWildcard: boolean;
  readonly resourceType: ElasticsearchResourceType;
  readonly resourceAutoCreate: boolean;
  readonly collectionNameFormat: string;
  readonly topicToResourceMapping: ReadonlyMap<string, string>;
  readonly invalidNameHandling: 'fail' | 'sanitize';
  readonly resourceNameReplacement: string;
  readonly ingestPipeline: string | undefined;
  readonly batchSize: number;
  readonly maxRetries: number;
  readonly retryBackoffMs: number;
  readonly retryBackoffMaxMs: number;
  readonly refresh: boolean | 'wait_for';
  readonly fieldIncludeList: readonly string[];
  readonly fieldExcludeList: readonly string[];
  readonly documentMetadataFields: readonly ('key' | 'topic' | 'partition' | 'offset' | 'timestamp')[];
  readonly documentMetadataPrefix: string;
}

export const elasticsearchSinkConfigDefinition = new ConfigDefinition([
  { name: 'connection.url', type: 'string', importance: 'high', documentation: 'Elasticsearch node URL, for example http://localhost:9200.' },
  { name: 'connection.cloud.id', type: 'string', importance: 'high', documentation: 'Elastic Cloud deployment ID. Configure this or connection.url.' },
  { name: 'connection.username', type: 'string', importance: 'high', documentation: 'Username for basic authentication.' },
  { name: 'connection.password', type: 'password', sensitive: true, importance: 'high', documentation: 'Password for basic authentication.' },
  { name: 'connection.api.key', type: 'password', sensitive: true, importance: 'high', documentation: 'Encoded API key for Elasticsearch authentication.' },
  { name: 'connection.bearer.token', type: 'password', sensitive: true, importance: 'high', documentation: 'Bearer token for Elasticsearch authentication.' },
  { name: 'connection.request.timeout.ms', type: 'int', defaultValue: 60000, validator: ConfigValidators.range({ min: 1 }), importance: 'medium', documentation: 'Maximum duration of an Elasticsearch request.' },
  { name: 'connection.tls.ca', type: 'string', importance: 'medium', documentation: 'PEM certificate authority used to verify the Elasticsearch server.' },
  { name: 'connection.tls.reject.unauthorized', type: 'boolean', defaultValue: true, importance: 'low', documentation: 'Verify the Elasticsearch server certificate.' },
  { name: 'event.format', type: 'string', defaultValue: 'auto', allowedValues: ['auto', 'debezium', 'plain'], importance: 'medium', documentation: 'Detect input shape per record, require Debezium records, or write each value as a plain document.' },
  { name: 'tombstone.mode', type: 'string', defaultValue: 'auto', allowedValues: ['auto', 'ignore', 'delete', 'fail'], importance: 'medium', documentation: 'Handle null-valued records as deletes, ignored records, or errors.' },
  { name: 'primary.key.mode', type: 'string', defaultValue: 'record_key', allowedValues: ['none', 'kafka', 'record_key', 'record_value', 'record_header'], importance: 'high', documentation: 'Derive Elasticsearch document IDs from the record key, value, headers, or Kafka coordinates.' },
  { name: 'primary.key.fields', type: 'list', defaultValue: '', importance: 'medium', documentation: 'Fields joined to form IDs for struct keys, record values, or headers.' },
  { name: 'document.id.separator', type: 'string', defaultValue: ':', importance: 'low', documentation: 'Separator between fields in a composite document ID.' },
  { name: 'document.id.non.key.ordering', type: 'string', allowedValues: ['version', 'last_write_wins'], importance: 'medium', documentation: 'Ordering decision required when IDs come from values or headers.' },
  { name: 'write.method', type: 'string', defaultValue: 'upsert', allowedValues: ['upsert', 'index', 'create', 'update'], importance: 'medium', documentation: 'Bulk operation used to write each change document.' },
  { name: 'write.method.per.operation', type: 'string', defaultValue: '', importance: 'low', documentation: 'Comma-separated envelope operation overrides, such as c:create,u:upsert.' },
  { name: 'delete.enabled', type: 'boolean', defaultValue: true, importance: 'medium', documentation: 'Apply delete events and tombstones to Elasticsearch.' },
  { name: 'truncate.mode', type: 'string', defaultValue: 'ignore', allowedValues: ['ignore', 'delete_by_query', 'recreate', 'fail'], importance: 'medium', documentation: 'Handle truncate events by ignoring, clearing, recreating, or rejecting the target index.' },
  { name: 'truncate.enabled', type: 'boolean', importance: 'low', documentation: 'Compatibility setting derived from truncate.mode.' },
  { name: 'truncate.allowed.resources', type: 'list', defaultValue: '', importance: 'high', documentation: 'Exact resource names or glob patterns that may be cleared by truncate events.' },
  { name: 'truncate.allow.wildcard', type: 'boolean', defaultValue: false, importance: 'low', documentation: 'Acknowledge use of a match-everything truncate resource pattern.' },
  { name: 'resource.type', type: 'string', defaultValue: 'index', allowedValues: ['index', 'alias_index', 'data_stream', 'alias_data_stream'], importance: 'medium', documentation: 'Elasticsearch resource type receiving documents.' },
  { name: 'resource.auto.create', type: 'boolean', defaultValue: true, importance: 'medium', documentation: 'Create missing indices or data streams before writing.' },
  { name: 'collection.name.format', type: 'string', defaultValue: '${topic}', importance: 'medium', documentation: 'Index naming expression. Supports topic and Debezium source placeholders.' },
  { name: 'topic.to.resource.mapping', type: 'string', defaultValue: '', importance: 'low', documentation: 'Comma-separated topic:resource pairs that override collection.name.format.' },
  { name: 'resource.name.invalid.handling', type: 'string', defaultValue: 'fail', allowedValues: ['fail', 'sanitize'], importance: 'low', documentation: 'Reject or sanitize resource names that Elasticsearch does not accept.' },
  { name: 'resource.name.replacement', type: 'string', defaultValue: '_', importance: 'low', documentation: 'Replacement used when resource.name.invalid.handling is sanitize.' },
  { name: 'ingest.pipeline', type: 'string', importance: 'low', documentation: 'Ingest pipeline applied to index and create operations.' },
  { name: 'batch.size', type: 'int', defaultValue: 500, validator: ConfigValidators.range({ min: 1 }), importance: 'medium', documentation: 'Maximum records accumulated before a bulk request is sent.' },
  { name: 'max.retries', type: 'int', defaultValue: 5, validator: ConfigValidators.range({ min: 0 }), importance: 'medium', documentation: 'Maximum retries for individual transient bulk item failures.' },
  { name: 'retry.backoff.ms', type: 'int', defaultValue: 100, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Initial delay between transient bulk item retries.' },
  { name: 'retry.backoff.max.ms', type: 'int', defaultValue: 30000, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Maximum delay between transient bulk item retries.' },
  { name: 'refresh', type: 'string', defaultValue: 'false', allowedValues: ['false', 'true', 'wait_for'], importance: 'low', documentation: 'Refresh behavior after a bulk request.' },
  { name: 'field.include.list', type: 'list', defaultValue: '', importance: 'low', documentation: 'Document fields to include in writes.' },
  { name: 'field.exclude.list', type: 'list', defaultValue: '', importance: 'low', documentation: 'Document fields to exclude from writes.' },
  { name: 'document.metadata.fields', type: 'list', defaultValue: '', importance: 'low', documentation: 'Kafka metadata fields projected into documents: key, topic, partition, offset, or timestamp.' },
  { name: 'document.metadata.prefix', type: 'string', defaultValue: '_kafka_', importance: 'low', documentation: 'Prefix used for projected Kafka metadata fields.' },
], { componentName: 'Elasticsearch sink connector' });

export function normalizeElasticsearchOptions(input: Readonly<Record<string, string>>): NormalizedElasticsearchOptions {
  const parsed = elasticsearchSinkConfigDefinition.parse(input);
  const connectionUrl = parsed.getString('connection.url');
  const cloudId = parsed.getString('connection.cloud.id');
  if ((connectionUrl === undefined) === (cloudId === undefined)) {
    throw new ConfigurationError('Configure exactly one of connection.url or connection.cloud.id');
  }
  if (connectionUrl !== undefined) {
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(connectionUrl);
    } catch {
      throw new ConfigurationError('connection.url must be an absolute HTTP or HTTPS URL');
    }
    if (parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:') {
      throw new ConfigurationError('connection.url must use HTTP or HTTPS');
    }
  }

  const username = parsed.getString('connection.username');
  const password = parsed.getPassword('connection.password')?.value;
  const apiKey = parsed.getPassword('connection.api.key')?.value;
  const bearerToken = parsed.getPassword('connection.bearer.token')?.value;
  const hasBasic = username !== undefined || password !== undefined;
  if (Number(hasBasic) + Number(apiKey !== undefined) + Number(bearerToken !== undefined) > 1) {
    throw new ConfigurationError('Configure only one Elasticsearch authentication method');
  }
  if ((username === undefined) !== (password === undefined)) {
    throw new ConfigurationError('Basic authentication requires both connection.username and connection.password');
  }

  const eventFormat = parsed.getString('event.format') ?? 'auto';
  const tombstoneMode = parsed.getString('tombstone.mode') ?? 'auto';
  const primaryKeyMode = parsed.getString('primary.key.mode') ?? 'record_key';
  const documentIdNonKeyOrdering = parsed.getString('document.id.non.key.ordering');
  const writeMethod = parsed.getString('write.method') ?? 'upsert';
  const writeMethodPerOperation = parseWriteMethodOverrides(parsed.getString('write.method.per.operation') ?? '');
  const truncateMode = parsed.getString('truncate.mode') ?? 'ignore';
  const resourceType = parsed.getString('resource.type') ?? 'index';
  const invalidNameHandling = parsed.getString('resource.name.invalid.handling') ?? 'fail';
  if (!isOneOf(eventFormat, ['auto', 'debezium', 'plain'])) throw new ConfigurationError('event.format must be auto, debezium, or plain');
  if (!isOneOf(tombstoneMode, ['auto', 'ignore', 'delete', 'fail'])) throw new ConfigurationError('tombstone.mode is invalid');
  if (!isOneOf(primaryKeyMode, ['none', 'kafka', 'record_key', 'record_value', 'record_header'])) throw new ConfigurationError('primary.key.mode is invalid');
  if (!isOneOf(writeMethod, ['upsert', 'index', 'create', 'update'])) throw new ConfigurationError('write.method is invalid');
  if (!isOneOf(truncateMode, ['ignore', 'delete_by_query', 'recreate', 'fail'])) throw new ConfigurationError('truncate.mode is invalid');
  const legacyTruncateEnabled = parsed.getBoolean('truncate.enabled');
  if (legacyTruncateEnabled !== undefined && legacyTruncateEnabled !== (truncateMode !== 'ignore')) {
    throw new ConfigurationError('truncate.enabled must match truncate.mode; configure truncate.mode to select truncate behavior');
  }
  if (!isOneOf(resourceType, ['index', 'alias_index', 'data_stream', 'alias_data_stream'])) throw new ConfigurationError('resource.type is invalid');
  if (resourceType === 'alias_index' || resourceType === 'alias_data_stream') {
    throw new ConfigurationError('resource.type=' + resourceType + ' requires an alias lifecycle that this implementation does not provide');
  }
  if (!isOneOf(invalidNameHandling, ['fail', 'sanitize'])) throw new ConfigurationError('resource.name.invalid.handling must be fail or sanitize');

  const explicitDeleteEnabled = parsed.getBoolean('delete.enabled') ?? true;
  const isDataStream = resourceType === 'data_stream';
  if (isDataStream && Object.hasOwn(input, 'write.method') && writeMethod !== 'create') {
    throw new ConfigurationError('resource.type=data_stream requires write.method=create');
  }
  if (isDataStream && Object.hasOwn(input, 'delete.enabled') && explicitDeleteEnabled) {
    throw new ConfigurationError('resource.type=data_stream does not support delete.enabled=true');
  }
  if (isDataStream && truncateMode !== 'ignore') {
    throw new ConfigurationError('resource.type=data_stream does not support truncate events');
  }
  if (isDataStream && Object.values(writeMethodPerOperation).some((method) => method !== 'create')) {
    throw new ConfigurationError('resource.type=data_stream requires every write.method.per.operation value to be create');
  }
  if (primaryKeyMode === 'none' && explicitDeleteEnabled && Object.hasOwn(input, 'delete.enabled')) {
    throw new ConfigurationError('delete.enabled=true requires a document ID; set primary.key.mode to a key-based mode');
  }
  const deleteEnabled = isDataStream || primaryKeyMode === 'none' ? false : explicitDeleteEnabled;
  const primaryKeyFields = parsed.getList('primary.key.fields') ?? [];
  if ((primaryKeyMode === 'record_value' || primaryKeyMode === 'record_header') && primaryKeyFields.length === 0) {
    throw new ConfigurationError('primary.key.fields is required for record_value and record_header ID modes');
  }
  if (documentIdNonKeyOrdering === 'version') {
    throw new ConfigurationError('document.id.non.key.ordering=version requires external versioning, which is not implemented yet');
  }
  if (primaryKeyMode === 'record_value' || primaryKeyMode === 'record_header') {
    if (documentIdNonKeyOrdering === undefined) {
      throw new ConfigurationError('document.id.non.key.ordering must be set to version or last_write_wins when IDs come from values or headers');
    }
  }
  if (documentIdNonKeyOrdering !== undefined && !isOneOf(documentIdNonKeyOrdering, ['version', 'last_write_wins'])) {
    throw new ConfigurationError('document.id.non.key.ordering must be version or last_write_wins');
  }
  if (primaryKeyMode === 'none' && (writeMethod === 'upsert' || writeMethod === 'update')) {
    if (Object.hasOwn(input, 'write.method')) throw new ConfigurationError('write.method upsert/update requires a document ID');
  }
  if (primaryKeyMode === 'none' && Object.values(writeMethodPerOperation).some((method) => method === 'upsert' || method === 'update')) {
    throw new ConfigurationError('write.method.per.operation cannot select upsert or update with primary.key.mode=none');
  }
  const resolvedWriteMethod = isDataStream || primaryKeyMode === 'none' ? 'create' : writeMethod;

  const refresh = parsed.getString('refresh') ?? 'false';
  if (!isOneOf(refresh, ['false', 'true', 'wait_for'])) throw new ConfigurationError('refresh must be false, true, or wait_for');
  const include = parsed.getList('field.include.list') ?? [];
  const exclude = parsed.getList('field.exclude.list') ?? [];
  if (include.length > 0 && exclude.length > 0) throw new ConfigurationError('field.include.list and field.exclude.list cannot both be configured');

  const retryBackoffMs = parsed.getInt('retry.backoff.ms') ?? 100;
  const retryBackoffMaxMs = parsed.getInt('retry.backoff.max.ms') ?? 30000;
  if (retryBackoffMs > retryBackoffMaxMs) throw new ConfigurationError('retry.backoff.ms must not exceed retry.backoff.max.ms');
  if (truncateMode === 'recreate' && !(parsed.getBoolean('resource.auto.create') ?? true)) {
    throw new ConfigurationError('truncate.mode=recreate requires resource.auto.create=true');
  }
  const collectionNameFormat = parsed.getString('collection.name.format') ?? '${topic}';
  if (collectionNameFormat.trim().length === 0) throw new ConfigurationError('collection.name.format must not be empty');
  const resourceNameReplacement = parsed.getString('resource.name.replacement') ?? '_';
  if (resourceNameReplacement.length !== 1 || !/^[a-z0-9._+-]$/i.test(resourceNameReplacement)) {
    throw new ConfigurationError('resource.name.replacement must be one Elasticsearch-safe character');
  }

  const truncateAllowedResources = parsed.getList('truncate.allowed.resources') ?? [];
  if ((truncateMode === 'delete_by_query' || truncateMode === 'recreate') && truncateAllowedResources.length === 0) {
    throw new ConfigurationError('truncate.allowed.resources is required for destructive truncate modes');
  }
  const truncateAllowWildcard = parsed.getBoolean('truncate.allow.wildcard') ?? false;
  if ((truncateMode === 'delete_by_query' || truncateMode === 'recreate') &&
    truncateAllowedResources.some((resource) => resource === '*' || resource === '**') && !truncateAllowWildcard) {
    throw new ConfigurationError('truncate.allow.wildcard=true is required for a match-everything truncate pattern');
  }

  const metadataFields = parsed.getList('document.metadata.fields') ?? [];
  const validMetadataFields = ['key', 'topic', 'partition', 'offset', 'timestamp'] as const;
  for (const field of metadataFields) {
    if (!validMetadataFields.includes(field as typeof validMetadataFields[number])) {
      throw new ConfigurationError('document.metadata.fields contains an unsupported field: ' + field);
    }
  }

  return Object.freeze({
    connectionUrl,
    cloudId,
    username,
    password,
    apiKey,
    bearerToken,
    requestTimeoutMs: parsed.getInt('connection.request.timeout.ms') ?? 60000,
    tlsCa: parsed.getString('connection.tls.ca'),
    tlsRejectUnauthorized: parsed.getBoolean('connection.tls.reject.unauthorized') ?? true,
    eventFormat,
    tombstoneMode,
    primaryKeyMode,
    primaryKeyFields: Object.freeze([...primaryKeyFields]),
    documentIdSeparator: parsed.getString('document.id.separator') ?? ':',
    documentIdNonKeyOrdering: documentIdNonKeyOrdering as NormalizedElasticsearchOptions['documentIdNonKeyOrdering'],
    writeMethod: resolvedWriteMethod,
    writeMethodPerOperation,
    deleteEnabled,
    truncateMode,
    truncateAllowedResources: Object.freeze([...truncateAllowedResources]),
    truncateAllowWildcard,
    resourceType,
    resourceAutoCreate: parsed.getBoolean('resource.auto.create') ?? true,
    collectionNameFormat,
    topicToResourceMapping: parseTopicResourceMapping(parsed.getString('topic.to.resource.mapping') ?? ''),
    invalidNameHandling,
    resourceNameReplacement,
    ingestPipeline: parsed.getString('ingest.pipeline'),
    batchSize: parsed.getInt('batch.size') ?? 500,
    maxRetries: parsed.getInt('max.retries') ?? 5,
    retryBackoffMs,
    retryBackoffMaxMs,
    refresh: refresh === 'false' ? false : refresh === 'true' ? true : 'wait_for',
    fieldIncludeList: Object.freeze([...include]),
    fieldExcludeList: Object.freeze([...exclude]),
    documentMetadataFields: Object.freeze(metadataFields as NormalizedElasticsearchOptions['documentMetadataFields']),
    documentMetadataPrefix: parsed.getString('document.metadata.prefix') ?? '_kafka_',
  });
}

export function elasticsearchConfigErrors(error: unknown): readonly { readonly name: string; readonly value?: string; readonly message: string }[] {
  if (error instanceof ConfigValidationError) {
    return Object.freeze(error.errors.map((entry) => Object.freeze({
      name: entry.name,
      ...(entry.value === undefined ? {} : { value: String(entry.value) }),
      message: entry.message,
    })));
  }
  const message = error instanceof Error ? error.message : String(error);
  const name = /^([a-z][a-z0-9_.-]*)(?:=|:|\s)/.exec(message)?.[1] ?? 'configuration';
  return Object.freeze([Object.freeze({ name, message })]);
}

function parseTopicResourceMapping(value: string): ReadonlyMap<string, string> {
  const result = new Map<string, string>();
  if (value.length === 0) return result;
  for (const entry of value.split(',')) {
    const separator = entry.indexOf(':');
    if (separator < 1 || separator === entry.length - 1 || separator !== entry.lastIndexOf(':')) {
      throw new ConfigurationError('topic.to.resource.mapping entries must use topic:resource');
    }
    const topic = entry.slice(0, separator).trim();
    const resource = entry.slice(separator + 1).trim();
    if (topic.length === 0 || resource.length === 0 || result.has(topic)) {
      throw new ConfigurationError('topic.to.resource.mapping contains an empty or duplicate entry');
    }
    result.set(topic, resource);
  }
  return result;
}

function parseWriteMethodOverrides(value: string): Readonly<Record<string, ElasticsearchWriteMethod>> {
  const result: Record<string, ElasticsearchWriteMethod> = {};
  if (value.length === 0) return Object.freeze(result);
  for (const entry of value.split(',')) {
    const token = entry.trim();
    const separator = token.indexOf(':');
    if (separator !== 1 || separator === token.length - 1 || separator !== token.lastIndexOf(':')) {
      throw new ConfigurationError('write.method.per.operation entries must use operation:method');
    }
    const operation = token.slice(0, separator);
    const method = token.slice(separator + 1).trim();
    if (!['c', 'r', 'u'].includes(operation)) throw new ConfigurationError('write.method.per.operation supports c, r, and u operations');
    if (!isOneOf(method, ['upsert', 'index', 'create', 'update'])) throw new ConfigurationError('write.method.per.operation contains an invalid method');
    if (result[operation] !== undefined) throw new ConfigurationError('write.method.per.operation repeats operation ' + operation);
    result[operation] = method;
  }
  return Object.freeze(result);
}

function isOneOf<T extends string>(value: string, values: readonly T[]): value is T {
  return (values as readonly string[]).includes(value);
}
