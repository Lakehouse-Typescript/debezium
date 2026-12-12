import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { SourceRecord } from '../connect/record.js';

export interface DataCollectionId {
  readonly identifier: string;
  readonly parts: readonly (string | null | undefined)[];
  readonly databaseParts: readonly (string | null | undefined)[];
  readonly schemaParts: readonly (string | null | undefined)[];
}

export interface TopicNamingStrategy {
  dataChangeTopic(id: DataCollectionId): string;
  topicFor(name: string): string;
  schemaChangeTopic(): string;
  heartbeatTopic(): string;
  transactionTopic(): string;
  recordSchemaPrefix(id: DataCollectionId): string;
  sanitizedTopicName(topicName: string): string;
  augmentKeySchema?(id: DataCollectionId, schema: Schema): Schema;
  augmentKeyValue?(id: DataCollectionId, schema: Schema, value: unknown): unknown;
}

export interface TopicNamingStrategyOptions {
  readonly topicPrefix: string;
  readonly topicDelimiter?: string;
  readonly topicCacheSize?: number;
  readonly topicHeartbeatPrefix?: string;
  readonly topicHeartbeatName?: string;
  readonly topicTransaction?: string;
  readonly multiPartitionMode?: boolean;
  readonly topicRegex?: string;
  readonly topicReplacement?: string;
  readonly topicKeyEnforceUniqueness?: boolean;
  readonly topicKeyFieldName?: string;
  readonly topicKeyFieldRegex?: string;
  readonly topicKeyFieldReplacement?: string;
}

export type TopicNamingStrategyFactory = (
  properties: Readonly<Record<string, unknown>>,
) => TopicNamingStrategy;

const DEFAULT_STRATEGY = 'io.debezium.schema.DefaultTopicNamingStrategy';
const SCHEMA_STRATEGY = 'io.debezium.schema.SchemaTopicNamingStrategy';
const DEFAULT_REGEX_STRATEGY = 'io.debezium.schema.DefaultRegexTopicNamingStrategy';
const SCHEMA_REGEX_STRATEGY = 'io.debezium.schema.SchemaRegexTopicNamingStrategy';
const DEFAULT_UNICODE_STRATEGY = 'io.debezium.schema.DefaultUnicodeTopicNamingStrategy';
const SCHEMA_UNICODE_STRATEGY = 'io.debezium.schema.SchemaUnicodeTopicNamingStrategy';

abstract class AbstractTopicNamingStrategy implements TopicNamingStrategy {
  protected readonly prefix: string;
  protected readonly delimiter: string;
  protected readonly heartbeatPrefix: string;
  protected readonly heartbeatName: string | undefined;
  protected readonly transactionName: string;
  protected readonly multiPartitionMode: boolean;
  private readonly cacheSize: number;
  protected readonly names = new Map<string, string>();

  protected constructor(options: TopicNamingStrategyOptions) {
    if (typeof options.topicPrefix !== 'string' || options.topicPrefix.trim().length === 0) {
      throw new ConnectDataError('topic.prefix must be a non-empty string');
    }
    this.prefix = options.topicPrefix;
    this.delimiter = options.topicDelimiter ?? '.';
    this.cacheSize = options.topicCacheSize ?? 10_000;
    this.heartbeatPrefix = options.topicHeartbeatPrefix ?? '__debezium-heartbeat';
    this.heartbeatName = emptyToUndefined(options.topicHeartbeatName);
    this.transactionName = options.topicTransaction ?? 'transaction';
    this.multiPartitionMode = options.multiPartitionMode ?? false;
    validateTopicName(this.prefix, 'topic.prefix');
    validateTopicName(this.delimiter, 'topic.delimiter');
    validateTopicName(this.heartbeatPrefix, 'topic.heartbeat.prefix');
    validateTopicName(this.transactionName, 'topic.transaction');
    if (this.heartbeatName !== undefined) validateTopicName(this.heartbeatName, 'topic.heartbeat.name');
    if (!Number.isSafeInteger(this.cacheSize) || this.cacheSize < 1) {
      throw new ConnectDataError('topic.cache.size must be a positive safe integer');
    }
  }

  abstract dataChangeTopic(id: DataCollectionId): string;

  schemaChangeTopic(): string {
    return this.prefix;
  }

  heartbeatTopic(): string {
    return this.heartbeatName === undefined
      ? joinParts([this.heartbeatPrefix, this.prefix], this.delimiter)
      : this.heartbeatName;
  }

  transactionTopic(): string {
    return joinParts([this.prefix, this.transactionName], this.delimiter);
  }

  topicFor(name: string): string {
    return this.sanitizedTopicName(joinParts([this.prefix, name], this.delimiter));
  }

  recordSchemaPrefix(id: DataCollectionId): string {
    return this.dataChangeTopic(id);
  }

  sanitizedTopicName(topicName: string): string {
    if (typeof topicName !== 'string' || topicName.length === 0) {
      throw new ConnectDataError('Kafka topic name must be a non-empty string');
    }
    let sanitized = topicName.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 249);
    if (sanitized === '.') sanitized = '_';
    else if (sanitized === '..') sanitized = '__';
    if (sanitized.length === 0) throw new ConnectDataError('Kafka topic name is empty after sanitization');
    return sanitized;
  }

  protected cachedTopic(id: DataCollectionId, parts: readonly (string | null | undefined)[]): string {
    validateDataCollectionId(id);
    return this.cachedValue(id.identifier, () => this.sanitizedTopicName(joinParts([this.prefix, ...parts], this.delimiter)));
  }

  protected cachedValue(key: string, create: () => string): string {
    const cached = this.names.get(key);
    if (cached !== undefined) {
      this.names.delete(key);
      this.names.set(key, cached);
      return cached;
    }
    const topicName = create();
    this.names.set(key, topicName);
    if (this.names.size > this.cacheSize) {
      const oldest = this.names.keys().next().value as string | undefined;
      if (oldest !== undefined) this.names.delete(oldest);
    }
    return topicName;
  }

  protected schemaParts(id: DataCollectionId): readonly (string | null | undefined)[] {
    return this.multiPartitionMode ? id.parts : id.schemaParts;
  }
}

/** Names data topics from the identifier's database parts, matching the binlog connector default. */
export class DefaultTopicNamingStrategy extends AbstractTopicNamingStrategy {
  constructor(options: TopicNamingStrategyOptions) {
    super(options);
  }

  dataChangeTopic(id: DataCollectionId): string {
    return this.cachedTopic(id, id.databaseParts);
  }
}

/** Names data topics from schema and table parts, matching the relational connector default. */
export class SchemaTopicNamingStrategy extends AbstractTopicNamingStrategy {
  constructor(options: TopicNamingStrategyOptions) {
    super(options);
  }

  dataChangeTopic(id: DataCollectionId): string {
    return this.cachedTopic(id, this.schemaParts(id));
  }
}

abstract class AbstractRegexTopicNamingStrategy extends AbstractTopicNamingStrategy {
  private readonly topicPattern: RegExp;
  private readonly topicReplacement: string;
  private readonly keyEnforceUniqueness: boolean;
  private readonly keyFieldName: string;
  private readonly keyFieldPattern: RegExp | undefined;
  private readonly keyFieldReplacement: string | undefined;

  protected constructor(options: TopicNamingStrategyOptions) {
    super(options);
    const pattern = options.topicRegex;
    const replacement = options.topicReplacement;
    if (typeof pattern !== 'string' || pattern.trim().length === 0) {
      throw new ConnectDataError('topic.regex is required by regex topic naming strategies');
    }
    if (typeof replacement !== 'string' || replacement.trim().length === 0) {
      throw new ConnectDataError('topic.replacement is required by regex topic naming strategies');
    }
    this.topicPattern = compilePattern(pattern, 'topic.regex');
    this.topicReplacement = replacement;
    this.keyEnforceUniqueness = options.topicKeyEnforceUniqueness ?? true;
    this.keyFieldName = options.topicKeyFieldName ?? '__dbz__physicalTableIdentifier';
    if (this.keyFieldName.trim().length === 0) throw new ConnectDataError('topic.key.field.name must be a non-empty string');
    const keyPattern = emptyToUndefined(options.topicKeyFieldRegex);
    this.keyFieldPattern = keyPattern === undefined ? undefined : compilePattern(keyPattern, 'topic.key.field.regex');
    this.keyFieldReplacement = options.topicKeyFieldReplacement;
    if (this.keyFieldPattern !== undefined &&
      (typeof this.keyFieldReplacement !== 'string' || this.keyFieldReplacement.trim().length === 0)) {
      throw new ConnectDataError('topic.key.field.replacement is required when topic.key.field.regex is set');
    }
  }

  protected abstract originTopic(id: DataCollectionId): string;

  dataChangeTopic(id: DataCollectionId): string {
    validateDataCollectionId(id);
    return this.cachedValue(id.identifier, () => {
      const original = this.sanitizedTopicName(this.originTopic(id));
      const match = fullMatch(this.topicPattern, original);
      if (match === null) return original;
      const routed = replaceJavaGroups(match, this.topicReplacement);
      return routed.length === 0 ? original : routed;
    });
  }

  augmentKeySchema(_id: DataCollectionId, schema: Schema): Schema {
    if (!this.keyEnforceUniqueness) return schema;
    if (schema.type !== 'struct') throw new ConnectDataError('Regex topic routing requires a struct key schema when key uniqueness is enabled');
    if (schema.field(this.keyFieldName) !== undefined) {
      throw new ConnectDataError(`Topic key schema already contains ${this.keyFieldName}`);
    }
    return Schema.struct([
      ...schema.fields.map(({ name, schema: fieldSchema }) => ({ name, schema: fieldSchema })),
      { name: this.keyFieldName, schema: Schema.STRING_SCHEMA },
    ], {
      ...(schema.name === undefined ? {} : { name: schema.name }),
      ...(schema.version === undefined ? {} : { version: schema.version }),
      ...(schema.doc === undefined ? {} : { doc: schema.doc }),
      ...(schema.optional ? { optional: true } : {}),
      ...(Object.keys(schema.parameters).length === 0 ? {} : { parameters: schema.parameters }),
    });
  }

  augmentKeyValue(id: DataCollectionId, schema: Schema, value: unknown): unknown {
    if (!this.keyEnforceUniqueness || value === null) return value;
    if (schema.type !== 'struct' || !(value instanceof Struct)) {
      throw new ConnectDataError('Regex topic routing requires a struct key value when key uniqueness is enabled');
    }
    const original = this.originTopic(id);
    let physicalIdentifier = original;
    if (this.keyFieldPattern !== undefined) {
      const match = fullMatch(this.keyFieldPattern, original);
      if (match !== null) physicalIdentifier = replaceJavaGroups(match, this.keyFieldReplacement!);
    }
    const result = new Struct(schema);
    for (const [name, fieldValue] of value.entries()) result.put(name, fieldValue);
    result.put(this.keyFieldName, physicalIdentifier);
    return result;
  }
}

/** Routes database-part topics with Java-compatible full-match regular expressions. */
export class DefaultRegexTopicNamingStrategy extends AbstractRegexTopicNamingStrategy {
  constructor(options: TopicNamingStrategyOptions) {
    super(options);
  }

  protected originTopic(id: DataCollectionId): string {
    return joinParts([this.prefix, ...id.databaseParts], this.delimiter);
  }
}

/** Routes schema-part topics with Java-compatible full-match regular expressions. */
export class SchemaRegexTopicNamingStrategy extends AbstractRegexTopicNamingStrategy {
  constructor(options: TopicNamingStrategyOptions) {
    super(options);
  }

  protected originTopic(id: DataCollectionId): string {
    return joinParts([this.prefix, ...this.schemaParts(id)], this.delimiter);
  }
}

abstract class AbstractUnicodeTopicNamingStrategy extends AbstractTopicNamingStrategy {
  sanitizedTopicName(topicName: string): string {
    if (typeof topicName !== 'string' || topicName.length === 0) {
      throw new ConnectDataError('Kafka topic name must be a non-empty string');
    }
    let sanitized = '';
    for (let index = 0; index < topicName.length; index += 1) {
      const character = topicName.charAt(index);
      if (/^[A-Za-z0-9.-]$/.test(character)) sanitized += character;
      else sanitized += unicodeEscape(topicName.charCodeAt(index));
    }
    sanitized = sanitized.slice(0, 249);
    if (sanitized === '.') sanitized = '_u002e';
    else if (sanitized === '..') sanitized = '_u002e_u002e';
    return sanitized;
  }
}

/** Names data topics from database parts and escapes non-ASCII topic characters. */
export class DefaultUnicodeTopicNamingStrategy extends AbstractUnicodeTopicNamingStrategy {
  constructor(options: TopicNamingStrategyOptions) {
    super(options);
  }

  dataChangeTopic(id: DataCollectionId): string {
    return this.cachedTopic(id, id.databaseParts);
  }
}

/** Names data topics from schema parts and escapes non-ASCII topic characters. */
export class SchemaUnicodeTopicNamingStrategy extends AbstractUnicodeTopicNamingStrategy {
  constructor(options: TopicNamingStrategyOptions) {
    super(options);
  }

  dataChangeTopic(id: DataCollectionId): string {
    return this.cachedTopic(id, this.schemaParts(id));
  }
}

/** Creates the collection identifier shape used by Debezium's common topic strategies. */
export function dataCollectionId(options: {
  readonly identifier: string;
  readonly catalog?: string | null;
  readonly schema?: string | null;
  readonly table: string;
}): DataCollectionId {
  const parts = Object.freeze([options.catalog, options.schema, options.table]);
  return Object.freeze({
    identifier: options.identifier,
    parts,
    databaseParts: Object.freeze([options.catalog, options.table]),
    schemaParts: Object.freeze([options.schema, options.table]),
  });
}

export function mongoDataCollectionId(database: string, collection: string): DataCollectionId {
  const identifier = `${database}.${collection}`;
  const parts = Object.freeze([database, collection]);
  return Object.freeze({
    identifier,
    parts,
    databaseParts: parts,
    schemaParts: Object.freeze([]),
  });
}

/** Resolves registered strategy factories by the Java class names used in connector configuration. */
export class TopicNamingStrategyRegistry {
  private readonly factories = new Map<string, TopicNamingStrategyFactory>();

  register(name: string, factory: TopicNamingStrategyFactory, aliases: readonly string[] = []): this {
    if (typeof name !== 'string' || name.trim().length === 0 || typeof factory !== 'function') {
      throw new ConnectDataError('Topic naming strategy registration requires a name and factory');
    }
    const names = [name, ...aliases];
    if (names.some((candidate) => typeof candidate !== 'string' || candidate.trim().length === 0)) {
      throw new ConnectDataError(`Topic naming strategy ${name} has an empty alias`);
    }
    if (new Set(names).size !== names.length || names.some((candidate) => this.factories.has(candidate))) {
      throw new ConnectDataError(`Topic naming strategy ${name} repeats a name or alias`);
    }
    for (const candidate of names) this.factories.set(candidate, factory);
    return this;
  }

  has(name: string): boolean {
    return this.factories.has(name);
  }

  create(name: string, properties: Readonly<Record<string, unknown>>): TopicNamingStrategy {
    const factory = this.factories.get(name);
    if (factory === undefined) throw new ConnectDataError(`Topic naming strategy ${name} is not registered`);
    const strategy = factory(Object.freeze({ ...properties }));
    if (!isTopicNamingStrategy(strategy)) {
      throw new ConnectDataError(`Topic naming strategy ${name} returned an invalid strategy`);
    }
    return strategy;
  }

  list(): readonly string[] {
    return Object.freeze([...new Set(this.factories.values())].flatMap((factory) => {
      for (const [name, candidate] of this.factories) {
        if (candidate === factory) return [name];
      }
      return [];
    }).sort());
  }
}

export function createBuiltInTopicNamingStrategyRegistry(): TopicNamingStrategyRegistry {
  return new TopicNamingStrategyRegistry()
    .register(DEFAULT_STRATEGY, (properties) => new DefaultTopicNamingStrategy(strategyOptions(properties)), ['default', 'database'])
    .register(SCHEMA_STRATEGY, (properties) => new SchemaTopicNamingStrategy(strategyOptions(properties)), ['schema'])
    .register(DEFAULT_REGEX_STRATEGY, (properties) => new DefaultRegexTopicNamingStrategy(strategyOptions(properties)), ['default-regex'])
    .register(SCHEMA_REGEX_STRATEGY, (properties) => new SchemaRegexTopicNamingStrategy(strategyOptions(properties)), ['schema-regex'])
    .register(DEFAULT_UNICODE_STRATEGY, (properties) => new DefaultUnicodeTopicNamingStrategy(strategyOptions(properties)), ['default-unicode'])
    .register(SCHEMA_UNICODE_STRATEGY, (properties) => new SchemaUnicodeTopicNamingStrategy(strategyOptions(properties)), ['schema-unicode']);
}

export function createTopicNamingStrategy(
  properties: Readonly<Record<string, unknown>>,
  registry: TopicNamingStrategyRegistry = createBuiltInTopicNamingStrategyRegistry(),
  defaultStrategy = SCHEMA_STRATEGY,
  multiPartitionMode = false,
): TopicNamingStrategy {
  const configured = properties['topic.naming.strategy'];
  const name = configured === undefined ? defaultStrategy : configured;
  if (typeof name !== 'string' || name.trim().length === 0) {
    throw new ConnectDataError('topic.naming.strategy must be a non-empty strategy name');
  }
  return registry.create(name, {
    ...properties,
    multiPartitionMode,
  });
}

export function augmentSourceRecordKey(
  record: SourceRecord,
  strategy: TopicNamingStrategy,
  id: DataCollectionId,
): SourceRecord {
  if (record.keySchema === null || record.key === null ||
    (strategy.augmentKeySchema === undefined && strategy.augmentKeyValue === undefined)) return record;
  const keySchema = strategy.augmentKeySchema?.(id, record.keySchema) ?? record.keySchema;
  const key = strategy.augmentKeyValue?.(id, keySchema, record.key) ?? record.key;
  if (keySchema === record.keySchema && key === record.key) return record;
  return record.newRecord(
    record.topic,
    record.kafkaPartition,
    keySchema,
    key,
    record.valueSchema,
    record.value,
    record.timestamp,
    record.headers,
  );
}

export const TopicNamingStrategyClassName = Object.freeze({
  default: DEFAULT_STRATEGY,
  schema: SCHEMA_STRATEGY,
  defaultRegex: DEFAULT_REGEX_STRATEGY,
  schemaRegex: SCHEMA_REGEX_STRATEGY,
  defaultUnicode: DEFAULT_UNICODE_STRATEGY,
  schemaUnicode: SCHEMA_UNICODE_STRATEGY,
});

function strategyOptions(properties: Readonly<Record<string, unknown>>): TopicNamingStrategyOptions {
  const topicPrefix = properties['topic.prefix'];
  if (typeof topicPrefix !== 'string') throw new ConnectDataError('topic.prefix must be a string');
  return {
    topicPrefix,
    ...(optionalString(properties, 'topic.delimiter') === undefined ? {} : { topicDelimiter: optionalString(properties, 'topic.delimiter')! }),
    ...(optionalNumber(properties, 'topic.cache.size') === undefined ? {} : { topicCacheSize: optionalNumber(properties, 'topic.cache.size')! }),
    ...(optionalString(properties, 'topic.heartbeat.prefix') === undefined ? {} : { topicHeartbeatPrefix: optionalString(properties, 'topic.heartbeat.prefix')! }),
    ...(optionalString(properties, 'topic.heartbeat.name') === undefined ? {} : { topicHeartbeatName: optionalString(properties, 'topic.heartbeat.name')! }),
    ...(optionalString(properties, 'topic.transaction') === undefined ? {} : { topicTransaction: optionalString(properties, 'topic.transaction')! }),
    multiPartitionMode: properties['multi.partition.mode'] === true || properties['multiPartitionMode'] === true,
    ...(optionalString(properties, 'topic.regex') === undefined ? {} : { topicRegex: optionalString(properties, 'topic.regex')! }),
    ...(optionalString(properties, 'topic.replacement') === undefined ? {} : { topicReplacement: optionalString(properties, 'topic.replacement')! }),
    ...(optionalBoolean(properties, 'topic.key.enforce.uniqueness') === undefined ? {} : { topicKeyEnforceUniqueness: optionalBoolean(properties, 'topic.key.enforce.uniqueness')! }),
    ...(optionalString(properties, 'topic.key.field.name') === undefined ? {} : { topicKeyFieldName: optionalString(properties, 'topic.key.field.name')! }),
    ...(optionalString(properties, 'topic.key.field.regex') === undefined ? {} : { topicKeyFieldRegex: optionalString(properties, 'topic.key.field.regex')! }),
    ...(optionalString(properties, 'topic.key.field.replacement') === undefined ? {} : { topicKeyFieldReplacement: optionalString(properties, 'topic.key.field.replacement')! }),
  };
}

function compilePattern(value: string, field: string): RegExp {
  try {
    return new RegExp(value);
  } catch (error) {
    throw new ConnectDataError(`${field} is not a valid regular expression`, { cause: error });
  }
}

function fullMatch(pattern: RegExp, value: string): RegExpExecArray | null {
  pattern.lastIndex = 0;
  const match = pattern.exec(value);
  return match !== null && match.index === 0 && match[0] === value ? match : null;
}

function replaceJavaGroups(match: RegExpExecArray, replacement: string): string {
  let result = '';
  for (let index = 0; index < replacement.length; index += 1) {
    const character = replacement[index]!;
    if (character === '\\') {
      index += 1;
      if (index >= replacement.length) throw new ConnectDataError('Topic replacement cannot end with an escape character');
      result += replacement[index]!;
      continue;
    }
    if (character !== '$') {
      result += character;
      continue;
    }
    const next = replacement[index + 1];
    if (next === '{') {
      const end = replacement.indexOf('}', index + 2);
      if (end < 0) throw new ConnectDataError('Topic replacement has an unterminated named group');
      const name = replacement.slice(index + 2, end);
      const group = match.groups?.[name];
      if (group === undefined) throw new ConnectDataError(`Topic replacement refers to unknown group ${name}`);
      result += group;
      index = end;
      continue;
    }
    if (next === undefined || !/[0-9]/.test(next)) {
      throw new ConnectDataError('Topic replacement must follow Java regular-expression group syntax');
    }
    let groupIndex = Number(next);
    if (groupIndex > match.length - 1) throw new ConnectDataError(`Topic replacement refers to unknown group ${groupIndex}`);
    index += 1;
    while (/[0-9]/.test(replacement[index + 1] ?? '')) {
      const candidate = groupIndex * 10 + Number(replacement[index + 1]);
      if (candidate > match.length - 1) break;
      groupIndex = candidate;
      index += 1;
    }
    result += match[groupIndex] ?? '';
  }
  return result;
}

function unicodeEscape(character: number): string {
  const hex = character.toString(16);
  return `_u${hex.length <= 2 ? `00${hex}` : hex}`;
}

function validateTopicName(value: string, field: string): void {
  if (value.length === 0 || /[^A-Za-z0-9._-]/.test(value)) {
    throw new ConnectDataError(`${field} must contain only Kafka topic name characters`);
  }
}

function joinParts(parts: readonly (string | null | undefined)[], delimiter: string): string {
  return parts.filter((part): part is string => typeof part === 'string' && part.trim().length > 0).join(delimiter);
}

function emptyToUndefined(value: string | undefined): string | undefined {
  return value === undefined || value.length === 0 ? undefined : value;
}

function optionalString(properties: Readonly<Record<string, unknown>>, name: string): string | undefined {
  const value = properties[name];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function optionalNumber(properties: Readonly<Record<string, unknown>>, name: string): number | undefined {
  const value = properties[name];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'number') throw new ConnectDataError(`${name} must be an integer`);
  return value;
}

function optionalBoolean(properties: Readonly<Record<string, unknown>>, name: string): boolean | undefined {
  const value = properties[name];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'boolean') throw new ConnectDataError(`${name} must be a boolean`);
  return value;
}

function validateDataCollectionId(id: DataCollectionId): void {
  if (typeof id !== 'object' || id === null || typeof id.identifier !== 'string' || id.identifier.length === 0 ||
    !Array.isArray(id.parts) || !Array.isArray(id.databaseParts) || !Array.isArray(id.schemaParts)) {
    throw new ConnectDataError('Data collection identifier must provide identifier, parts, databaseParts, and schemaParts');
  }
}

function isTopicNamingStrategy(value: unknown): value is TopicNamingStrategy {
  if (typeof value !== 'object' || value === null) return false;
  const candidate = value as Partial<TopicNamingStrategy>;
    return typeof candidate.dataChangeTopic === 'function' && typeof candidate.topicFor === 'function' &&
    typeof candidate.schemaChangeTopic === 'function' &&
    typeof candidate.heartbeatTopic === 'function' && typeof candidate.transactionTopic === 'function' &&
    typeof candidate.recordSchemaPrefix === 'function' && typeof candidate.sanitizedTopicName === 'function';
}
