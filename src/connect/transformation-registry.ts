import { ConnectDataError } from './data.js';
import type { ConnectorConfig } from './connector.js';
import type { ConnectRecord, SourceRecord } from './record.js';
import { PredicateTransformation, TransformationChain, type Transformation } from './transforms.js';
import {
  HasHeaderKey,
  RecordIsTombstone,
  TopicNameMatches,
  FieldValueMatches,
  type RecordPredicate,
} from './predicates.js';
import {
  ExtractChangedRecordState,
  ExtractNewDocumentState,
  MongoToRelationalMapper,
  TimescaleDb,
  ExtractSchemaToNewRecord,
  SwapGeometryCoordinates,
  GeometryFormatTransformer,
  ExtractFieldKey,
  ExtractFieldValue,
  ExtractNewRecordState,
  EventRouter,
  MongoEventRouter,
  Neo4jCudConverter,
  Neo4jDebeziumConverter,
  HeaderToValue,
  HoistFieldKey,
  HoistFieldValue,
  InsertFieldKey,
  InsertFieldValue,
  RegexRouter,
  ReadToInsertEvent,
  SchemaChangeEventFilter,
  StringifyFields,
  ToLogicalTopicRouter,
  PartitionRouting,
  TimezoneConverter,
  ByLogicalTableRouter,
  ValueToKey,
  VectorToJsonConverter,
  ReplaceFieldKey,
  ReplaceFieldValue,
  SetSchemaMetadataKey,
  SetSchemaMetadataValue,
  CastKey,
  CastValue,
  FlattenKey,
  FlattenValue,
  MaskFieldKey,
  MaskFieldValue,
  InsertHeader,
  DropHeaders,
  Filter,
  HeaderFromKey,
  HeaderFromValue,
  TimestampConverterKey,
  TimestampConverterValue,
  TimestampRouter,
  DecodeLogicalDecodingMessageContent,
  ActivateTracingSpan,
  OpenLineage,
  createEnforceRecordSizeTransformation,
  type OversizedRecordStorage,
  type OpenLineageEmitterFactory,
} from '../transforms/index.js';
import { S3OversizedRecordStorage } from '../transforms/s3-oversized-record-storage.js';
import {
  FieldToEmbedding,
  createOpenAiEmbeddingModel,
  type EmbeddingModelFactory,
} from '../transforms/field-to-embedding.js';
import { CollectionNameTransformation, FieldNameTransformation } from '../jdbc/naming-transforms.js';
import {
  DebeziumFilter,
  ContentBasedRouter,
  createJavaScriptExpressionEngine,
  normalizeLanguage,
  type ScriptingEngineFactory,
} from '../transforms/content-based-router.js';
import { createWasmExpressionEngine } from '../transforms/wasm-scripting-engine.js';

type TransformationFactory = (config: Readonly<Record<string, unknown>>) => unknown;
type PredicateFactory = (config: Readonly<Record<string, unknown>>) => RecordPredicate<SourceRecord>;

interface PredicateDefinition {
  readonly type: string;
  readonly config: Readonly<Record<string, unknown>>;
}

export class TransformationRegistry {
  private readonly factories = new Map<string, TransformationFactory>();
  private readonly predicateFactories = new Map<string, PredicateFactory>();
  private readonly oversizedRecordStorageFactories = new Map<
    string,
    (config: Readonly<Record<string, string>>) => OversizedRecordStorage
  >();
  private readonly scriptingEngineFactories = new Map<string, ScriptingEngineFactory>();
  private openLineageEmitterFactory: OpenLineageEmitterFactory | null = null;
  private embeddingModelFactory: EmbeddingModelFactory | null = null;

  constructor() {
    this.registerScriptingEngine('graal.js', createJavaScriptExpressionEngine);
    this.registerScriptingEngine('wasm.chicory', createWasmExpressionEngine);
    this.registerScriptingEngine('wasm.chicory-interpreter', createWasmExpressionEngine);
    this.registerPredicate('org.apache.kafka.connect.transforms.predicates.HasHeaderKey',
      (config) => new HasHeaderKey<SourceRecord>(config), ['HasHeaderKey']);
    this.registerPredicate('org.apache.kafka.connect.transforms.predicates.RecordIsTombstone',
      (config) => new RecordIsTombstone<SourceRecord>(config), ['RecordIsTombstone']);
    this.registerPredicate('org.apache.kafka.connect.transforms.predicates.TopicNameMatches',
      (config) => new TopicNameMatches<SourceRecord>(config), ['TopicNameMatches']);
    this.registerPredicate('io.debezium.transforms.predicates.FieldValueMatches',
      (config) => new FieldValueMatches<SourceRecord>(config), ['FieldValueMatches']);
    this.register('io.debezium.transforms.EnforceRecordSize',
      (config) => createEnforceRecordSizeTransformation<SourceRecord>(config, (className, storageConfig) => {
        const factory = this.oversizedRecordStorageFactories.get(className);
        if (factory === undefined) throw new ConnectDataError(`Oversized-record storage ${className} is not registered`);
        return factory(storageConfig);
      }), ['EnforceRecordSize']);
    this.registerOversizedRecordStorage(
      'io.debezium.storage.s3.S3OversizedRecordStorage',
      (config) => new S3OversizedRecordStorage(config),
    );
    this.register('io.debezium.transforms.ContentBasedRouter',
      (config) => new ContentBasedRouter<SourceRecord>(config, (language: string, expression: string) => {
        const normalized = normalizeLanguage(language);
        const create = this.scriptingEngineFactories.get(normalized);
        if (create === undefined) throw new ConnectDataError(`Scripting language ${normalized} is not registered`);
        return create(language, expression);
      }), ['ContentBasedRouter']);
    this.register('io.debezium.transforms.Filter',
      (config) => new DebeziumFilter<SourceRecord>(config, (language: string, expression: string) => {
        const normalized = normalizeLanguage(language);
        const create = this.scriptingEngineFactories.get(normalized);
        if (create === undefined) throw new ConnectDataError(`Scripting language ${normalized} is not registered`);
        return create(language, expression);
      }), ['DebeziumFilter']);
    this.register('io.debezium.ai.embeddings.FieldToEmbedding',
      (config) => new FieldToEmbedding<SourceRecord>(
        config,
        this.embeddingModelFactory ?? createOpenAiEmbeddingModel,
      ), ['FieldToEmbedding']);
    this.register('io.debezium.transforms.tracing.ActivateTracingSpan',
      (config) => new ActivateTracingSpan<SourceRecord>(config), ['ActivateTracingSpan']);
    this.register('io.debezium.transforms.openlineage.OpenLineage',
      (config) => new OpenLineage<SourceRecord>(config, this.openLineageEmitterFactory), ['OpenLineage']);
    this.register('io.debezium.transforms.ExtractNewRecordState',
      (config) => new ExtractNewRecordState<SourceRecord>(config), ['ExtractNewRecordState']);
    this.register('io.debezium.connector.mongodb.transforms.ExtractNewDocumentState',
      (config) => new ExtractNewDocumentState<SourceRecord>(config), ['ExtractNewDocumentState']);
    this.register('io.debezium.connector.mongodb.transforms.MongoToRelationalMapper',
      (config) => new MongoToRelationalMapper<SourceRecord>(config), ['MongoToRelationalMapper']);
    this.register('io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb',
      (config) => new TimescaleDb<SourceRecord>(config), ['TimescaleDb']);
    this.register('io.debezium.transforms.ExtractSchemaToNewRecord',
      (config) => {
        const transform = new ExtractSchemaToNewRecord<SourceRecord>();
        transform.configure(config);
        return transform;
      }, ['ExtractSchemaToNewRecord']);
    this.register('io.debezium.transforms.SwapGeometryCoordinates',
      (config) => new SwapGeometryCoordinates<SourceRecord>(config), ['SwapGeometryCoordinates']);
    this.register('io.debezium.transforms.GeometryFormatTransformer',
      (config) => new GeometryFormatTransformer<SourceRecord>(config), ['GeometryFormatTransformer']);
    this.register('io.debezium.transforms.ExtractChangedRecordState',
      (config) => {
        const transform = new ExtractChangedRecordState<SourceRecord>();
        transform.configure(config);
        return transform;
      }, ['ExtractChangedRecordState']);
    this.register('io.debezium.transforms.ToLogicalTopicRouter',
      (config) => new ToLogicalTopicRouter<SourceRecord>(config), ['ToLogicalTopicRouter']);
    this.register('io.debezium.transforms.ByLogicalTableRouter',
      (config) => new ByLogicalTableRouter<SourceRecord>(config), ['ByLogicalTableRouter']);
    this.register('io.debezium.transforms.HeaderToValue',
      (config) => new HeaderToValue<SourceRecord>(config), ['HeaderToValue']);
    this.register('io.debezium.transforms.SchemaChangeEventFilter',
      (config) => new SchemaChangeEventFilter<SourceRecord>(config), ['SchemaChangeEventFilter']);
    this.register('io.debezium.connector.mysql.transforms.ReadToInsertEvent',
      (config) => {
        const transform = new ReadToInsertEvent<SourceRecord>();
        transform.configure(config);
        return transform;
      }, ['ReadToInsertEvent']);
    this.register('io.debezium.transforms.outbox.EventRouter',
      (config) => new EventRouter<SourceRecord>(config), ['EventRouter']);
    this.register('io.debezium.connector.mongodb.transforms.outbox.MongoEventRouter',
      (config) => new MongoEventRouter<SourceRecord>(config), ['MongoEventRouter']);
    this.register('io.debezium.transforms.Neo4jCudConverter',
      (config) => new Neo4jCudConverter<SourceRecord>(config), ['Neo4jCudConverter']);
    this.register('io.debezium.transforms.Neo4jDebeziumConverter',
      (config) => new Neo4jDebeziumConverter<SourceRecord>(config), ['Neo4jDebeziumConverter']);
    this.register('io.debezium.transforms.StringifyFields',
      (config) => new StringifyFields<SourceRecord>(config), ['StringifyFields']);
    this.register('io.debezium.transforms.partitions.PartitionRouting',
      (config) => new PartitionRouting<SourceRecord>(config), ['PartitionRouting']);
    this.register('io.debezium.transforms.TimezoneConverter',
      (config) => new TimezoneConverter<SourceRecord>(config), ['TimezoneConverter']);
    this.register('io.debezium.transforms.VectorToJsonConverter',
      (config) => {
        const transform = new VectorToJsonConverter<SourceRecord>();
        transform.configure(config);
        return transform;
      }, ['VectorToJsonConverter']);
    this.register('org.apache.kafka.connect.transforms.ExtractField$Key',
      (config) => new ExtractFieldKey<SourceRecord>(config), ['ExtractFieldKey']);
    this.register('org.apache.kafka.connect.transforms.ExtractField$Value',
      (config) => new ExtractFieldValue<SourceRecord>(config), ['ExtractFieldValue']);
    this.register('org.apache.kafka.connect.transforms.ValueToKey',
      (config) => new ValueToKey<SourceRecord>(config), ['ValueToKey']);
    this.register('org.apache.kafka.connect.transforms.ReplaceField$Key',
      (config) => new ReplaceFieldKey<SourceRecord>(config), ['ReplaceFieldKey']);
    this.register('org.apache.kafka.connect.transforms.ReplaceField$Value',
      (config) => new ReplaceFieldValue<SourceRecord>(config), ['ReplaceFieldValue']);
    this.register('org.apache.kafka.connect.transforms.SetSchemaMetadata$Key',
      (config) => new SetSchemaMetadataKey<SourceRecord>(config), ['SetSchemaMetadataKey']);
    this.register('org.apache.kafka.connect.transforms.SetSchemaMetadata$Value',
      (config) => new SetSchemaMetadataValue<SourceRecord>(config), ['SetSchemaMetadataValue']);
    this.register('org.apache.kafka.connect.transforms.Cast$Key',
      (config) => new CastKey<SourceRecord>(config), ['CastKey']);
    this.register('org.apache.kafka.connect.transforms.Cast$Value',
      (config) => new CastValue<SourceRecord>(config), ['CastValue']);
    this.register('org.apache.kafka.connect.transforms.Flatten$Key',
      (config) => new FlattenKey<SourceRecord>(config), ['FlattenKey']);
    this.register('org.apache.kafka.connect.transforms.Flatten$Value',
      (config) => new FlattenValue<SourceRecord>(config), ['FlattenValue']);
    this.register('org.apache.kafka.connect.transforms.MaskField$Key',
      (config) => new MaskFieldKey<SourceRecord>(config), ['MaskFieldKey']);
    this.register('org.apache.kafka.connect.transforms.MaskField$Value',
      (config) => new MaskFieldValue<SourceRecord>(config), ['MaskFieldValue']);
    this.register('org.apache.kafka.connect.transforms.InsertHeader',
      (config) => new InsertHeader<SourceRecord>(config), ['InsertHeader']);
    this.register('org.apache.kafka.connect.transforms.DropHeaders',
      (config) => new DropHeaders<SourceRecord>(config), ['DropHeaders']);
    this.register('org.apache.kafka.connect.transforms.Filter',
      (config) => new Filter<SourceRecord>(config), ['Filter']);
    this.register('org.apache.kafka.connect.transforms.HeaderFrom$Key',
      (config) => new HeaderFromKey<SourceRecord>(config), ['HeaderFromKey']);
    this.register('org.apache.kafka.connect.transforms.HeaderFrom$Value',
      (config) => new HeaderFromValue<SourceRecord>(config), ['HeaderFromValue']);
    this.register('org.apache.kafka.connect.transforms.RegexRouter',
      (config) => new RegexRouter<SourceRecord>(config), ['RegexRouter']);
    this.register('org.apache.kafka.connect.transforms.HoistField$Key',
      (config) => new HoistFieldKey<SourceRecord>(config), ['HoistFieldKey']);
    this.register('org.apache.kafka.connect.transforms.HoistField$Value',
      (config) => new HoistFieldValue<SourceRecord>(config), ['HoistFieldValue']);
    this.register('org.apache.kafka.connect.transforms.InsertField$Key',
      (config) => new InsertFieldKey<SourceRecord>(config), ['InsertFieldKey']);
    this.register('org.apache.kafka.connect.transforms.InsertField$Value',
      (config) => new InsertFieldValue<SourceRecord>(config), ['InsertFieldValue']);
    this.register('io.debezium.connector.jdbc.transforms.CollectionNameTransformation',
      (config) => new CollectionNameTransformation<SourceRecord>(config), ['CollectionNameTransformation']);
    this.register('io.debezium.connector.jdbc.transforms.FieldNameTransformation',
      (config) => new FieldNameTransformation<SourceRecord>(config), ['FieldNameTransformation']);
    this.register('io.debezium.connector.postgresql.transforms.DecodeLogicalDecodingMessageContent',
      (config) => new DecodeLogicalDecodingMessageContent<SourceRecord>(config), ['DecodeLogicalDecodingMessageContent']);
    this.register('org.apache.kafka.connect.transforms.TimestampConverter$Key',
      (config) => new TimestampConverterKey<SourceRecord>(config), ['TimestampConverterKey']);
    this.register('org.apache.kafka.connect.transforms.TimestampConverter$Value',
      (config) => new TimestampConverterValue<SourceRecord>(config), ['TimestampConverterValue']);
    this.register('org.apache.kafka.connect.transforms.TimestampRouter',
      (config) => new TimestampRouter<SourceRecord>(config), ['TimestampRouter']);
  }

  register<R extends ConnectRecord<R>>(
    name: string,
    create: (config: Readonly<Record<string, unknown>>) => Transformation<R>,
    aliases: readonly string[] = [],
  ): this {
    if (typeof name !== 'string' || name.trim().length === 0) {
      throw new ConnectDataError('Transformation name must be a non-empty string');
    }
    if (!Array.isArray(aliases) || aliases.some((alias) => typeof alias !== 'string' || alias.trim().length === 0)) {
      throw new ConnectDataError(`Transformation ${name} aliases must be non-empty strings`);
    }
    const names = [name, ...aliases];
    if (new Set(names).size !== names.length) throw new ConnectDataError(`Transformation ${name} repeats a name or alias`);
    for (const candidate of names) {
      if (this.factories.has(candidate)) throw new ConnectDataError(`Transformation type ${candidate} is already registered`);
    }
    for (const candidate of names) this.factories.set(candidate, create as TransformationFactory);
    return this;
  }

  registerOversizedRecordStorage(
    className: string,
    create: (config: Readonly<Record<string, string>>) => OversizedRecordStorage,
  ): this {
    if (typeof className !== 'string' || className.trim().length === 0) {
      throw new ConnectDataError('Oversized-record storage class name must be a non-empty string');
    }
    if (typeof create !== 'function') {
      throw new ConnectDataError(`Oversized-record storage ${className} must provide a factory`);
    }
    if (this.oversizedRecordStorageFactories.has(className)) {
      throw new ConnectDataError(`Oversized-record storage ${className} is already registered`);
    }
    this.oversizedRecordStorageFactories.set(className, create);
    return this;
  }

  registerScriptingEngine(language: string, create: ScriptingEngineFactory): this {
    if (typeof language !== 'string' || language.trim().length === 0) {
      throw new ConnectDataError('Scripting language name must be a non-empty string');
    }
    if (typeof create !== 'function') throw new ConnectDataError(`Scripting language ${language} must provide a factory`);
    const normalized = normalizeLanguage(language.startsWith('jsr223.') || language.startsWith('wasm.')
      ? language
      : `jsr223.${language}`);
    if (this.scriptingEngineFactories.has(normalized)) {
      throw new ConnectDataError(`Scripting language ${normalized} is already registered`);
    }
    this.scriptingEngineFactories.set(normalized, create);
    return this;
  }

  registerOpenLineageEmitterFactory(factory: OpenLineageEmitterFactory): this {
    if (typeof factory !== 'function') throw new ConnectDataError('OpenLineage emitter factory must be a function');
    if (this.openLineageEmitterFactory !== null) throw new ConnectDataError('An OpenLineage emitter factory is already registered');
    this.openLineageEmitterFactory = factory;
    return this;
  }

  registerEmbeddingModelFactory(factory: EmbeddingModelFactory): this {
    if (typeof factory !== 'function') throw new ConnectDataError('Embedding model factory must be a function');
    if (this.embeddingModelFactory !== null) throw new ConnectDataError('An embedding model factory is already registered');
    this.embeddingModelFactory = factory;
    return this;
  }

  scriptingEngineNames(): readonly string[] {
    return Object.freeze([...this.scriptingEngineFactories.keys()].sort());
  }

  registerPredicate<R extends ConnectRecord<R>>(
    name: string,
    create: (config: Readonly<Record<string, unknown>>) => RecordPredicate<R>,
    aliases: readonly string[] = [],
  ): this {
    if (typeof name !== 'string' || name.trim().length === 0) {
      throw new ConnectDataError('Predicate name must be a non-empty string');
    }
    if (!Array.isArray(aliases) || aliases.some((alias) => typeof alias !== 'string' || alias.trim().length === 0)) {
      throw new ConnectDataError('Predicate aliases must be non-empty strings');
    }
    const names = [name, ...aliases];
    if (new Set(names).size !== names.length) throw new ConnectDataError('Predicate registration repeats a name or alias');
    for (const candidate of names) {
      if (this.predicateFactories.has(candidate)) throw new ConnectDataError('Predicate type ' + candidate + ' is already registered');
    }
    for (const candidate of names) this.predicateFactories.set(candidate, create as unknown as PredicateFactory);
    return this;
  }

  has(name: string): boolean {
    return this.factories.has(name);
  }

  async createChain<R extends ConnectRecord<R>>(
    connectorConfig: ConnectorConfig,
  ): Promise<TransformationChain<R> | undefined> {
    const rawAliases = connectorConfig.transforms;
    if (rawAliases === undefined || rawAliases.trim().length === 0) return undefined;
    const aliases = rawAliases.split(',').map((alias) => alias.trim());
    if (aliases.some((alias) => alias.length === 0)) {
      throw new ConnectDataError('transforms must contain non-empty transformation aliases');
    }
    if (new Set(aliases).size !== aliases.length) throw new ConnectDataError('transforms cannot repeat an alias');
    const predicateDefinitions = readPredicateDefinitions(connectorConfig);

    const transformations: Transformation<R>[] = [];
    try {
      for (const alias of aliases) {
        const prefix = `transforms.${alias}.`;
        const type = connectorConfig[`${prefix}type`];
        if (type === undefined || type.trim().length === 0) {
          throw new ConnectDataError(`Transformation ${alias} requires ${prefix}type`);
        }
        const factory = this.factories.get(type);
        if (factory === undefined) throw new ConnectDataError(`Transformation type ${type} is not registered`);
        const predicateName = connectorConfig[prefix + 'predicate']?.trim() ?? '';
        const predicateDefinition = predicateName.length === 0 ? undefined : predicateDefinitions.get(predicateName);
        if (predicateName.length > 0 && predicateDefinition === undefined) {
          throw new ConnectDataError('Transformation ' + alias + ' references an undefined predicate ' + predicateName);
        }
        const predicateFactory = predicateDefinition === undefined
          ? undefined
          : this.predicateFactories.get(predicateDefinition.type);
        if (predicateDefinition !== undefined && predicateFactory === undefined) {
          throw new ConnectDataError('Predicate type ' + predicateDefinition.type + ' is not registered');
        }
        const negate = readBooleanConfig(connectorConfig[prefix + 'negate'], prefix + 'negate');
        const config: Record<string, unknown> = {};
        for (const [name, value] of Object.entries(connectorConfig)) {
          if (name.startsWith(prefix) && name !== prefix + 'type' &&
            name !== prefix + 'predicate' && name !== prefix + 'negate') {
            config[name.slice(prefix.length)] = value;
          }
        }
        if (type === 'io.debezium.transforms.openlineage.OpenLineage' || type === 'OpenLineage') {
          for (const [name, value] of Object.entries(connectorConfig)) {
            if (name.startsWith('openlineage.') || [
              'topic.prefix', 'name', 'connector.class', 'connector.name', 'task.id',
              'schema.history.internal.kafka.bootstrap.servers',
            ].includes(name)) config[name] = value;
          }
        }
        let predicate: RecordPredicate<R> | undefined;
        if (predicateFactory !== undefined && predicateDefinition !== undefined) {
          predicate = predicateFactory(predicateDefinition.config) as unknown as RecordPredicate<R>;
        }
        let transformation: Transformation<R>;
        try {
          transformation = factory(config) as Transformation<R>;
        } catch (error) {
          await predicate?.close();
          throw error;
        }
        transformations.push(predicate === undefined
          ? transformation
          : new PredicateTransformation(transformation, predicate, negate));
      }
    } catch (error) {
      const closeErrors: unknown[] = [];
      await Promise.all(transformations.map((transformation) =>
        Promise.resolve().then(() => transformation.close()).catch((closeError: unknown) => closeErrors.push(closeError))));
      if (closeErrors.length > 0) {
        throw new AggregateError([error, ...closeErrors], 'Could not configure transformation chain');
      }
      throw error;
    }
    return new TransformationChain(transformations);
  }
}

function readPredicateDefinitions(config: ConnectorConfig): ReadonlyMap<string, PredicateDefinition> {
  const rawAliases = config.predicates;
  const definitions = new Map<string, PredicateDefinition>();
  if (rawAliases === undefined || rawAliases.trim().length === 0) return definitions;
  const aliases = rawAliases.split(',').map((alias) => alias.trim());
  if (aliases.some((alias) => alias.length === 0)) {
    throw new ConnectDataError('predicates must contain non-empty aliases');
  }
  if (new Set(aliases).size !== aliases.length) throw new ConnectDataError('predicates cannot repeat an alias');
  for (const alias of aliases) {
    const prefix = 'predicates.' + alias + '.';
    const type = config[prefix + 'type'];
    if (type === undefined || type.trim().length === 0) {
      throw new ConnectDataError('Predicate ' + alias + ' requires ' + prefix + 'type');
    }
    const predicateConfig: Record<string, unknown> = {};
    for (const [name, value] of Object.entries(config)) {
      if (name.startsWith(prefix) && name !== prefix + 'type') {
        predicateConfig[name.slice(prefix.length)] = value;
      }
    }
    definitions.set(alias, { type, config: Object.freeze(predicateConfig) });
  }
  return definitions;
}

function readBooleanConfig(value: string | undefined, name: string): boolean {
  if (value === undefined) return false;
  if (/^true$/i.test(value.trim())) return true;
  if (/^false$/i.test(value.trim())) return false;
  throw new ConnectDataError(name + ' must be true or false');
}
