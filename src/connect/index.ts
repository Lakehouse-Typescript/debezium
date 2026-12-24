export {
  ConnectConflictError,
  ConnectDataError,
  ConnectNotFoundError,
  RetriableConnectError,
  Schema,
  SchemaBuilder,
  Struct,
  type PrimitiveSchemaType,
  type SchemaField,
  type SchemaFieldDefinition,
  type SchemaOptions,
  type SchemaType,
} from './data.js';
export { Geometry, Geography, Point, Circle, Line, convertGeometryFormat, type GeometryFormat } from './geometry.js';
export {
  Envelope,
  EnvelopeBuilder,
  EnvelopeFieldName,
  Operation,
  operationForCode,
  type OperationCode,
} from './envelope.js';
export {
  JsonConverter,
  fromConnectDataAsync,
  fromConnectHeaderAsync,
  parseConnectJson,
  stringifyConnectJson,
  toConnectDataAsync,
  toConnectHeaderAsync,
  type Converter,
  type DecimalFormat,
  type HeaderConverter,
  type JsonConverterOptions,
  type SchemaAndValue,
} from './converter.js';
export { AvroConverter } from './avro-converter.js';
export { ProtobufConverter } from './protobuf-converter.js';
export { JsonSchemaConverter } from './json-schema-converter.js';
export { SchemaNameAdjuster, type SchemaNameAdjustmentMode } from './schema-name-adjuster.js';
export {
  CloudEventsConverter,
  type CloudEventsAvroConverterFactory,
  type CloudEventsConverterOptions,
} from './cloud-events-converter.js';
export { BinaryDataConverter, DebeziumByteArrayConverter, type ConverterDelegateFactory } from './debezium-converters.js';
export {
  ByteArrayConverter,
  SimpleHeaderConverter,
  StringConverter,
  type StringConverterOptions,
} from './native-converters.js';
export {
  ConverterClassName,
  ConverterRegistry,
  createBuiltInConverterRegistry,
  createConnectConverterSet,
  type ConnectConverterSet,
  type ConnectConverterSetOptions,
} from './converter-registry.js';
export { type ConnectorConfig, type ConnectorConfigError, type ConnectorContext, type OffsetReader, type SourceConnector, type SourceConnectorContext, type SourceOffset, type SourcePartition, type SourceTask, type SourceTaskContext, type SourceTaskFactory } from './connector.js';
export {
  createBuiltInKafkaProducerInterceptorRegistry,
  DebeziumTracingProducerInterceptor,
  DEBEZIUM_TRACING_PRODUCER_INTERCEPTOR,
  KafkaProducerInterceptorRegistry,
  type KafkaProducerInterceptor,
  type KafkaProducerInterceptorFactory,
  type KafkaProducerRecord,
} from './producer-interceptor.js';
export {
  ConfigProviderClassName,
  ConfigProviderRegistry,
  ConfigProviderTransformer,
  DirectoryConfigProvider,
  EnvVarConfigProvider,
  FileConfigProvider,
  type ConfigProvider,
  type ConfigProviderData,
  type ConfigProviderFactory,
  type ResolvedConnectConfig,
} from './config-provider.js';
export {
  ConnectorRegistry,
  type ConnectorKind,
  type ConnectorPluginDescriptor,
  type ConnectorPluginInstance,
  type ConnectorPluginRegistration,
} from './connector-registry.js';
export {
  SnapshotterRegistry,
  createBuiltInSnapshotterRegistry,
  createSnapshotterForMode,
  type Snapshotter,
  type SnapshotterFactory,
  type SnapshotterProperties,
} from './snapshotter.js';
export {
  IncrementalSnapshotContext,
  INCREMENTAL_SNAPSHOT_OFFSET_KEYS,
  type IncrementalSnapshotCondition,
  type IncrementalSnapshotContextOptions,
  type IncrementalSnapshotDataCollection,
} from './incremental-snapshot.js';
export {
  createBuiltInConnectorRegistry,
  type BuiltInConnectorRegistryOptions,
} from './builtin-connector-registry.js';
export {
  MongoDbAuthProviderClassName,
  MongoDbAuthProviderRegistry,
  createBuiltInMongoDbAuthProviderRegistry,
  type MongoDbAuthProvider,
  type MongoDbAuthProviderFactory,
} from '../mongodb/auth-provider.js';
export {
  connectorConfigValidation,
  validateConnectorConfig,
  type ConnectorConfigValidation,
  type ConnectorConfigValidator,
} from './connector-validation.js';
export { type WorkerTaskState, type WorkerTaskStateChange } from './worker-state.js';
export {
  ConnectWorker,
  type AddConnectorOptions,
  type ConnectConnectorInfo,
  type ConnectTaskInfo,
  type ConnectWorkerOptions,
  type ConnectorPluginConfigKeyInfo,
  type ConnectorPluginConfigValidation,
  type ConnectorPluginInfo,
  type ConnectorRuntimeState,
  type InitialConnectorState,
  type RestartConnectorOptions,
  type SourceOffsetChange,
} from './worker.js';
export {
  ConnectRestApi,
  type ConnectLoggerControl,
  type ConnectLoggerLevelInfo,
  type ConnectRestAddress,
  type ConnectRestApiOptions,
} from './rest-api.js';
export { SourceRecord, type ConnectRecord, type RecordHeader, type SourceRecordOptions } from './record.js';
export {
  SchemaChangeRecordBuilder,
  type SchemaChangeColumn,
  type SchemaChangeRecordOptions,
  type SchemaChangeTable,
  type SchemaChangeTableEntry,
  type SchemaChangeTableType,
} from './schema-change.js';
export {
  InProcessSignalChannel,
  parseStandardSignalCommand,
  parseSnapshotSignal,
  type DebeziumSignal,
  type LogSignalCommand,
  type SchemaChangesSignalCommand,
  type SnapshotSignalCommand,
  type SnapshotSignalCondition,
  type SnapshotSignalType,
  type StandardSignalCommand,
} from './signals.js';
export {
  type SinkConnector,
  type SinkOffset,
  type SinkPartitionOffset,
  type SinkTask,
  type SinkTaskContext,
  type SinkTaskFactory,
  type TopicPartition,
} from './sink-connector.js';
export { SinkRecord, type SinkRecordOptions, type SinkTimestampType } from './sink-record.js';
export { KafkaJsSinkRecordSource, type KafkaJsSinkRecordSourceOptions } from './kafka-js-record-source.js';
export {
  SinkWorker,
  type SinkErrorReporter,
  type SinkErrorStage,
  type SinkRecordFailureReport,
  type SinkRecordBatchOptions,
  type SinkRecordSource,
  type SinkRecordSourceHandlers,
  type SinkSubscription,
  type SinkWorkerOptions,
  type SinkWorkerRunOptions,
} from './sink-worker.js';
export {
  FileSourceOffsetStore,
  MemorySourceOffsetStore,
  type SourceOffsetEntry,
  type SourceOffsetStore,
  type SourceOffsetStoreMutation,
} from './offset-store.js';
export {
  FileSchemaHistoryStore,
  MemorySchemaHistoryStore,
  parseSchemaHistoryRecordValue,
  parseSchemaHistoryTableId,
  parseSchemaHistoryTableIdParts,
  quoteSchemaHistoryTableId,
  quoteSchemaHistoryTableIdParts,
  type SchemaHistoryColumn,
  type SchemaHistoryRecord,
  type SchemaHistoryStore,
  type SchemaHistoryTableChange,
  type SchemaHistoryTableSchema,
} from './schema-history.js';
export {
  KafkaJsSchemaHistoryStore,
  type KafkaJsSchemaHistoryStoreOptions,
} from './kafka-schema-history-store.js';
export {
  RedisSourceOffsetStore,
  type RedisSourceOffsetStoreClient,
  type RedisSourceOffsetStoreOptions,
} from './redis-source-offset-store.js';
export {
  RedisSchemaHistoryStore,
  type RedisSchemaHistoryStoreOptions,
} from './redis-schema-history-store.js';
export type { RedisSchemaHistoryClient } from './redis-source-offset-store.js';
export {
  S3SchemaHistoryStore,
  type S3SchemaHistoryClient,
  type S3SchemaHistoryStoreOptions,
} from './s3-schema-history-store.js';
export {
  AzureBlobSchemaHistoryStore,
  type AzureBlobSchemaHistoryClient,
  type AzureBlobSchemaHistoryStoreOptions,
} from './azure-blob-schema-history-store.js';
export {
  KafkaJsSourceOffsetStore,
  type KafkaJsSourceOffsetStoreOptions,
  type KafkaOffsetTopicCreationOptions,
} from './kafka-source-offset-store.js';
export { createKafkaConnectSourceOffsetStoreFactory } from './offset-store-provider.js';
export {
  KafkaJsConnectConfigBackingStore,
  type ConnectConfigChange,
  type ConnectTargetState,
  type KafkaConnectTopicCreationOptions,
  type KafkaJsConnectConfigBackingStoreOptions,
  type StoredConnectorConfig,
} from './kafka-config-backing-store.js';
export {
  KafkaJsConnectWorkerGroup,
  type ConnectWorkerGroupAssignment,
  type ConnectWorkerGroupTopicOptions,
  type KafkaJsConnectWorkerGroupOptions,
} from './kafka-worker-group.js';
export {
  KafkaJsConnectStatusBackingStore,
  type ConnectConnectorStatus,
  type ConnectStatusChange,
  type ConnectStatusState,
  type ConnectTaskStatus,
  type ConnectTopicStatus,
  type KafkaJsConnectStatusBackingStoreOptions,
  type KafkaStatusTopicCreationOptions,
} from './kafka-status-backing-store.js';
export {
  SourceRecordWriterError,
  SourceWorker,
  type SourceRecordCommit,
  type SourceConversionHandler,
  type SourceErrorReporter,
  type SourceRecordFailureReport,
  type SourceRecordWriter,
  type SourceWorkerOptions,
  type SourceWorkerRunOptions,
} from './source-worker.js';
export {
  TransactionFieldName,
  TransactionStructMaker,
  transactionBlockSchema,
  transactionEventCountPerDataCollectionSchema,
  transactionSchemas,
  type TransactionContext,
  type TransactionCount,
  type TransactionSchemas,
} from './transaction.js';
export { eventTimestampValues, type EpochInstant, type EventTimestamp, type EventTimestampValues } from './timestamp.js';
export { PredicateTransformation, TransformationChain, type Transformation } from './transforms.js';
export {
  HasHeaderKey,
  RecordIsTombstone,
  TopicNameMatches,
  FieldValueMatches,
  type RecordPredicate,
} from './predicates.js';
export { TransformationRegistry } from './transformation-registry.js';
