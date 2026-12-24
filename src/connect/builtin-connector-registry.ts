import { optionalDependency } from '../core/optional-dependency.js';
import { readFileSync } from 'node:fs';
import { ConfigDefinition, ConfigValidators, type ConfigFieldDefinition, type ConfigValue, type Configuration } from '../config/configuration.js';
import { EJSON } from 'bson';
import type { KafkaConfig } from 'kafkajs';
import type { Document, MongoClientOptions } from 'mongodb';
import type { ConnectionOptions as MySqlConnectionOptions } from 'mysql2';
import type { ConnectorConfig, ConnectorConfigError, SourceConnector, SourceConnectorContext, SourceTaskFactory } from './connector.js';
import { ConnectorRegistry, type ConnectorPluginRegistration } from './connector-registry.js';
import { createBuiltInSnapshotterRegistry, type SnapshotterRegistry } from './snapshotter.js';
import { MySqlSourceConnector, MariaDbSourceConnector } from '../binlog/source-connector.js';
import { KafkaJsSchemaHistoryStore } from './kafka-schema-history-store.js';
import { RedisSchemaHistoryStore } from './redis-schema-history-store.js';
import { S3SchemaHistoryStore } from './s3-schema-history-store.js';
import { AzureBlobSchemaHistoryStore } from './azure-blob-schema-history-store.js';
import { ConnectDataError } from './data.js';
import { ConfigurationError } from '../core/errors.js';
import {
  MongoDbSourceConnector,
  type MongoCaptureScope,
  type MongoFiltersMatchMode,
  type MongoOversizeHandlingMode,
  type MongoPostImageMode,
  type MongoPreImageMode,
  type MongoSkippedOperation,
} from '../mongodb/source-connector.js';
import {
  MongoDbAuthProviderClassName,
  createBuiltInMongoDbAuthProviderRegistry,
  type MongoDbAuthProviderRegistry,
} from '../mongodb/auth-provider.js';
import { MongoFieldSelector } from '../mongodb/field-selector.js';
import { MongoDbSinkConnector, type MongoDbSinkConnectorOptions } from '../mongodb/sink-connector.js';
import { OracleSourceConnector } from '../oracle/source-connector.js';
import { SqlServerSourceConnector } from '../sqlserver/source-connector.js';
import { JdbcSinkConnector, type JdbcSinkConnectorConstructionOptions } from '../jdbc/sink-connector.js';
import { MemoryOffsetStore } from '../core/offset-store.js';
import { ConnectPostgresOffsetStore } from '../postgres/connect-offset-store.js';
import type { TemporalPrecisionMode } from '../relational/temporal-precision.js';
import {
  parseSkippedOperations,
  parseSnapshotSelectStatementOverrides,
  parseTlsFiles,
  skippedOperationsField,
  timePrecisionModeField,
  unusedConnectorOptions,
} from './connector-options.js';
import {
  DEFAULT_POSTGRES_STREAMING_BATCH_SIZE,
  DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER,
  normalizePostgresOptions,
  parsePostgresReplicaIdentityOverrides,
  type PostgresConnectionOptions,
  type PostgresConnectorOptions,
} from '../postgres/config.js';
import { PostgresSourceConnector } from '../postgres/source-connector.js';
import type { CustomConverterFactoryRegistry } from '../relational/custom-converters.js';
import {
  TopicNamingStrategyClassName,
  createBuiltInTopicNamingStrategyRegistry,
  type TopicNamingStrategy,
  type TopicNamingStrategyRegistry,
} from '../relational/topic-naming-strategy.js';
import { SqliteSourceConnector } from '../sqlite/source-connector.js';
import { ElasticsearchSinkConnector } from '../elasticsearch/sink-connector.js';
import { CockroachDbSourceConnector } from '../cockroachdb/source-connector.js';
import type { CockroachDbConnectorOptions } from '../cockroachdb/config.js';
import { DEBEZIUM_VERSION } from '../core/version.js';

const mongoKeyStore = optionalDependency<typeof import('jks-js')>('jks-js');

const TOPIC_PREFIX: ConfigFieldDefinition = {
  ...stringField('topic.prefix', 'Topic prefix used to name emitted topics.', true),
  validator: validateTopicNameConfig,
};
function topicNamingConfigurationFields(defaultStrategy: string): ConfigFieldDefinition[] {
  return [
    { name: 'topic.naming.strategy', type: 'class', defaultValue: defaultStrategy, validator: validateTopicNamingStrategyConfig, importance: 'medium', documentation: 'Strategy used to name data, schema, heartbeat, and transaction topics.' },
    { name: 'topic.delimiter', type: 'string', defaultValue: '.', validator: validateTopicNameConfig, importance: 'low', documentation: 'Delimiter used when a topic naming strategy combines name parts.' },
    { name: 'topic.cache.size', type: 'int', defaultValue: 10000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum topic names retained by the naming strategy cache.' },
    { name: 'topic.heartbeat.prefix', type: 'string', defaultValue: '__debezium-heartbeat', validator: validateTopicNameConfig, importance: 'low', documentation: 'Prefix used for the heartbeat topic.' },
    { name: 'topic.heartbeat.name', type: 'string', validator: (value) => validateTopicNameConfig(value, undefined, true), importance: 'low', documentation: 'Explicit heartbeat topic name.' },
    { name: 'topic.transaction', type: 'string', defaultValue: 'transaction', validator: validateTopicNameConfig, importance: 'low', documentation: 'Suffix used for the transaction topic.' },
    { name: 'topic.regex', type: 'string', importance: 'low', documentation: 'Full-match regular expression used by regex topic naming strategies.' },
    { name: 'topic.replacement', type: 'string', importance: 'low', documentation: 'Java-style capture-group replacement used by regex topic naming strategies.' },
    { name: 'topic.key.enforce.uniqueness', type: 'boolean', defaultValue: true, importance: 'low', documentation: 'Add the physical source topic to each key when regex routing can merge tables.' },
    { name: 'topic.key.field.name', type: 'string', defaultValue: '__dbz__physicalTableIdentifier', importance: 'low', documentation: 'Key field used to distinguish source tables routed to one topic.' },
    { name: 'topic.key.field.regex', type: 'string', importance: 'low', documentation: 'Optional full-match expression used to derive the physical table identifier in record keys.' },
    { name: 'topic.key.field.replacement', type: 'string', importance: 'low', documentation: 'Java-style capture-group replacement for the physical table identifier in record keys.' },
    { name: 'schema.name.adjustment.mode', type: 'string', defaultValue: 'none', allowedValues: ['none', 'avro', 'avro_unicode'], importance: 'low', documentation: 'Adjust generated schema names for converter compatibility.' },
    { name: 'field.name.adjustment.mode', type: 'string', defaultValue: 'none', allowedValues: ['none', 'avro', 'avro_unicode'], importance: 'low', documentation: 'Adjust record field names for converter compatibility.' },
  ];
}

function validateTopicNamingStrategyConfig(
  value: import('../config/configuration.js').ConfigValue,
  values: Readonly<Record<string, import('../config/configuration.js').ConfigValue>>,
): string | undefined {
  if (typeof value !== 'string') return 'Must name a topic naming strategy';
  if (![
    TopicNamingStrategyClassName.defaultRegex,
    TopicNamingStrategyClassName.schemaRegex,
    'default-regex',
    'schema-regex',
  ].includes(value)) return undefined;
  const topicRegex = values['topic.regex'];
  if (typeof topicRegex !== 'string' || topicRegex.trim().length === 0) return 'topic.regex is required by regex topic naming strategies';
  try {
    new RegExp(topicRegex);
  } catch {
    return 'Must be a valid regular expression';
  }
  const topicReplacement = values['topic.replacement'];
  if (typeof topicReplacement !== 'string' || topicReplacement.trim().length === 0) return 'topic.replacement is required by regex topic naming strategies';
  const keyRegex = values['topic.key.field.regex'];
  if (typeof keyRegex === 'string' && keyRegex.trim().length > 0) {
    try {
      new RegExp(keyRegex);
    } catch {
      return 'topic.key.field.regex must be a valid regular expression';
    }
    const keyReplacement = values['topic.key.field.replacement'];
    if (typeof keyReplacement !== 'string' || keyReplacement.trim().length === 0) {
      return 'topic.key.field.replacement is required when topic.key.field.regex is set';
    }
  }
  return undefined;
}

function validateTopicNameConfig(
  value: import('../config/configuration.js').ConfigValue,
  _values?: Readonly<Record<string, import('../config/configuration.js').ConfigValue>>,
  allowEmpty = false,
): string | undefined {
  if (typeof value !== 'string') return 'Must be a string';
  if (allowEmpty && value.length === 0) return undefined;
  return value.length > 0 && !/[^A-Za-z0-9._-]/.test(value)
    ? undefined
    : 'Only letters, numbers, dots, underscores, and hyphens are allowed';
}

function validateMongoFilterList(
  value: ConfigValue,
  values: Readonly<Record<string, ConfigValue>>,
): string | undefined {
  if (!Array.isArray(value) || value.length === 0) return undefined;
  if (value.some((item) => item.trim().length === 0)) return 'Filter lists cannot contain empty values';
  if ((values['filters.match.mode'] ?? 'regex') === 'literal') return undefined;
  try {
    for (const pattern of value) new RegExp(`^(?:${pattern})$`, 'i');
    return undefined;
  } catch (error) {
    return `Contains an invalid regular expression: ${error instanceof Error ? error.message : String(error)}`;
  }
}

function nonEmptyList(values: readonly string[] | undefined): readonly string[] | undefined {
  return values === undefined || values.length === 0 ? undefined : values;
}

const HOST = stringField('database.hostname', 'Database host name.', true);
const USER = stringField('database.user', 'Database user name.', true);
const PASSWORD = {
  name: 'database.password',
  type: 'password',
  importance: 'high',
  sensitive: true,
  documentation: 'Database password.',
} satisfies ConfigFieldDefinition;
const maxRetriesField: ConfigFieldDefinition = { name: 'errors.max.retries', type: 'int', defaultValue: -1, validator: ConfigValidators.range({ min: -1 }), importance: 'medium', documentation: 'Reconnect attempts after connection errors; -1 retries without limit and 0 fails at once.' };
const TOMBSTONES = booleanField('tombstones.on.delete', 'Emit a tombstone after delete events.', true);
const sourceTaskMaxTasksConfigurationField: ConfigFieldDefinition = {
  name: 'tasks.max',
  type: 'int',
  defaultValue: 1,
  validator: ConfigValidators.range({ min: 1, max: 2_147_483_647 }),
  importance: 'high',
  documentation: 'Maximum number of tasks the connector can run.',
};
const sourceTaskBatchConfigurationField: ConfigFieldDefinition = {
  name: 'max.batch.size',
  type: 'int',
  defaultValue: 2048,
  validator: ConfigValidators.range({ min: 1, max: 2_147_483_647 }),
  importance: 'medium',
  documentation: 'Maximum number of source records processed in one batch.',
};
const sourceTaskPollConfigurationField: ConfigFieldDefinition = {
  name: 'poll.interval.ms',
  type: 'long',
  defaultValue: 500,
  validator: ConfigValidators.range({ min: 1 }),
  importance: 'medium',
  documentation: 'Time to wait for source records after a poll returns no records; values above 5000 ms are capped.',
};
const sourceTaskRuntimeConfigurationFields = [
  sourceTaskMaxTasksConfigurationField,
  sourceTaskBatchConfigurationField,
  sourceTaskPollConfigurationField,
];
const snapshotterConfigurationFields: ConfigFieldDefinition[] = [
  { name: 'snapshot.mode.custom.name', type: 'string', importance: 'medium', documentation: 'Name of the registered custom snapshotter used by snapshot.mode=custom.' },
  { name: 'snapshot.mode.configuration.based.snapshot.data', type: 'boolean', defaultValue: false, importance: 'medium', documentation: 'Include table data in a configuration-based snapshot.' },
  { name: 'snapshot.mode.configuration.based.snapshot.schema', type: 'boolean', defaultValue: false, importance: 'medium', documentation: 'Include schema metadata in a configuration-based snapshot.' },
  { name: 'snapshot.mode.configuration.based.start.stream', type: 'boolean', defaultValue: false, importance: 'medium', documentation: 'Start streaming after a configuration-based snapshot.' },
  { name: 'snapshot.mode.configuration.based.snapshot.on.schema.error', type: 'boolean', defaultValue: false, importance: 'low', documentation: 'Take a snapshot when schema recovery is needed.' },
  { name: 'snapshot.mode.configuration.based.snapshot.on.data.error', type: 'boolean', defaultValue: false, importance: 'low', documentation: 'Take a snapshot when a data gap is detected.' },
];
const redisSchemaHistoryConfigurationFields: ConfigFieldDefinition[] = [
  { name: 'schema.history.internal.redis.address', type: 'string', importance: 'high', documentation: 'Redis host and port used for schema history.' },
  { name: 'schema.history.internal.redis.key', type: 'string', defaultValue: 'metadata:debezium:schema_history', importance: 'medium', documentation: 'Redis Stream key used for schema history.' },
  stringField('schema.history.internal.redis.user', 'Redis username for schema history.'),
  { name: 'schema.history.internal.redis.password', type: 'password', sensitive: true, importance: 'medium', documentation: 'Redis password for schema history.' },
  { name: 'schema.history.internal.redis.db.index', type: 'int', defaultValue: 0, validator: ConfigValidators.range({ min: 0, max: 15 }), importance: 'low', documentation: 'Redis database index for schema history.' },
  booleanField('schema.history.internal.redis.ssl.enabled', 'Enable TLS for Redis schema history.', false),
  booleanField('schema.history.internal.redis.ssl.hostname.verification.enabled', 'Verify the Redis TLS hostname.', false),
  stringField('schema.history.internal.redis.ssl.truststore.path', 'Redis TLS truststore path.'),
  stringField('schema.history.internal.redis.ssl.truststore.password', 'Redis TLS truststore password.'),
  { name: 'schema.history.internal.redis.ssl.truststore.type', type: 'string', defaultValue: 'JKS', allowedValues: ['JKS', 'PKCS12', 'PKCS#12', 'P12', 'PFX'], importance: 'low', documentation: 'Redis TLS truststore format.' },
  stringField('schema.history.internal.redis.ssl.keystore.path', 'Redis TLS keystore path.'),
  stringField('schema.history.internal.redis.ssl.keystore.password', 'Redis TLS keystore password.'),
  { name: 'schema.history.internal.redis.ssl.keystore.type', type: 'string', defaultValue: 'JKS', allowedValues: ['JKS', 'PKCS12', 'PKCS#12', 'P12', 'PFX'], importance: 'low', documentation: 'Redis TLS keystore format.' },
  { name: 'schema.history.internal.redis.connection.timeout.ms', type: 'int', defaultValue: 2000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Redis connection timeout for schema history.' },
  { name: 'schema.history.internal.redis.socket.timeout.ms', type: 'int', defaultValue: 2000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Redis socket timeout for schema history.' },
  { name: 'schema.history.internal.redis.retry.initial.delay.ms', type: 'int', defaultValue: 300, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Initial delay between Redis schema history retries.' },
  { name: 'schema.history.internal.redis.retry.max.delay.ms', type: 'int', defaultValue: 10000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum delay between Redis schema history retries.' },
  { name: 'schema.history.internal.redis.retry.max.attempts', type: 'int', defaultValue: 10, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum Redis schema history retry attempts.' },
  booleanField('schema.history.internal.redis.wait.enabled', 'Wait for Redis schema history writes to reach a replica.', false),
  { name: 'schema.history.internal.redis.wait.timeout.ms', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Timeout for Redis schema history replica acknowledgement.' },
  booleanField('schema.history.internal.redis.wait.retry.enabled', 'Retry Redis schema history writes until a replica acknowledges them.', false),
  { name: 'schema.history.internal.redis.wait.retry.delay.ms', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Delay before retrying Redis schema history replica acknowledgement.' },
  booleanField('schema.history.internal.redis.cluster.enabled', 'Use Redis Cluster for schema history.', false),
];
const s3SchemaHistoryConfigurationFields: ConfigFieldDefinition[] = [
  stringField('schema.history.internal.s3.region.name', 'AWS region for S3 schema history; required when this backend is selected.'),
  stringField('schema.history.internal.s3.bucket.name', 'S3 bucket for schema history; required when this backend is selected.'),
  stringField('schema.history.internal.s3.object.name', 'S3 object key for schema history; required when this backend is selected.'),
  stringField('schema.history.internal.s3.access.key.id', 'Optional static AWS access key for S3 schema history.'),
  { name: 'schema.history.internal.s3.secret.access.key', type: 'password', sensitive: true, importance: 'high', documentation: 'Optional static AWS secret key for S3 schema history.' },
  stringField('schema.history.internal.s3.endpoint', 'Optional S3-compatible endpoint URL for schema history.'),
  booleanField('schema.history.internal.s3.forcePathStyle', 'Use path-style S3 URLs for schema history.', false),
];
const azureBlobSchemaHistoryConfigurationFields: ConfigFieldDefinition[] = [
  { name: 'schema.history.internal.azure.storage.account.connectionstring', type: 'password', sensitive: true, importance: 'high', documentation: 'Azure Storage connection string used for schema history.' },
  stringField('schema.history.internal.azure.storage.account.name', 'Azure Storage account name used with Azure credentials.'),
  stringField('schema.history.internal.azure.storage.account.blob.endpoint', 'Optional Azure Blob account endpoint, including sovereign cloud endpoints.'),
  stringField('schema.history.internal.azure.storage.account.container.name', 'Blob container used for schema history; required when this backend is selected.'),
  stringField('schema.history.internal.azure.storage.blob.name', 'Blob name used for schema history; required when this backend is selected.'),
];
const schemaHistoryBackendConfigurationFields: ConfigFieldDefinition[] = [
  { name: 'schema.history.internal.file.filename', type: 'string', importance: 'medium', documentation: 'Path to the JSON Lines file used to persist schema history.' },
  booleanField('schema.history.internal.store.only.captured.tables.ddl', 'Store schema history for tables selected by the capture filters.', false),
  { name: 'schema.history.internal.kafka.topic', type: 'string', importance: 'high', documentation: 'Kafka topic used to persist schema history.' },
  { name: 'schema.history.internal.kafka.bootstrap.servers', type: 'list', importance: 'high', documentation: 'Kafka bootstrap brokers for schema history.' },
  { name: 'schema.history.internal.kafka.security.protocol', type: 'string', defaultValue: 'PLAINTEXT', allowedValues: ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'], importance: 'medium', documentation: 'Kafka security protocol used by schema history clients.' },
  { name: 'schema.history.internal.kafka.sasl.mechanism', type: 'string', allowedValues: ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'], importance: 'medium', documentation: 'SASL mechanism used by Kafka schema history clients.' },
  stringField('schema.history.internal.kafka.sasl.username', 'SASL username for Kafka schema history clients.'),
  { name: 'schema.history.internal.kafka.sasl.password', type: 'password', sensitive: true, importance: 'medium', documentation: 'SASL password for Kafka schema history clients.' },
  stringField('schema.history.internal.kafka.ssl.ca.pem', 'PEM CA certificate for Kafka schema history TLS.'),
  stringField('schema.history.internal.kafka.ssl.cert.pem', 'PEM client certificate for Kafka schema history TLS.'),
  stringField('schema.history.internal.kafka.ssl.key.pem', 'PEM client key for Kafka schema history TLS.'),
  booleanField('schema.history.internal.kafka.ssl.reject.unauthorized', 'Verify Kafka schema history TLS certificates.', true),
  { name: 'schema.history.internal.kafka.topic.replication.factor', type: 'int', defaultValue: 1, validator: ConfigValidators.range({ min: 1, max: 32767 }), importance: 'low', documentation: 'Replication factor used when creating the schema history topic.' },
  { name: 'schema.history.internal.kafka.recovery.poll.interval.ms', type: 'int', defaultValue: 100, validator: ConfigValidators.range({ min: 1, max: 2147483647 }), importance: 'low', documentation: 'Interval between schema history recovery reads.' },
  { name: 'schema.history.internal.kafka.recovery.attempts', type: 'int', defaultValue: 100, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Consecutive empty reads allowed while recovering schema history.' },
  { name: 'schema.history.internal.kafka.query.timeout.ms', type: 'int', defaultValue: 3000, validator: ConfigValidators.range({ min: 1, max: 2147483647 }), importance: 'low', documentation: 'Timeout for Kafka schema history metadata requests.' },
  { name: 'schema.history.internal.kafka.create.timeout.ms', type: 'int', defaultValue: 30000, validator: ConfigValidators.range({ min: 1, max: 2147483647 }), importance: 'low', documentation: 'Timeout for creating the Kafka schema history topic.' },
  ...redisSchemaHistoryConfigurationFields,
  ...s3SchemaHistoryConfigurationFields,
  ...azureBlobSchemaHistoryConfigurationFields,
];

const postgresDefinition = new ConfigDefinition([
  TOPIC_PREFIX,
  ...sourceTaskRuntimeConfigurationFields,
  ...topicNamingConfigurationFields(TopicNamingStrategyClassName.schema),
  HOST,
  { name: 'database.port', type: 'int', defaultValue: 5432, validator: ConfigValidators.range({ min: 1, max: 65535 }), importance: 'high', documentation: 'Database TCP port.' },
  stringField('database.user', 'Database user name.', true),
  PASSWORD,
  stringField('database.dbname', 'Database name.', true),
  { name: 'database.application.name', type: 'string', importance: 'low', documentation: 'Application name sent to PostgreSQL.' },
  { name: 'database.sslmode', type: 'string', defaultValue: 'disable', allowedValues: ['disable', 'require', 'verify-ca', 'verify-full'], importance: 'medium', documentation: 'TLS mode used for the database connection.' },
  stringField('database.sslrootcert', 'File with the root certificates that verify the PostgreSQL server.'),
  stringField('database.sslcert', 'File with the client certificate.'),
  stringField('database.sslkey', 'File with the client private key.'),
  { name: 'database.sslpassword', type: 'password', sensitive: true, importance: 'medium', documentation: 'Password of the client private key.' },
  { name: 'slot.name', type: 'string', defaultValue: 'debezium', validator: ConfigValidators.nonEmptyString, importance: 'high', documentation: 'Logical replication slot name.' },
  booleanField('slot.drop.on.stop', 'Drop the logical replication slot after an orderly connector stop.', false),
  { name: 'slot.failover', type: 'boolean', defaultValue: false, importance: 'low', documentation: 'Create a failover-enabled logical replication slot.' },
  { name: 'offset.mismatch.strategy', type: 'string', defaultValue: 'trust_offset', allowedValues: ['no_validation', 'trust_offset', 'trust_slot', 'trust_greater_lsn'], importance: 'medium', documentation: 'Choose how the stored source offset is reconciled with the PostgreSQL replication slot position.' },
  { name: 'slot.stream.params', type: 'string', importance: 'low', documentation: 'Semicolon-separated logical decoding plugin parameters in key=value form.' },
  { name: 'slot.max.retries', type: 'int', defaultValue: 6, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Maximum retries when starting a PostgreSQL replication stream.' },
  { name: 'slot.retry.delay.ms', type: 'long', defaultValue: 10000, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Delay between PostgreSQL replication stream start retries.' },
  { name: 'status.update.interval.ms', type: 'int', defaultValue: 10000, validator: ConfigValidators.range({ min: 1, max: 2_147_483_647 }), importance: 'medium', documentation: 'Interval between PostgreSQL database connection probes while streaming.' },
  { name: 'postgres.streaming.batch.size', type: 'int', defaultValue: DEFAULT_POSTGRES_STREAMING_BATCH_SIZE, validator: ConfigValidators.range({ min: 1, max: 10000 }), importance: 'medium', documentation: 'Maximum committed PostgreSQL transactions grouped into one delivery and checkpoint.' },
  { name: 'postgres.streaming.batch.interval.ms', type: 'int', defaultValue: 25, validator: ConfigValidators.range({ min: 1, max: 2_147_483_647 }), importance: 'medium', documentation: 'Maximum time to buffer committed PostgreSQL transactions.' },
  { name: 'postgres.streaming.batch.max.bytes', type: 'long', defaultValue: 16777216, validator: ConfigValidators.range({ min: 1 }), importance: 'medium', documentation: 'Maximum buffered PostgreSQL transaction bytes before delivery.' },
  { name: 'max.transaction.events', type: 'int', defaultValue: null, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Stops the connector when a PostgreSQL transaction has more row, truncate, and message events. Unlimited by default.' },
  { name: 'max.transaction.bytes', type: 'long', defaultValue: null, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Stops the connector when the events of a PostgreSQL transaction take more encoded bytes. Unlimited by default.' },
  { name: 'lsn.flush.mode', type: 'string', allowedValues: ['connector', 'manual', 'connector_and_driver'], importance: 'low', documentation: 'Select connector-managed, externally managed, or connector and driver-managed replication slot LSN flushing; defaults to connector.' },
  { name: 'flush.lsn.source', type: 'boolean', importance: 'low', documentation: 'Deprecated boolean alias for lsn.flush.mode: true selects connector and false selects manual.' },
  { name: 'lsn.flush.timeout.ms', type: 'long', defaultValue: 30000, validator: ConfigValidators.range({ min: 1, max: 2_147_483_647 }), importance: 'medium', documentation: 'Maximum time to wait for a replication LSN flush.' },
  { name: 'lsn.flush.timeout.action', type: 'string', defaultValue: 'fail', allowedValues: ['fail', 'warn', 'ignore'], importance: 'medium', documentation: 'Action to take when a replication LSN flush times out.' },
  {
    name: 'replica.identity.autoset.values',
    type: 'string',
    importance: 'medium',
    documentation: 'Set replica identity values for matching captured tables.',
    validator: (value) => {
      if (typeof value !== 'string') return undefined;
      try {
        parsePostgresReplicaIdentityOverrides(value);
        return undefined;
      } catch (error) {
        return error instanceof Error ? error.message : String(error);
      }
    },
  },
  { name: 'plugin.name', type: 'string', defaultValue: 'decoderbufs', allowedValues: ['pgoutput', 'decoderbufs'], importance: 'medium', documentation: 'Select the installed PostgreSQL logical decoding plugin.' },
  { name: 'publication.name', type: 'string', defaultValue: 'dbz_publication', validator: ConfigValidators.nonEmptyString, importance: 'high', documentation: 'Publication used for PostgreSQL logical replication.' },
  { name: 'publication.autocreate.mode', type: 'string', defaultValue: 'all_tables', allowedValues: ['disabled', 'all_tables', 'filtered', 'no_tables'], importance: 'medium', documentation: 'Select how the connector creates and synchronizes its publication.' },
  booleanField('publish.via.partition.root', 'Publish partitioned table changes through the partition root when creating a publication.', false),
  { name: 'snapshot.mode', type: 'string', defaultValue: 'initial', allowedValues: ['initial', 'initial_only', 'always', 'no_data', 'when_needed', 'configuration_based', 'custom'], importance: 'high', documentation: 'Select the initial snapshot behavior.' },
  ...snapshotterConfigurationFields,
  { name: 'snapshot.isolation.mode', type: 'string', defaultValue: 'repeatable_read', allowedValues: ['serializable', 'repeatable_read', 'read_committed', 'read_uncommitted'], importance: 'medium', documentation: 'Select the isolation level used during a snapshot.' },
  { name: 'snapshot.delay.ms', type: 'int', defaultValue: 0, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Delay before starting a snapshot.' },
  { name: 'snapshot.fetch.size', type: 'int', defaultValue: 10240, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum rows fetched in one snapshot page.' },
  { name: 'snapshot.lock.timeout.ms', type: 'long', defaultValue: 10000, validator: ConfigValidators.range({ min: 1, max: 2_147_483_647 }), importance: 'low', documentation: 'Longest wait for table locks at the start of a snapshot.' },
  { name: 'snapshot.select.statement.overrides', type: 'list', importance: 'low', documentation: 'Tables, as schema.table, whose snapshot rows come from the query in snapshot.select.statement.overrides.<schema>.<table>.' },
  { name: 'snapshot.locking.mode', type: 'string', defaultValue: 'none', allowedValues: ['none', 'shared'], importance: 'low', documentation: 'Select table locking during snapshot metadata reads.' },
  { name: 'schema.include.list', type: 'list', importance: 'high', documentation: 'Regular expressions for schemas to capture.' },
  { name: 'schema.exclude.list', type: 'list', importance: 'medium', documentation: 'Regular expressions for schemas to omit.' },
  { name: 'table.include.list', type: 'list', importance: 'medium', documentation: 'Fully qualified tables to capture.' },
  { name: 'table.exclude.list', type: 'list', importance: 'medium', documentation: 'Fully qualified tables excluded from capture.' },
  { name: 'snapshot.include.collection.list', type: 'list', importance: 'medium', documentation: 'Tables included in snapshots.' },
  { name: 'column.include.list', type: 'list', importance: 'medium', documentation: 'Fully qualified columns included in row values.' },
  { name: 'column.exclude.list', type: 'list', importance: 'medium', documentation: 'Fully qualified columns excluded from row values.' },
  stringField('message.key.columns', 'Message key columns by table, as <table-pattern>:<column>[,<column>...][;...].'),
  skippedOperationsField,
  timePrecisionModeField('adaptive'),
  maxRetriesField,
  { name: 'unavailable.value.placeholder', type: 'string', defaultValue: DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER, validator: ConfigValidators.nonEmptyString, importance: 'medium', documentation: 'Value sent for unchanged TOAST columns; a hex: prefix gives bytes.' },
  { name: 'converters', type: 'list', importance: 'medium', documentation: 'Aliases for configured relational custom converters.' },
  TOMBSTONES,
  booleanField('provide.transaction.metadata', 'Include transaction metadata in emitted events.', false),
  booleanField('include.schema.changes', 'Publish snapshot table schemas to the topic prefix.', true),
  booleanField('include.schema.comments', 'Include table and column comments in schema-change records.', false),
  booleanField('skip.messages.without.change', 'Skip updates whose selected values did not change.', false),
  { name: 'message.prefix.include.list', type: 'list', importance: 'low', documentation: 'Logical decoding message prefixes to capture.' },
  { name: 'message.prefix.exclude.list', type: 'list', importance: 'low', documentation: 'Logical decoding message prefixes excluded from capture.' },
  { name: 'signal.data.collection', type: 'list', importance: 'medium', documentation: 'PostgreSQL tables used to receive connector signals.' },
  booleanField('read.only', 'Use read-only incremental snapshot watermarks and deliver snapshot requests through connector signals.', false),
  { name: 'incremental.snapshot.chunk.size', type: 'int', defaultValue: 1024, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum rows read in one PostgreSQL incremental snapshot chunk.' },
  { name: 'incremental.snapshot.watermarking.strategy', type: 'string', defaultValue: 'insert_insert', allowedValues: ['insert_insert', 'insert_delete'], importance: 'low', documentation: 'Select whether PostgreSQL snapshot windows use inserted open and close markers or insert and delete markers.' },
  { name: 'heartbeat.interval.ms', type: 'int', defaultValue: 0, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Interval between heartbeat records.' },
  stringField('heartbeat.action.query', 'Statement run in the source database with every heartbeat.'),
  { name: 'heartbeat.topics.prefix', type: 'string', defaultValue: '__debezium-heartbeat', importance: 'low', documentation: 'Prefix used for heartbeat topics.' },
  { name: 'hstore.handling.mode', type: 'string', defaultValue: 'json', allowedValues: ['json', 'map', 'raw'], importance: 'low', documentation: 'Select the representation used for PostgreSQL HSTORE values.' },
  { name: 'binary.handling.mode', type: 'string', defaultValue: 'bytes', allowedValues: ['bytes', 'base64', 'base64-url-safe', 'hex'], importance: 'low', documentation: 'Select the representation used for binary values.' },
  { name: 'interval.handling.mode', type: 'string', defaultValue: 'numeric', allowedValues: ['numeric', 'string'], importance: 'low', documentation: 'Select the representation used for PostgreSQL intervals.' },
  { name: 'decimal.handling.mode', type: 'string', defaultValue: 'precise', allowedValues: ['precise', 'string', 'double'], importance: 'low', documentation: 'Select the representation used for PostgreSQL numeric values.' },
  { name: 'money.fraction.digits', type: 'int', defaultValue: 2, validator: ConfigValidators.range({ min: 0, max: 10 }), importance: 'low', documentation: 'Scale used for PostgreSQL MONEY values.' },
  { name: 'pgoutput.data.format', type: 'string', defaultValue: 'text', allowedValues: ['text', 'binary'], importance: 'low', documentation: 'Select the transfer format used by pgoutput.' },
  { name: 'pgoutput.origin', type: 'string', defaultValue: 'any', allowedValues: ['any', 'none'], importance: 'low', documentation: 'Select the origin filtering behavior used by pgoutput.' },
], { componentName: 'PostgreSQL source connector' });

const cockroachDbDefinition = new ConfigDefinition([
  ...sourceTaskRuntimeConfigurationFields,
  {
    ...stringField('topic.prefix', 'Topic prefix used to name emitted topics.'),
    validator: (value, values) => {
      const legacy = values['database.server.name'];
      const prefix = typeof value === 'string' && value.trim().length > 0
        ? value
        : typeof legacy === 'string' && legacy.trim().length > 0 ? legacy : null;
      if (prefix === null) return 'Either topic.prefix or database.server.name is required';
      return validateTopicNameConfig(prefix);
    },
  },
  stringField('database.server.name', 'Legacy name used as the logical server and topic prefix.'),
  stringField('database.hostname', 'CockroachDB host name.', true),
  { name: 'database.port', type: 'int', defaultValue: 26257, validator: ConfigValidators.range({ min: 1, max: 65535 }), importance: 'high', documentation: 'CockroachDB SQL port.' },
  stringField('database.user', 'CockroachDB user name.', true),
  PASSWORD,
  stringField('database.dbname', 'CockroachDB database name.', true),
  { name: 'database.sslmode', type: 'string', defaultValue: 'prefer', allowedValues: ['disable', 'allow', 'prefer', 'require', 'verify-ca', 'verify-full'], importance: 'medium', documentation: 'TLS mode used for the CockroachDB connection.' },
  { name: 'snapshot.mode', type: 'string', defaultValue: 'initial', allowedValues: ['initial', 'initial_only', 'always', 'no_data', 'never', 'when_needed', 'configuration_based', 'custom'], importance: 'high', documentation: 'Select the initial snapshot behavior, including registered custom snapshotters and configuration-based choices.' },
  ...snapshotterConfigurationFields,
  { name: 'schema.include.list', type: 'list', importance: 'medium', documentation: 'Regular expressions for schemas to capture.' },
  { name: 'schema.exclude.list', type: 'list', importance: 'medium', documentation: 'Regular expressions for schemas to omit.' },
  { name: 'table.include.list', type: 'list', importance: 'medium', documentation: 'Regular expressions for fully qualified tables to capture.' },
  { name: 'table.exclude.list', type: 'list', importance: 'medium', documentation: 'Regular expressions for fully qualified tables to omit.' },
  { name: 'column.include.list', type: 'list', importance: 'medium', documentation: 'Regular expressions for fully qualified columns to include in row values.' },
  { name: 'column.exclude.list', type: 'list', importance: 'medium', documentation: 'Regular expressions for fully qualified columns to omit from row values.' },
  { name: 'cockroachdb.changefeed.sink.type', type: 'string', defaultValue: 'kafka', allowedValues: ['kafka', 'sinkless'], importance: 'high', documentation: 'Choose a Kafka sink or a sinkless SQL changefeed.' },
  {
    name: 'cockroachdb.changefeed.sink.uri',
    type: 'string',
    importance: 'high',
    documentation: 'Kafka sink URI used by CockroachDB when Kafka changefeed mode is selected.',
    validator: (value, values) => values['cockroachdb.changefeed.sink.type'] === 'sinkless' ||
      (typeof value === 'string' && value.trim().length > 0) ? undefined : 'Required for Kafka changefeed mode',
  },
  { name: 'cockroachdb.changefeed.sink.topic.prefix', type: 'string', importance: 'medium', documentation: 'Prefix for the intermediate Kafka table topics.' },
  { name: 'cockroachdb.changefeed.max.tables.per.changefeed', type: 'int', defaultValue: 0, validator: ConfigValidators.range({ min: 0 }), importance: 'medium', documentation: 'Split captured tables into changefeed jobs with this maximum table count; zero keeps one job for all tables.' },
  { name: 'cockroachdb.changefeed.cursor', type: 'string', defaultValue: 'now', validator: ConfigValidators.nonEmptyString, importance: 'high', documentation: 'Cursor position used on the first run; saved offsets take precedence on restart.' },
  { name: 'cockroachdb.changefeed.resolved.interval', type: 'string', defaultValue: '10s', validator: (value) => typeof value === 'string' && /^\d+(?:ms|s|m|h)$/.test(value) ? undefined : 'Use a duration such as 10s or 1m.', importance: 'low', documentation: 'Interval for resolved timestamps emitted by the changefeed.' },
  booleanField('cockroachdb.changefeed.include.updated', 'Include the changefeed update timestamp in each event.', false),
  booleanField('cockroachdb.changefeed.include.diff', 'Include previous values for changed columns when available.', false),
  { name: 'cockroachdb.changefeed.enriched.properties', type: 'string', defaultValue: 'source', importance: 'low', documentation: 'Additional enriched properties requested from CockroachDB.' },
  booleanField('tombstones.on.delete', 'Emit a tombstone after each delete event.', true),
  { name: 'cockroachdb.changefeed.sink.options', type: 'string', importance: 'low', documentation: 'Additional comma-separated key=value options passed to the CockroachDB changefeed.' },
  { name: 'cockroachdb.changefeed.kafka.sink.config', type: 'string', importance: 'low', documentation: 'JSON configuration for batching and flushing writes to the Kafka changefeed sink.', validator: (value) => {
    if (typeof value !== 'string' || value.trim().length === 0) return undefined;
    try { JSON.parse(value); return undefined; } catch { return 'Must be a valid JSON document'; }
  } },
  stringField('cockroachdb.changefeed.sink.tls.ca.cert.file', 'PEM CA certificate file for the changefeed Kafka sink and consumer.'),
  stringField('cockroachdb.changefeed.sink.tls.client.cert.file', 'PEM client certificate file for the changefeed Kafka sink and consumer.'),
  stringField('cockroachdb.changefeed.sink.tls.client.key.file', 'PEM client key file for the changefeed Kafka sink and consumer.'),
  { name: 'cockroachdb.changefeed.kafka.bootstrap.servers', type: 'string', importance: 'high', documentation: 'Bootstrap servers for the connector Kafka consumer.' },
  { name: 'cockroachdb.changefeed.kafka.consumer.group.prefix', type: 'string', defaultValue: 'cockroachdb-connector', validator: ConfigValidators.nonEmptyString, importance: 'medium', documentation: 'Consumer group ID for the intermediate changefeed topics.' },
  { name: 'cockroachdb.changefeed.kafka.auto.offset.reset', type: 'string', defaultValue: 'earliest', allowedValues: ['earliest', 'latest'], importance: 'low', documentation: 'Starting position when a Kafka topic has no stored connector offset.' },
  booleanField('cockroachdb.changefeed.kafka.consumer.offset.commit.enabled', 'Commit consumed positions to the Kafka group for lag monitoring.', false),
  { name: 'heartbeat.interval.ms', type: 'long', defaultValue: 0, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Interval for heartbeat records that persist resolved timestamps.' },
  { name: 'connection.timeout.ms', type: 'long', defaultValue: 30000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Timeout for opening a CockroachDB SQL connection.' },
], { componentName: 'CockroachDB source connector' });

const sqliteDefinition = new ConfigDefinition([
  TOPIC_PREFIX,
  sourceTaskMaxTasksConfigurationField,
  sourceTaskBatchConfigurationField,
  ...topicNamingConfigurationFields(TopicNamingStrategyClassName.schema),
  stringField('database.file.path', 'Path to the SQLite database file.', true),
  { name: 'capture.id', type: 'string', importance: 'medium', documentation: 'Distinguishes independent captures with the same topic prefix.' },
  booleanField('adopt.legacy.log', 'Adopt the shared log when resuming an older SQLite capture.', false),
  { name: 'snapshot.mode', type: 'string', defaultValue: 'initial', allowedValues: ['initial', 'initial_only', 'always', 'no_data'], importance: 'high', documentation: 'Select whether SQLite rows are snapshotted before streaming.' },
  { name: 'schema.change.mode', type: 'string', defaultValue: 'snapshot', allowedValues: ['fail', 'snapshot'], importance: 'high', documentation: 'Select how changed SQLite tables are reconciled.' },
  { name: 'cdc.log.batch.size', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum change-log rows read in one streaming poll.' },
  { name: 'log.compaction.threshold', type: 'int', defaultValue: 10000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Number of committed change-log rows retained before compaction.' },
  { name: 'poll.interval.ms', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 0, max: 2147483647 }), importance: 'low', documentation: 'Delay between SQLite change-log polls.' },
  { name: 'table.include.list', type: 'list', importance: 'medium', documentation: 'Table names to capture, matched as anchored regular expressions.' },
  { name: 'table.exclude.list', type: 'list', importance: 'medium', documentation: 'Table names excluded from capture, matched as anchored regular expressions.' },
  { name: 'column.include.list', type: 'list', importance: 'medium', documentation: 'Fully qualified table.column names to include in row values.' },
  { name: 'column.exclude.list', type: 'list', importance: 'medium', documentation: 'Fully qualified table.column names excluded from row values.' },
  TOMBSTONES,
  { name: 'event.converting.failure.handling.mode', type: 'string', defaultValue: 'warn', allowedValues: ['fail', 'warn', 'skip'], importance: 'medium', documentation: 'Select how SQLite affinity conversion failures are handled.' },
  booleanField('nonnull.affinity.mismatch.fallback', 'Substitute a typed value when a non-nullable SQLite value does not match its affinity.', false),
], { componentName: 'SQLite source connector' });

const binlogDefinition = new ConfigDefinition([
  TOPIC_PREFIX,
  ...sourceTaskRuntimeConfigurationFields,
  ...topicNamingConfigurationFields(TopicNamingStrategyClassName.default),
  HOST,
  { name: 'database.port', type: 'int', defaultValue: 3306, importance: 'high', documentation: 'Database TCP port.' },
  stringField('database.user', 'Database user name.'),
  PASSWORD,
  {
    name: 'database.server.id', type: 'long', required: true, importance: 'high',
    validator: ConfigValidators.range({ min: 1, max: 4_294_967_295 }),
    documentation: 'Unique replication client identifier.',
  },
  { name: 'database.ssl.mode', type: 'string', defaultValue: 'preferred', allowedValues: ['disabled', 'preferred', 'required', 'verify_ca', 'verify_identity'], importance: 'medium', documentation: 'TLS mode used for the database connection.' },
  stringField('database.sslrootcert', 'Path to the PEM certificate authority file that verifies the server.'),
  stringField('database.sslcert', 'Path to the PEM client certificate.'),
  stringField('database.sslkey', 'Path to the PEM client key.'),
  { name: 'database.sslpassword', type: 'password', sensitive: true, importance: 'medium', documentation: 'Password of the client key.' },
  { name: 'connect.timeout.ms', type: 'int', defaultValue: 30000, validator: ConfigValidators.range({ min: 0 }), importance: 'medium', documentation: 'Longest wait for a database connection.' },
  maxRetriesField,
  { name: 'snapshot.mode', type: 'string', defaultValue: 'initial', allowedValues: ['initial', 'initial_only', 'always', 'no_data', 'never', 'when_needed', 'recovery', 'configuration_based', 'custom'], importance: 'high', documentation: 'Select the initial snapshot behavior.' },
  ...snapshotterConfigurationFields,
  { name: 'snapshot.fetch.size', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Snapshot rows handed over in one batch.' },
  { name: 'snapshot.locking.mode', type: 'string', defaultValue: 'minimal', allowedValues: ['minimal', 'extended', 'none'], importance: 'low', documentation: 'How long a snapshot holds the global read lock: until it has its position, until it is complete, or never.' },
  { name: 'snapshot.lock.timeout.ms', type: 'long', defaultValue: 10000, validator: ConfigValidators.range({ min: 1, max: 2_147_483_647 }), importance: 'low', documentation: 'Longest wait for the global read lock at the start of a snapshot.' },
  { name: 'snapshot.include.collection.list', type: 'list', importance: 'medium', documentation: 'Tables included in snapshots.' },
  { name: 'snapshot.select.statement.overrides', type: 'list', importance: 'low', documentation: 'Tables, as database.table, whose snapshot rows come from the query in snapshot.select.statement.overrides.<database>.<table>.' },
  { name: 'schema.history.internal.file.filename', type: 'string', importance: 'medium', documentation: 'Path to the JSON Lines file used to persist MySQL or MariaDB schema history.' },
  booleanField('schema.history.internal.store.only.captured.tables.ddl', 'Store schema history for tables selected by the capture filters.', false),
  booleanField('schema.history.internal.store.only.captured.databases.ddl', 'Store schema history for databases selected by the database filters.', false),
  { name: 'schema.history.internal.kafka.topic', type: 'string', importance: 'high', documentation: 'Kafka topic used to persist MySQL or MariaDB schema history.' },
  { name: 'schema.history.internal.kafka.bootstrap.servers', type: 'list', importance: 'high', documentation: 'Kafka bootstrap brokers for schema history.' },
  { name: 'schema.history.internal.kafka.security.protocol', type: 'string', defaultValue: 'PLAINTEXT', allowedValues: ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'], importance: 'medium', documentation: 'Kafka security protocol used by schema history clients.' },
  { name: 'schema.history.internal.kafka.sasl.mechanism', type: 'string', allowedValues: ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'], importance: 'medium', documentation: 'SASL mechanism used by Kafka schema history clients.' },
  stringField('schema.history.internal.kafka.sasl.username', 'SASL username for Kafka schema history clients.'),
  {
    name: 'schema.history.internal.kafka.sasl.password',
    type: 'password',
    sensitive: true,
    importance: 'medium',
    documentation: 'SASL password for Kafka schema history clients.',
  },
  stringField('schema.history.internal.kafka.ssl.ca.pem', 'PEM CA certificate for Kafka schema history TLS.'),
  stringField('schema.history.internal.kafka.ssl.cert.pem', 'PEM client certificate for Kafka schema history TLS.'),
  stringField('schema.history.internal.kafka.ssl.key.pem', 'PEM client key for Kafka schema history TLS.'),
  booleanField('schema.history.internal.kafka.ssl.reject.unauthorized', 'Verify Kafka schema history TLS certificates.', true),
  { name: 'schema.history.internal.kafka.topic.replication.factor', type: 'int', defaultValue: 1, validator: ConfigValidators.range({ min: 1, max: 32767 }), importance: 'low', documentation: 'Replication factor used when creating the schema history topic.' },
  { name: 'schema.history.internal.kafka.recovery.poll.interval.ms', type: 'int', defaultValue: 100, validator: ConfigValidators.range({ min: 1, max: 2147483647 }), importance: 'low', documentation: 'Interval between schema history recovery reads.' },
  { name: 'schema.history.internal.kafka.recovery.attempts', type: 'int', defaultValue: 100, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Consecutive empty reads allowed while recovering schema history.' },
  { name: 'schema.history.internal.kafka.query.timeout.ms', type: 'int', defaultValue: 3000, validator: ConfigValidators.range({ min: 1, max: 2147483647 }), importance: 'low', documentation: 'Timeout for Kafka schema history metadata requests.' },
  { name: 'schema.history.internal.kafka.create.timeout.ms', type: 'int', defaultValue: 30000, validator: ConfigValidators.range({ min: 1, max: 2147483647 }), importance: 'low', documentation: 'Timeout for creating the Kafka schema history topic.' },
  ...redisSchemaHistoryConfigurationFields,
  ...s3SchemaHistoryConfigurationFields,
  ...azureBlobSchemaHistoryConfigurationFields,
  booleanField('gtid.ignore.on.recovery', 'Resume from the saved binlog file and position during recovery.', false),
  booleanField('binlog.metadata.based.schema', 'Reconstruct streaming table schemas from FULL binlog TABLE_MAP metadata.', false),
  { name: 'message.key.columns', type: 'string', importance: 'low', documentation: 'Semicolon-separated table patterns and comma-separated columns used as message keys.' },
  { name: 'converters', type: 'list', importance: 'medium', documentation: 'Aliases for configured relational custom converters.' },
  { name: 'database.include.list', type: 'list', importance: 'medium', documentation: 'Database names to capture.' },
  { name: 'database.exclude.list', type: 'list', importance: 'medium', documentation: 'Database names excluded from capture.' },
  { name: 'table.include.list', type: 'list', importance: 'medium', documentation: 'Fully qualified table names to capture.' },
  { name: 'table.exclude.list', type: 'list', importance: 'medium', documentation: 'Fully qualified table names excluded from capture.' },
  { name: 'column.include.list', type: 'list', importance: 'medium', documentation: 'Fully qualified columns included in row values.' },
  { name: 'column.exclude.list', type: 'list', importance: 'medium', documentation: 'Fully qualified columns excluded from row values.' },
  skippedOperationsField,
  timePrecisionModeField('adaptive_time_microseconds'),
  { name: 'decimal.handling.mode', type: 'string', defaultValue: 'precise', allowedValues: ['precise', 'string', 'double'], importance: 'medium', documentation: 'Representation of DECIMAL and NUMERIC values.' },
  { name: 'bigint.unsigned.handling.mode', type: 'string', defaultValue: 'precise', allowedValues: ['precise', 'long'], importance: 'medium', documentation: 'Representation of BIGINT UNSIGNED values: precise keeps all of them, long only those up to 9223372036854775807.' },
  { name: 'binary.handling.mode', type: 'string', defaultValue: 'bytes', allowedValues: ['bytes', 'base64', 'base64-url-safe', 'hex'], importance: 'low', documentation: 'Representation of binary values.' },
  { name: 'heartbeat.interval.ms', type: 'int', defaultValue: 0, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Interval between heartbeat records.' },
  stringField('heartbeat.action.query', 'Statement run in the source database with every heartbeat.'),
  { name: 'max.queue.size', type: 'int', defaultValue: 8192, validator: ConfigValidators.range({ min: 1 }), importance: 'medium', documentation: 'Records that may wait for delivery before the connector stops reading.' },
  booleanField('include.schema.changes', 'Publish database schema changes to the topic prefix.', true),
  booleanField('include.schema.comments', 'Include table and column comments in schema-change records.', false),
  TOMBSTONES,
  booleanField('provide.transaction.metadata', 'Include transaction metadata in emitted events.', false),
  { name: 'max.transaction.events', type: 'int', validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Fail on transactions with more row changes; unlimited by default.' },
  { name: 'signal.data.collection', type: 'list', importance: 'medium', documentation: 'Database tables used to receive MySQL and MariaDB connector signals.' },
  { name: 'incremental.snapshot.chunk.size', type: 'int', defaultValue: 1024, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum rows read in one MySQL or MariaDB incremental snapshot chunk.' },
  { name: 'incremental.snapshot.watermarking.strategy', type: 'string', defaultValue: 'insert_insert', allowedValues: ['insert_insert', 'insert_delete'], importance: 'low', documentation: 'Select whether incremental snapshot windows use inserted open and close markers or insert and delete markers.' },
], { componentName: 'MySQL or MariaDB source connector' });

const mongoDefinition = new ConfigDefinition([
  TOPIC_PREFIX,
  ...sourceTaskRuntimeConfigurationFields,
  ...topicNamingConfigurationFields(TopicNamingStrategyClassName.default),
  stringField('mongodb.connection.string', 'MongoDB connection URI.', true),
  maxRetriesField,
  { name: 'mongodb.authentication.class', type: 'class', defaultValue: MongoDbAuthProviderClassName.default, importance: 'medium', documentation: 'Registered authentication provider used to configure MongoDB client credentials.' },
  stringField('mongodb.user', 'MongoDB user name for connector authentication.'),
  { name: 'mongodb.password', type: 'password', sensitive: true, importance: 'high', documentation: 'MongoDB password for connector authentication.' },
  { name: 'mongodb.authsource', type: 'string', defaultValue: 'admin', importance: 'medium', documentation: 'Authentication database for mongodb.user and mongodb.password.' },
  { name: 'mongodb.connect.timeout.ms', type: 'int', defaultValue: 10000, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Connection timeout in milliseconds.' },
  { name: 'mongodb.heartbeat.frequency.ms', type: 'int', defaultValue: 10000, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Interval between MongoDB server heartbeat checks.' },
  { name: 'mongodb.server.selection.timeout.ms', type: 'int', defaultValue: 30000, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Maximum time to wait for a suitable MongoDB server.' },
  { name: 'mongodb.socket.timeout.ms', type: 'int', defaultValue: 0, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Socket read timeout in milliseconds; zero disables the timeout.' },
  { name: 'mongodb.poll.interval.ms', type: 'long', defaultValue: 30000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Replica membership poll interval in milliseconds.' },
  booleanField('mongodb.ssl.enabled', 'Enable TLS for MongoDB connections.', false),
  booleanField('mongodb.ssl.invalid.hostname.allowed', 'Allow TLS connections whose hostname does not match the certificate.', false),
  stringField('mongodb.ssl.keystore', 'Path to a JKS or PKCS12 client certificate store.'),
  { name: 'mongodb.ssl.keystore.password', type: 'password', sensitive: true, importance: 'medium', documentation: 'Password for the MongoDB client certificate store.' },
  { name: 'mongodb.ssl.keystore.type', type: 'string', defaultValue: 'PKCS12', allowedValues: ['JKS', 'PKCS12', 'PKCS#12', 'P12', 'PFX'], importance: 'low', documentation: 'Format of the MongoDB client certificate store.' },
  stringField('mongodb.ssl.truststore', 'Path to a JKS or PKCS12 store containing trusted MongoDB server certificates.'),
  { name: 'mongodb.ssl.truststore.password', type: 'password', sensitive: true, importance: 'medium', documentation: 'Password for the MongoDB server trust store.' },
  { name: 'mongodb.ssl.truststore.type', type: 'string', defaultValue: 'PKCS12', allowedValues: ['JKS', 'PKCS12', 'PKCS#12', 'P12', 'PFX'], importance: 'low', documentation: 'Format of the MongoDB server trust store.' },
  { name: 'filters.match.mode', type: 'string', defaultValue: 'regex', validator: (value) =>
    typeof value === 'string' && ['regex', 'literal'].includes(value.trim().toLowerCase())
      ? undefined
      : 'Must be regex or literal', importance: 'medium', documentation: 'Choose regular expression or literal matching for database and collection filters.' },
  { name: 'database.include.list', type: 'list', validator: validateMongoFilterList, importance: 'medium', documentation: 'Database names to capture.' },
  { name: 'database.exclude.list', type: 'list', validator: validateMongoFilterList, importance: 'medium', documentation: 'Database names excluded from capture.' },
  { name: 'collection.include.list', type: 'list', validator: validateMongoFilterList, importance: 'medium', documentation: 'Fully qualified collections to capture.' },
  { name: 'collection.exclude.list', type: 'list', validator: validateMongoFilterList, importance: 'medium', documentation: 'Fully qualified collections excluded from capture.' },
  {
    name: 'field.exclude.list',
    type: 'string',
    importance: 'medium',
    documentation: 'Comma-separated fully qualified field paths removed from MongoDB event values.',
    validator: (value) => {
      if (typeof value !== 'string') return undefined;
      try { MongoFieldSelector.create(value); return undefined; }
      catch (error) { return error instanceof Error ? error.message : String(error); }
    },
  },
  {
    name: 'field.renames',
    type: 'string',
    importance: 'medium',
    documentation: 'Comma-separated fully qualified MongoDB field paths mapped to replacement names.',
    validator: (value) => {
      if (typeof value !== 'string') return undefined;
      try { MongoFieldSelector.create(undefined, value); return undefined; }
      catch (error) { return error instanceof Error ? error.message : String(error); }
    },
  },
  { name: 'capture.scope', type: 'string', defaultValue: 'deployment', allowedValues: ['deployment', 'database', 'collection'], importance: 'medium', documentation: 'Restrict MongoDB change streams and snapshots to a deployment, database, or collection.' },
  stringField('capture.target', 'Database name or database.collection target used by capture.scope.'),
  { name: 'capture.mode', type: 'string', defaultValue: 'change_streams_update_full', allowedValues: ['change_streams', 'change_streams_update_full', 'change_streams_with_pre_image', 'change_streams_update_full_with_pre_image'], importance: 'medium', documentation: 'Legacy combination of MongoDB pre-image and post-image capture settings.' },
  { name: 'capture.mode.full.update.type', type: 'string', defaultValue: 'lookup', allowedValues: ['lookup', 'post_image', 'post_image_required'], importance: 'low', documentation: 'Legacy method used to retrieve full update documents.' },
  { name: 'capture.mode.post.image', type: 'string', defaultValue: 'lookup', allowedValues: ['off', 'lookup', 'post_image', 'post_image_required'], importance: 'medium', documentation: 'Select how MongoDB after-images are retrieved.' },
  { name: 'capture.mode.pre.image', type: 'string', defaultValue: 'off', allowedValues: ['off', 'when_available', 'required'], importance: 'medium', documentation: 'Select how MongoDB before-images are retrieved.' },
  { name: 'snapshot.mode', type: 'string', defaultValue: 'initial', allowedValues: ['initial', 'initial_only', 'no_data', 'never', 'always', 'when_needed', 'configuration_based', 'custom'], importance: 'high', documentation: 'Select the initial snapshot behavior.' },
  { name: 'capture.start.op.time', type: 'long', defaultValue: -1, importance: 'low', documentation: 'Packed BSON timestamp used to start streaming when no saved position exists.' },
  ...snapshotterConfigurationFields,
  { name: 'snapshot.fetch.size', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum documents fetched in one snapshot page.' },
  { name: 'snapshot.collection.filter.overrides', type: 'string', importance: 'medium', documentation: 'Comma-separated database.collection names with a snapshot query supplied by a matching override property.' },
  stringField('signal.data.collection', 'MongoDB collection used to receive connector signals in <database>.<collection> form.'),
  { name: 'incremental.snapshot.chunk.size', type: 'int', defaultValue: 1024, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum documents read in one MongoDB incremental snapshot chunk.' },
  { name: 'incremental.snapshot.watermarking.strategy', type: 'string', defaultValue: 'insert_insert', allowedValues: ['insert_insert', 'insert_delete'], importance: 'low', documentation: 'Select whether MongoDB snapshot windows use inserted open and close markers or insert and delete markers.' },
  { name: 'max.await.time.ms', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum time to wait for a change-stream event.' },
  { name: 'cursor.max.await.time.ms', type: 'int', defaultValue: 0, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Maximum time for a MongoDB change-stream cursor getMore operation; zero disables the limit.' },
  {
    name: 'cursor.pipeline',
    type: 'string',
    importance: 'low',
    documentation: 'MongoDB aggregation stages applied to change events as part of the change stream.',
    validator: (value) => {
      if (typeof value !== 'string') return undefined;
      try { parseMongoCursorPipeline(value); return undefined; }
      catch (error) { return `Change stream pipeline JSON is invalid: ${error instanceof Error ? error.message : String(error)}`; }
    },
  },
  { name: 'cursor.pipeline.order', type: 'string', defaultValue: 'internal_first', validator: (value) =>
    typeof value === 'string' && ['internal_first', 'user_first', 'user_only'].includes(value.trim().toLowerCase())
      ? undefined
      : 'Must be internal_first, user_first, or user_only', importance: 'medium', documentation: 'Choose whether user pipeline stages run before, after, or replace the connector stages.' },
  { name: 'cursor.oversize.handling.mode', type: 'string', defaultValue: 'fail', validator: (value) =>
    typeof value === 'string' && ['fail', 'skip', 'split'].includes(value.trim().toLowerCase())
      ? undefined
      : 'Must be fail, skip, or split', importance: 'low', documentation: 'Choose how change events larger than MongoDB BSON limits are handled.' },
  {
    name: 'cursor.oversize.skip.threshold',
    type: 'int',
    defaultValue: 0,
    validator: (value, values) => values['cursor.oversize.handling.mode'] === 'skip' &&
      typeof value === 'number' && value <= 0 ? 'Must be positive when cursor.oversize.handling.mode is skip' : undefined,
    importance: 'low',
    documentation: 'Maximum BSON size in bytes for full documents when skip mode is selected.',
  },
  {
    name: 'skipped.operations',
    type: 'list',
    defaultValue: ['t'],
    validator: (value) => {
      if (!Array.isArray(value)) return undefined;
      const allowed = new Set(['none', 'r', 'c', 'u', 'd', 't']);
      if (value.some((operation) => !allowed.has(operation))) return 'Use r, c, u, d, t, or none';
      if (value.includes('none') && value.length > 1) return 'none cannot be specified with other skipped operation types';
      return undefined;
    },
    importance: 'low',
    documentation: 'Change operation codes to skip while streaming; the default skips truncate operations.',
  },
  { name: 'full.document.before.change', type: 'string', defaultValue: 'off', allowedValues: ['off', 'whenAvailable', 'required'], importance: 'medium', documentation: 'Select how pre-update document images are captured.' },
  { name: 'json.serialization.mode', type: 'string', defaultValue: 'legacy', allowedValues: ['legacy', 'strict', 'extended', 'relaxed'], importance: 'medium', documentation: 'Select the Extended JSON representation used in MongoDB event payloads.' },
  { name: 'mongodb.json.serialization.mode', type: 'string', defaultValue: 'legacy', allowedValues: ['legacy', 'canonical', 'relaxed'], importance: 'low', documentation: 'Select the JSON representation used for MongoDB values.' },
  TOMBSTONES,
], { componentName: 'MongoDB source connector' });

const oracleHostField: ConfigFieldDefinition = {
  ...HOST,
  required: false,
  requiredWhen: (values) => typeof values['database.url'] !== 'string' || values['database.url'].trim().length === 0,
};

const oracleUrlField: ConfigFieldDefinition = {
  name: 'database.url',
  type: 'string',
  importance: 'high',
  documentation: 'Oracle JDBC URL, TNS alias, Easy Connect string, or Oracle Net connect descriptor.',
  validator: (value) => {
    if (ConfigValidators.nonEmptyString(value) !== undefined) return 'Must be a non-empty Oracle connection string';
    try {
      oracleConnectStringFromDatabaseUrl(value as string);
      return undefined;
    } catch (error) {
      return errorMessage(error);
    }
  },
};

const oracleDefinition = new ConfigDefinition([
  TOPIC_PREFIX,
  ...sourceTaskRuntimeConfigurationFields,
  ...topicNamingConfigurationFields(TopicNamingStrategyClassName.schema),
  oracleHostField,
  oracleUrlField,
  { name: 'database.connection.adapter', type: 'string', defaultValue: 'LogMiner', allowedValues: ['LogMiner', 'OLR'], importance: 'high', documentation: 'Select LogMiner or OpenLogReplicator for Oracle change streaming.' },
  { name: 'openlogreplicator.source', type: 'string', requiredWhen: (values) => values['database.connection.adapter'] === 'OLR', importance: 'medium', documentation: 'Configured logical source name in OpenLogReplicator.' },
  { name: 'openlogreplicator.host', type: 'string', requiredWhen: (values) => values['database.connection.adapter'] === 'OLR', importance: 'medium', documentation: 'Hostname of the OpenLogReplicator network service.' },
  { name: 'openlogreplicator.port', type: 'int', requiredWhen: (values) => values['database.connection.adapter'] === 'OLR', validator: ConfigValidators.range({ min: 1, max: 65535 }), importance: 'medium', documentation: 'Port of the OpenLogReplicator network service.' },
  { name: 'database.port', type: 'int', defaultValue: 1528, importance: 'high', documentation: 'Database listener port.' },
  { name: 'query.fetch.size', type: 'int', defaultValue: 10000, validator: ConfigValidators.range({ min: 0 }), importance: 'medium', documentation: 'Maximum rows buffered by each Oracle query; 0 uses the driver default.' },
  { name: 'database.query.timeout.ms', type: 'int', defaultValue: 600000, validator: ConfigValidators.range({ min: 0, max: 2_147_483_647 }), importance: 'low', documentation: 'Maximum execution time for each Oracle database operation in milliseconds; 0 disables the timeout.' },
  USER,
  PASSWORD,
  stringField('database.dbname', 'Database service name.', true),
  stringField('database.pdb.name', 'Pluggable database service name.'),
  booleanField('database.external.auth', 'Use external database authentication.', false),
  stringField('database.config.dir', 'Oracle client configuration directory.'),
  stringField('database.wallet.location', 'Oracle wallet location.'),
  { name: 'database.wallet.password', type: 'password', importance: 'medium', sensitive: true, documentation: 'Oracle wallet password.' },
  stringField('database.connection.class', 'Oracle connection class name.'),
  { name: 'database.privilege', type: 'string', allowedValues: ['SYSDBA', 'SYSOPER', 'SYSASM', 'SYSBACKUP', 'SYSDG', 'SYSKM', 'SYSRAC'], importance: 'medium', documentation: 'Database privilege used to connect.' },
  { name: 'snapshot.mode', type: 'string', defaultValue: 'initial', allowedValues: ['initial', 'initial_only', 'always', 'no_data', 'recovery', 'when_needed', 'configuration_based', 'custom'], importance: 'high', documentation: 'Select the initial snapshot behavior.' },
  ...snapshotterConfigurationFields,
  ...schemaHistoryBackendConfigurationFields,
  { name: 'snapshot.fetch.size', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum rows fetched in one snapshot page.' },
  { name: 'converters', type: 'list', importance: 'medium', documentation: 'Aliases for configured relational custom converters.' },
  { name: 'schema.include.list', type: 'list', importance: 'medium', documentation: 'Schema names to capture.' },
  { name: 'schema.exclude.list', type: 'list', importance: 'medium', documentation: 'Schema names excluded from capture.' },
  { name: 'table.include.list', type: 'list', importance: 'medium', documentation: 'Fully qualified table names to capture.' },
  { name: 'table.exclude.list', type: 'list', importance: 'medium', documentation: 'Fully qualified table names excluded from capture.' },
  TOMBSTONES,
  booleanField('provide.transaction.metadata', 'Include transaction metadata in emitted events.', false),
  booleanField('include.schema.changes', 'Publish snapshot table schemas to the topic prefix.', true),
  booleanField('include.schema.comments', 'Include table and column comments in schema-change records.', false),
  { name: 'interval.handling.mode', type: 'string', defaultValue: 'numeric', allowedValues: ['numeric', 'string'], importance: 'low', documentation: 'Select the representation used for Oracle intervals.' },
  { name: 'decimal.handling.mode', type: 'string', defaultValue: 'precise', allowedValues: ['precise', 'string', 'double'], importance: 'medium', documentation: 'Select the representation used for Oracle numeric values.' },
  { name: 'log.mining.poll.interval.ms', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Delay between LogMiner polling iterations.' },
  { name: 'max.transaction.events', type: 'int', validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Fail on transactions with more row changes; unlimited by default.' },
  { name: 'signal.data.collection', type: 'list', importance: 'medium', documentation: 'Oracle table used to receive connector signals.' },
  { name: 'incremental.snapshot.chunk.size', type: 'int', defaultValue: 1024, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum rows read in one Oracle incremental snapshot chunk.' },
  { name: 'incremental.snapshot.watermarking.strategy', type: 'string', defaultValue: 'insert_insert', allowedValues: ['insert_insert', 'insert_delete'], importance: 'low', documentation: 'Select whether snapshot windows use inserted open and close markers or insert and delete markers.' },
], { componentName: 'Oracle source connector' });

const sqlServerDefinition = new ConfigDefinition([
  TOPIC_PREFIX,
  ...sourceTaskRuntimeConfigurationFields,
  ...topicNamingConfigurationFields(TopicNamingStrategyClassName.schema),
  HOST,
  { name: 'database.port', type: 'int', defaultValue: 1433, importance: 'high', documentation: 'Database TCP port.' },
  USER,
  PASSWORD,
  { name: 'database.names', type: 'list', importance: 'high', documentation: 'Database to capture, as named by Debezium. Run one connector for each database.' },
  stringField('database.dbname', 'Database to capture; the same as database.names with one name.'),
  booleanField('database.encrypt', 'Encrypt the database connection.', true),
  booleanField('database.trust.server.certificate', 'Trust the server certificate presented by the database.', false),
  { name: 'snapshot.mode', type: 'string', defaultValue: 'initial', allowedValues: ['initial', 'initial_only', 'no_data', 'always', 'never', 'recovery', 'when_needed', 'when_needed_no_data', 'configuration_based', 'custom'], importance: 'high', documentation: 'Select the initial snapshot behavior.' },
  ...snapshotterConfigurationFields,
  ...schemaHistoryBackendConfigurationFields,
  { name: 'snapshot.isolation.mode', type: 'string', defaultValue: 'repeatable_read', allowedValues: ['snapshot', 'repeatable_read', 'read_committed', 'read_uncommitted', 'exclusive'], importance: 'medium', documentation: 'Select the isolation level used during a snapshot.' },
  { name: 'snapshot.fetch.size', type: 'int', defaultValue: 1000, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum rows fetched in one snapshot page.' },
  { name: 'data.query.mode', type: 'string', defaultValue: 'direct', allowedValues: ['direct', 'function'], importance: 'low', documentation: 'Select whether CDC changes are read directly from change tables or through CDC functions.' },
  { name: 'streaming.fetch.size', type: 'int', defaultValue: 0, validator: ConfigValidators.range({ min: 0 }), importance: 'low', documentation: 'Maximum changes fetched per table page while streaming; 0 reads the full table range.' },
  { name: 'converters', type: 'list', importance: 'medium', documentation: 'Aliases for configured relational custom converters.' },
  { name: 'table.include.list', type: 'list', importance: 'medium', documentation: 'Fully qualified table names to capture.' },
  { name: 'table.exclude.list', type: 'list', importance: 'medium', documentation: 'Fully qualified table names excluded from capture.' },
  { name: 'signal.data.collection', type: 'list', importance: 'medium', documentation: 'SQL Server table used to receive connector signals.' },
  { name: 'incremental.snapshot.chunk.size', type: 'int', defaultValue: 1024, validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Maximum rows read in one incremental snapshot chunk.' },
  { name: 'incremental.snapshot.watermarking.strategy', type: 'string', defaultValue: 'insert_insert', allowedValues: ['insert_insert', 'insert_delete'], importance: 'low', documentation: 'Select whether snapshot windows use inserted open and close markers or insert and delete markers.' },
  booleanField('incremental.snapshot.option.recompile', 'Add OPTION(RECOMPILE) to incremental snapshot queries.', false),
  { name: 'max.transaction.events', type: 'int', validator: ConfigValidators.range({ min: 1 }), importance: 'low', documentation: 'Largest transaction, in row changes, whose transaction metadata can be written.' },
  maxRetriesField,
  TOMBSTONES,
  booleanField('provide.transaction.metadata', 'Include transaction metadata in emitted events.', false),
  booleanField('include.schema.changes', 'Publish snapshot table schemas to the topic prefix.', true),
  booleanField('include.schema.comments', 'Include table and column comments in schema-change records.', false),
], { componentName: 'SQL Server source connector' });

export interface BuiltInConnectorRegistryOptions {
  readonly jdbc?: JdbcSinkConnectorConstructionOptions;
  readonly mongodbSink?: MongoDbSinkConnectorOptions;
  readonly snapshotterRegistry?: SnapshotterRegistry;
  readonly customConverterFactoryRegistry?: CustomConverterFactoryRegistry;
  readonly topicNamingStrategyRegistry?: TopicNamingStrategyRegistry;
  readonly mongoAuthProviderRegistry?: MongoDbAuthProviderRegistry;
}

/** Creates registry entries that accept Debezium-style flat connector properties. */
export function createBuiltInConnectorRegistry(options: BuiltInConnectorRegistryOptions = {}): ConnectorRegistry {
  const snapshotters = options.snapshotterRegistry ?? createBuiltInSnapshotterRegistry();
  const topicNamingStrategies = options.topicNamingStrategyRegistry ?? createBuiltInTopicNamingStrategyRegistry();
  const mongoAuthProviders = options.mongoAuthProviderRegistry ?? createBuiltInMongoDbAuthProviderRegistry();
  const registrations: ConnectorPluginRegistration[] = [
    configuredSourceRegistration(
      'io.debezium.connector.cockroachdb.CockroachDBConnector',
      ['cockroachdb', 'CockroachDBConnector'],
      cockroachDbDefinition,
      (config) => new CockroachDbSourceConnector(cockroachDbOptions(config, snapshotters)),
    ),
    configuredSourceRegistration(
      'io.debezium.connector.postgresql.PostgresConnector',
      ['postgres', 'postgresql', 'PostgresConnector'],
      postgresDefinition,
      (config, context) => {
        const connectorOptions = postgresOptions(config, snapshotters, options.customConverterFactoryRegistry, topicNamingStrategies);
        const normalized = normalizePostgresOptions(connectorOptions);
        const sinkIdentity = 'source-record-queue:' + normalized.topicPrefix;
        const offsets = context?.sourceOffsets === undefined
          ? new MemoryOffsetStore()
          : new ConnectPostgresOffsetStore(context.sourceOffsets, normalized, sinkIdentity);
        return new PostgresSourceConnector(connectorOptions, offsets);
      },
    ),
    configuredSourceRegistration(
      'io.debezium.connector.sqlite.SQLiteSourceConnector',
      ['sqlite', 'SQLiteSourceConnector'],
      sqliteDefinition,
      (config) => {
        const parsed = sqliteDefinition.parse(config);
        const tableIncludeList = parsed.getList('table.include.list');
        const tableExcludeList = parsed.getList('table.exclude.list');
        const columnIncludeList = parsed.getList('column.include.list');
        const columnExcludeList = parsed.getList('column.exclude.list');
        return new SqliteSourceConnector({
          databaseFilePath: requiredString(parsed, 'database.file.path'),
          topicPrefix: requiredString(parsed, 'topic.prefix'),
          ...(parsed.getString('capture.id') === undefined ? {} : { captureId: parsed.getString('capture.id')! }),
          adoptLegacyLog: parsed.getBoolean('adopt.legacy.log') ?? false,
          topicNamingStrategy: createTopicNamingStrategyFromParsed(parsed, topicNamingStrategies, TopicNamingStrategyClassName.schema),
          snapshotMode: (parsed.getString('snapshot.mode') ?? 'initial') as 'initial' | 'initial_only' | 'always' | 'no_data',
          schemaChangeMode: (parsed.getString('schema.change.mode') ?? 'snapshot') as 'fail' | 'snapshot',
          cdcLogBatchSize: parsed.getInt('cdc.log.batch.size') ?? 1000,
          logCompactionThreshold: parsed.getInt('log.compaction.threshold') ?? 10000,
          pollIntervalMs: parsed.getInt('poll.interval.ms') ?? 1000,
          ...(tableIncludeList === undefined ? {} : { tableIncludeList }),
          ...(tableExcludeList === undefined ? {} : { tableExcludeList }),
          ...(columnIncludeList === undefined ? {} : { columnIncludeList }),
          ...(columnExcludeList === undefined ? {} : { columnExcludeList }),
          tombstonesOnDelete: parsed.getBoolean('tombstones.on.delete') ?? true,
          eventConvertingFailureHandlingMode: (
            parsed.getString('event.converting.failure.handling.mode') ?? 'warn'
          ) as 'fail' | 'warn' | 'skip',
          nonnullAffinityMismatchFallback: parsed.getBoolean('nonnull.affinity.mismatch.fallback') ?? false,
        });
      },
    ),
    configuredSourceRegistration(
      'io.debezium.connector.mysql.MySqlConnector',
      ['mysql', 'MySqlConnector'],
      binlogDefinition,
      (config) => new MySqlSourceConnector(mysqlOptions(config, snapshotters, options.customConverterFactoryRegistry, topicNamingStrategies)),
    ),
    configuredSourceRegistration(
      'io.debezium.connector.mariadb.MariaDbConnector',
      ['mariadb', 'MariaDbConnector'],
      binlogDefinition,
      (config) => new MariaDbSourceConnector(mysqlOptions(config, snapshotters, options.customConverterFactoryRegistry, topicNamingStrategies)),
    ),
    configuredSourceRegistration(
      'io.debezium.connector.mongodb.MongoDbConnector',
      ['mongodb', 'MongoDbConnector'],
      mongoDefinition,
      (config) => new MongoDbSourceConnector(mongoOptions(config, snapshotters, topicNamingStrategies, mongoAuthProviders)),
    ),
    configuredSourceRegistration(
      'io.debezium.connector.oracle.OracleConnector',
      ['oracle', 'OracleConnector'],
      oracleDefinition,
      (config) => new OracleSourceConnector(oracleOptions(config, snapshotters, options.customConverterFactoryRegistry, topicNamingStrategies)),
    ),
    configuredSourceRegistration(
      'io.debezium.connector.sqlserver.SqlServerConnector',
      ['sqlserver', 'SqlServerConnector'],
      sqlServerDefinition,
      (config) => new SqlServerSourceConnector(sqlServerOptions(config, snapshotters, options.customConverterFactoryRegistry, topicNamingStrategies)),
    ),
    {
      name: 'io.debezium.connector.mongodb.MongoDbSinkConnector',
      aliases: ['mongodb-sink', 'MongoDbSinkConnector'],
      version: DEBEZIUM_VERSION,
      kind: 'sink',
      create: () => new MongoDbSinkConnector(options.mongodbSink),
    },
    {
      name: 'io.debezium.connector.jdbc.JdbcSinkConnector',
      aliases: ['jdbc', 'JdbcSinkConnector'],
      version: DEBEZIUM_VERSION,
      kind: 'sink',
      create: () => new JdbcSinkConnector(options.jdbc),
    },
    {
      name: 'io.debezium.connector.elasticsearch.ElasticsearchSinkConnector',
      aliases: ['elasticsearch', 'elasticsearch-sink', 'ElasticsearchSinkConnector'],
      version: DEBEZIUM_VERSION,
      kind: 'sink',
      create: () => new ElasticsearchSinkConnector(),
    },
  ];
  return new ConnectorRegistry(registrations);
}

function configuredSourceRegistration(
  name: string,
  aliases: readonly string[],
  definition: ConfigDefinition,
  createConnector: (config: ConnectorConfig, context?: SourceConnectorContext) => SourceConnector,
): ConnectorPluginRegistration {
  return {
    name,
    aliases,
    version: DEBEZIUM_VERSION,
    kind: 'source',
    create: (config = {}) => new FlatConfigSourceConnector(name, config, definition, createConnector),
  };
}

function cockroachDbOptions(config: ConnectorConfig, snapshotters: SnapshotterRegistry): CockroachDbConnectorOptions {
  const parsed = cockroachDbDefinition.parse(config);
  const sslMode = parsed.getString('database.sslmode') ?? 'prefer';
  const configuredTopicPrefix = parsed.getString('topic.prefix');
  const ssl = sslMode === 'disable' || sslMode === 'allow'
    ? false
    : sslMode === 'require' || sslMode === 'prefer'
      ? { rejectUnauthorized: false }
      : sslMode === 'verify-ca'
        ? { rejectUnauthorized: true, checkServerIdentity: () => undefined }
        : { rejectUnauthorized: true };
  const sinkUri = parsed.getString('cockroachdb.changefeed.sink.uri');
  const tableIncludeList = parsed.getList('table.include.list');
  const tableExcludeList = parsed.getList('table.exclude.list');
  const schemaIncludeList = parsed.getList('schema.include.list');
  const schemaExcludeList = parsed.getList('schema.exclude.list');
  const columnIncludeList = parsed.getList('column.include.list');
  const columnExcludeList = parsed.getList('column.exclude.list');
  return {
    connection: {
      host: requiredString(parsed, 'database.hostname'),
      port: parsed.getInt('database.port') ?? 26257,
      database: requiredString(parsed, 'database.dbname'),
      user: requiredString(parsed, 'database.user'),
      ...(parsed.getPassword('database.password') === undefined
        ? {}
        : { password: parsed.getPassword('database.password')!.value }),
      ssl,
    },
    topicPrefix: configuredTopicPrefix !== undefined && configuredTopicPrefix.trim().length > 0
      ? configuredTopicPrefix
      : requiredString(parsed, 'database.server.name'),
    snapshotMode: (parsed.getString('snapshot.mode') ?? 'initial') as NonNullable<CockroachDbConnectorOptions['snapshotMode']>,
    snapshotter: snapshotters.createFromConfig(config),
    sinkType: (parsed.getString('cockroachdb.changefeed.sink.type') ?? 'kafka') as NonNullable<CockroachDbConnectorOptions['sinkType']>,
    ...(sinkUri === undefined ? {} : { sinkUri }),
    ...(parsed.getString('cockroachdb.changefeed.sink.topic.prefix') === undefined
      ? {}
      : { sinkTopicPrefix: parsed.getString('cockroachdb.changefeed.sink.topic.prefix')! }),
    ...(parsed.getString('cockroachdb.changefeed.kafka.bootstrap.servers') === undefined
      ? {}
      : { kafkaBootstrapServers: parsed.getString('cockroachdb.changefeed.kafka.bootstrap.servers')! }),
    kafkaGroupId: parsed.getString('cockroachdb.changefeed.kafka.consumer.group.prefix') ?? 'cockroachdb-connector',
    kafkaAutoOffsetReset: (parsed.getString('cockroachdb.changefeed.kafka.auto.offset.reset') ?? 'earliest') as 'earliest' | 'latest',
    kafkaConsumerOffsetCommitEnabled: parsed.getBoolean('cockroachdb.changefeed.kafka.consumer.offset.commit.enabled') ?? false,
    maxTablesPerChangefeed: parsed.getInt('cockroachdb.changefeed.max.tables.per.changefeed') ?? 0,
    ...(parsed.getString('cockroachdb.changefeed.sink.options') === undefined
      ? {}
      : { sinkOptions: parsed.getString('cockroachdb.changefeed.sink.options')! }),
    ...(parsed.getString('cockroachdb.changefeed.kafka.sink.config') === undefined
      ? {}
      : { kafkaSinkConfig: parsed.getString('cockroachdb.changefeed.kafka.sink.config')! }),
    ...(parsed.getString('cockroachdb.changefeed.sink.tls.ca.cert.file') === undefined
      ? {}
      : { sinkTlsCaCertFile: parsed.getString('cockroachdb.changefeed.sink.tls.ca.cert.file')! }),
    ...(parsed.getString('cockroachdb.changefeed.sink.tls.client.cert.file') === undefined
      ? {}
      : { sinkTlsClientCertFile: parsed.getString('cockroachdb.changefeed.sink.tls.client.cert.file')! }),
    ...(parsed.getString('cockroachdb.changefeed.sink.tls.client.key.file') === undefined
      ? {}
      : { sinkTlsClientKeyFile: parsed.getString('cockroachdb.changefeed.sink.tls.client.key.file')! }),
    initialCursor: parsed.getString('cockroachdb.changefeed.cursor') ?? 'now',
    resolvedInterval: parsed.getString('cockroachdb.changefeed.resolved.interval') ?? '10s',
    includeUpdated: parsed.getBoolean('cockroachdb.changefeed.include.updated') ?? false,
    includeDiff: parsed.getBoolean('cockroachdb.changefeed.include.diff') ?? false,
    tombstonesOnDelete: parsed.getBoolean('tombstones.on.delete') ?? true,
    ...(parsed.getString('cockroachdb.changefeed.enriched.properties') === undefined
      ? {}
      : { enrichedProperties: parsed.getString('cockroachdb.changefeed.enriched.properties')! }),
    ...(tableIncludeList === undefined ? {} : { tableIncludeList }),
    ...(tableExcludeList === undefined ? {} : { tableExcludeList }),
    ...(schemaIncludeList === undefined ? {} : { schemaIncludeList }),
    ...(schemaExcludeList === undefined ? {} : { schemaExcludeList }),
    ...(columnIncludeList === undefined ? {} : { columnIncludeList }),
    ...(columnExcludeList === undefined ? {} : { columnExcludeList }),
    heartbeatIntervalMs: Number(parsed.getLong('heartbeat.interval.ms') ?? 0n),
    connectionTimeoutMs: Number(parsed.getLong('connection.timeout.ms') ?? 30_000n),
  };
}

function postgresOptions(
  config: ConnectorConfig,
  snapshotters: SnapshotterRegistry,
  customConverterFactoryRegistry?: CustomConverterFactoryRegistry,
  topicNamingStrategies: TopicNamingStrategyRegistry = createBuiltInTopicNamingStrategyRegistry(),
): PostgresConnectorOptions {
  const parsed = postgresDefinition.parse(config);
  const sslMode = parsed.getString('database.sslmode') ?? 'disable';
  const ssl: PostgresConnectionOptions['ssl'] = sslMode === 'disable'
    ? false
    : {
      ...parseTlsFiles(parsed),
      rejectUnauthorized: sslMode !== 'require',
      ...(sslMode === 'verify-ca' ? { checkServerIdentity: () => undefined } : {}),
    };
  const tableIncludeList = parsed.getList('table.include.list');
  const tableExcludeList = parsed.getList('table.exclude.list');
  const snapshotIncludeCollectionList = parsed.getList('snapshot.include.collection.list');
  const columnIncludeList = parsed.getList('column.include.list');
  const columnExcludeList = parsed.getList('column.exclude.list');
  const messagePrefixIncludeList = parsed.getList('message.prefix.include.list');
  const messagePrefixExcludeList = parsed.getList('message.prefix.exclude.list');
  const signalDataCollectionList = parsed.getList('signal.data.collection');
  const replicaIdentityAutosetValues = parsed.getString('replica.identity.autoset.values');
  const publicationMode = parsed.getString('publication.autocreate.mode') ?? 'all_tables';
  const snapshotMode = parsed.getString('snapshot.mode') ?? 'initial';
  const snapshotIsolationMode = parsed.getString('snapshot.isolation.mode') ?? 'repeatable_read';
  const snapshotLockingMode = parsed.getString('snapshot.locking.mode') ?? 'none';

  const schemaIncludeList = parsed.getList('schema.include.list');
  const schemaExcludeList = parsed.getList('schema.exclude.list');
  const messageKeyColumns = parsed.getString('message.key.columns');
  const heartbeatActionQuery = parsed.getString('heartbeat.action.query');
  const maxTransactionEvents = parsed.getInt('max.transaction.events') ?? null;
  const maxTransactionBytes = parsed.getLong('max.transaction.bytes') ?? null;
  return {
    connection: {
      host: requiredString(parsed, 'database.hostname'),
      port: parsed.getInt('database.port') ?? 5432,
      database: requiredString(parsed, 'database.dbname'),
      user: requiredString(parsed, 'database.user'),
      ...(parsed.getPassword('database.password') === undefined
        ? {}
        : { password: parsed.getPassword('database.password')!.value }),
      ...(parsed.getString('database.application.name') === undefined
        ? {}
        : { applicationName: parsed.getString('database.application.name')! }),
      ssl,
    },
    topicPrefix: requiredString(parsed, 'topic.prefix'),
    topicNamingStrategy: createTopicNamingStrategyFromParsed(parsed, topicNamingStrategies, TopicNamingStrategyClassName.schema),
    slotName: requiredString(parsed, 'slot.name'),
    publicationName: requiredString(parsed, 'publication.name'),
    publishViaPartitionRoot: parsed.getBoolean('publish.via.partition.root') ?? false,
    pluginName: parsed.getString('plugin.name') as 'pgoutput' | 'decoderbufs',
    dropSlotOnStop: parsed.getBoolean('slot.drop.on.stop') ?? false,
    slotFailover: parsed.getBoolean('slot.failover') ?? false,
    offsetMismatchStrategy: parsed.getString('offset.mismatch.strategy') as NonNullable<PostgresConnectorOptions['offsetMismatchStrategy']>,
    slotStreamParams: parsed.getString('slot.stream.params') ?? '',
    slotMaxRetries: parsed.getInt('slot.max.retries') ?? 6,
    slotRetryDelayMs: Number(parsed.getLong('slot.retry.delay.ms') ?? 10_000n),
    statusUpdateIntervalMs: parsed.getInt('status.update.interval.ms') ?? 10_000,
    streamingBatchSize: parsed.getInt('postgres.streaming.batch.size') ?? DEFAULT_POSTGRES_STREAMING_BATCH_SIZE,
    streamingBatchIntervalMs: parsed.getInt('postgres.streaming.batch.interval.ms') ?? 25,
    streamingBatchMaxBytes: Number(parsed.getLong('postgres.streaming.batch.max.bytes') ?? 16_777_216n),
    ...(maxTransactionEvents === null ? {} : { maxTransactionEvents }),
    ...(maxTransactionBytes === null ? {} : { maxTransactionBytes: Number(maxTransactionBytes) }),
    ...(parsed.getString('lsn.flush.mode') === undefined ? {} : {
      lsnFlushMode: parsed.getString('lsn.flush.mode') as 'connector' | 'manual' | 'connector_and_driver',
    }),
    ...(parsed.getBoolean('flush.lsn.source') === undefined ? {} : {
      flushLsnSource: parsed.getBoolean('flush.lsn.source')!,
    }),
    lsnFlushTimeoutMs: Number(parsed.getLong('lsn.flush.timeout.ms') ?? 30_000n),
    lsnFlushTimeoutAction: parsed.getString('lsn.flush.timeout.action') as 'fail' | 'warn' | 'ignore',
    ...(replicaIdentityAutosetValues === undefined ? {} : { replicaIdentityAutosetValues }),
    publicationAutoCreateMode: ({
      disabled: 'disabled',
      all_tables: 'all-tables',
      filtered: 'filtered',
      no_tables: 'no-tables',
    } as const)[publicationMode as 'disabled' | 'all_tables' | 'filtered' | 'no_tables'],
    snapshotMode: ({
      initial: 'initial',
      initial_only: 'initial-only',
      always: 'always',
      no_data: 'no-data',
      when_needed: 'when-needed',
      configuration_based: 'configuration_based',
      custom: 'custom',
    } as const)[snapshotMode as 'initial' | 'initial_only' | 'always' | 'no_data' | 'when_needed' | 'configuration_based' | 'custom'],
    snapshotter: snapshotters.createFromConfig(config),
    snapshotIsolationMode: snapshotIsolationMode.replaceAll('_', '-') as NonNullable<PostgresConnectorOptions['snapshotIsolationMode']>,
    snapshotDelayMs: parsed.getInt('snapshot.delay.ms') ?? 0,
    snapshotBatchSize: parsed.getInt('snapshot.fetch.size') ?? 10240,
    snapshotLockingMode: snapshotLockingMode as 'none' | 'shared',
    snapshotLockTimeoutMs: Number(parsed.getLong('snapshot.lock.timeout.ms') ?? 10_000n),
    snapshotSelectStatementOverrides: parseSnapshotSelectStatementOverrides(parsed, config),
    ...(schemaIncludeList === undefined ? {} : { schemaIncludeList }),
    ...(schemaExcludeList === undefined ? {} : { schemaExcludeList }),
    ...(messageKeyColumns === undefined ? {} : { messageKeyColumns }),
    skippedOperations: parseSkippedOperations(parsed),
    timePrecisionMode: parsed.getString('time.precision.mode') as TemporalPrecisionMode,
    unavailableValuePlaceholder: parsed.getString('unavailable.value.placeholder') ?? DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER,
    reconnect: { maxRetries: configuredRetries(parsed) },
    ...(heartbeatActionQuery === undefined ? {} : { heartbeatActionQuery }),
    ...(tableIncludeList === undefined ? {} : { tableIncludeList }),
    ...(tableExcludeList === undefined ? {} : { tableExcludeList }),
    ...(snapshotIncludeCollectionList === undefined ? {} : { snapshotIncludeCollectionList }),
    ...(columnIncludeList === undefined ? {} : { columnIncludeList }),
    ...(columnExcludeList === undefined ? {} : { columnExcludeList }),
    tombstonesOnDelete: parsed.getBoolean('tombstones.on.delete') ?? true,
    includeSchemaChanges: parsed.getBoolean('include.schema.changes') ?? true,
    includeSchemaComments: parsed.getBoolean('include.schema.comments') ?? false,
    provideTransactionMetadata: parsed.getBoolean('provide.transaction.metadata') ?? false,
    skipMessagesWithoutChange: parsed.getBoolean('skip.messages.without.change') ?? false,
    ...(messagePrefixIncludeList === undefined ? {} : { messagePrefixIncludeList }),
    ...(messagePrefixExcludeList === undefined ? {} : { messagePrefixExcludeList }),
    ...(signalDataCollectionList === undefined ? {} : { signalDataCollectionList }),
    readOnly: parsed.getBoolean('read.only') ?? false,
    incrementalSnapshotChunkSize: parsed.getInt('incremental.snapshot.chunk.size') ?? 1024,
    incrementalSnapshotWatermarkingStrategy: (parsed.getString('incremental.snapshot.watermarking.strategy') ??
      'insert_insert') as 'insert_insert' | 'insert_delete',
    heartbeatIntervalMs: parsed.getInt('heartbeat.interval.ms') ?? 0,
    heartbeatTopicPrefix: parsed.getString('heartbeat.topics.prefix') ?? '__debezium-heartbeat',
    hstoreHandlingMode: parsed.getString('hstore.handling.mode') as 'json' | 'map' | 'raw',
    binaryHandlingMode: parsed.getString('binary.handling.mode') as 'bytes' | 'base64' | 'base64-url-safe' | 'hex',
    intervalHandlingMode: parsed.getString('interval.handling.mode') as 'numeric' | 'string',
    decimalHandlingMode: parsed.getString('decimal.handling.mode') as 'precise' | 'string' | 'double',
    moneyFractionDigits: parsed.getInt('money.fraction.digits') ?? 2,
    pgoutputDataFormat: parsed.getString('pgoutput.data.format') as 'text' | 'binary',
    pgoutputOrigin: parsed.getString('pgoutput.origin') as 'any' | 'none',
    ...(customConverterFactoryRegistry === undefined ? {} : { customConverterFactoryRegistry }),
  };
}

class FlatConfigSourceConnector implements SourceConnector {
  private delegate: SourceConnector | null = null;

  constructor(
    private readonly name: string,
    private readonly initialConfig: ConnectorConfig,
    private readonly definition: ConfigDefinition,
    private readonly createConnector: (config: ConnectorConfig, context?: SourceConnectorContext) => SourceConnector,
  ) {}

  version(): string {
    return DEBEZIUM_VERSION;
  }

  configDefinition(): ConfigDefinition {
    return this.definition;
  }

  validate(config: ConnectorConfig): readonly ConnectorConfigError[] {
    if (!this.definition.validate(config).valid) return Object.freeze([]);
    try {
      this.createConnector(config);
      return Object.freeze([]);
    } catch (error) {
      return Object.freeze([Object.freeze({ name: 'connector.class', message: errorMessage(error) })]);
    }
  }

  async start(config: ConnectorConfig, context: SourceConnectorContext): Promise<void> {
    if (this.delegate !== null) throw new Error('Configured source connector can only start once');
    const effective = config ?? this.initialConfig;
    const unused = unusedConnectorOptions(effective, this.definition);
    if (unused.length > 0) {
      process.emitWarning(`${this.name} does not use these options: ${unused.join(', ')}`, {
        type: 'DebeziumConfigurationWarning',
        code: 'DEBEZIUM_UNUSED_OPTIONS',
      });
    }
    this.delegate = this.createConnector(effective, context);
    await this.delegate.start(config, context);
  }

  taskFactory(): SourceTaskFactory {
    return this.requireDelegate().taskFactory();
  }

  taskConfigs(maxTasks: number): Promise<readonly ConnectorConfig[]> | readonly ConnectorConfig[] {
    return this.requireDelegate().taskConfigs(maxTasks);
  }

  async stop(): Promise<void> {
    await this.delegate?.stop();
  }

  private requireDelegate(): SourceConnector {
    if (this.delegate === null) throw new Error('Configured source connector has not started');
    return this.delegate;
  }
}

function mysqlOptions(
  config: ConnectorConfig,
  snapshotters: SnapshotterRegistry,
  customConverterFactoryRegistry?: CustomConverterFactoryRegistry,
  topicNamingStrategies: TopicNamingStrategyRegistry = createBuiltInTopicNamingStrategyRegistry(),
) {
  const parsed = binlogDefinition.parse(config);
  const sslMode = parsed.getString('database.ssl.mode') ?? 'preferred';
  const connection: MySqlConnectionOptions = {
    host: requiredString(parsed, 'database.hostname'),
    port: parsed.getInt('database.port') ?? 3306,
    user: requiredString(parsed, 'database.user'),
    ...(parsed.getPassword('database.password') === undefined ? {} : { password: parsed.getPassword('database.password')!.value }),
    connectTimeout: parsed.getInt('connect.timeout.ms') ?? 30_000,
    ...(sslMode === 'disabled' ? {} : {
      ssl: {
        ...parseTlsFiles(parsed),
        rejectUnauthorized: sslMode === 'verify_ca' || sslMode === 'verify_identity',
        verifyIdentity: sslMode === 'verify_identity',
      },
    }),
  };
  const databaseIncludeList = parsed.getList('database.include.list');
  const databaseExcludeList = parsed.getList('database.exclude.list');
  const tableIncludeList = parsed.getList('table.include.list');
  const tableExcludeList = parsed.getList('table.exclude.list');
  const signalDataCollectionList = parsed.getList('signal.data.collection');
  const columnIncludeList = parsed.getList('column.include.list');
  const columnExcludeList = parsed.getList('column.exclude.list');
  const snapshotIncludeCollectionList = parsed.getList('snapshot.include.collection.list');
  const heartbeatActionQuery = parsed.getString('heartbeat.action.query');
  const maxTransactionEvents = parsed.getInt('max.transaction.events');
  const messageKeyColumns = parsed.getString('message.key.columns');
  const schemaHistoryFilePath = parsed.getString('schema.history.internal.file.filename');
  const schemaHistoryKafkaTopic = parsed.getString('schema.history.internal.kafka.topic');
  const schemaHistoryKafkaBrokers = parsed.getList('schema.history.internal.kafka.bootstrap.servers');
  const schemaHistoryRedisAddress = config['schema.history.internal.redis.address'];
  const s3SchemaHistoryConfigured = isS3SchemaHistoryConfigured(config);
  const azureBlobSchemaHistoryConfigured = isAzureBlobSchemaHistoryConfigured(config);
  const kafkaSchemaHistoryConfigured = schemaHistoryKafkaTopic !== undefined || schemaHistoryKafkaBrokers !== undefined;
  if ((schemaHistoryKafkaTopic === undefined) !== (schemaHistoryKafkaBrokers === undefined)) {
    throw new ConnectDataError('Kafka schema history requires both topic and bootstrap.servers');
  }
  const configuredSchemaHistoryBackends = [
    schemaHistoryFilePath !== undefined,
    kafkaSchemaHistoryConfigured,
    schemaHistoryRedisAddress !== undefined,
    s3SchemaHistoryConfigured,
    azureBlobSchemaHistoryConfigured,
  ].filter(Boolean).length;
  if (configuredSchemaHistoryBackends > 1) {
    throw new ConnectDataError('Configure only one schema-history backend');
  }
  const schemaHistoryStore = azureBlobSchemaHistoryConfigured
    ? AzureBlobSchemaHistoryStore.fromConfig(config)
    : s3SchemaHistoryConfigured
      ? S3SchemaHistoryStore.fromConfig(config)
      : schemaHistoryRedisAddress !== undefined
        ? RedisSchemaHistoryStore.fromConfig(config)
        : schemaHistoryKafkaTopic === undefined || schemaHistoryKafkaBrokers === undefined
          ? undefined
          : createKafkaSchemaHistoryStore(parsed, schemaHistoryKafkaTopic, schemaHistoryKafkaBrokers, requiredString(parsed, 'topic.prefix'));
  return {
    connection,
    preferTls: sslMode === 'preferred',
    serverId: Number(parsed.getLong('database.server.id')),
    topicPrefix: requiredString(parsed, 'topic.prefix'),
    topicNamingStrategy: createTopicNamingStrategyFromParsed(parsed, topicNamingStrategies, TopicNamingStrategyClassName.default),
    snapshotMode: parsed.getString('snapshot.mode') as 'initial' | 'initial_only' | 'always' | 'no_data' | 'never' | 'when_needed' | 'recovery' | 'configuration_based' | 'custom',
    ...(schemaHistoryFilePath === undefined ? {} : { schemaHistoryFilePath }),
    ...(schemaHistoryStore === undefined ? {} : { schemaHistoryStore }),
    snapshotter: snapshotters.createFromConfig(config),
    snapshotFetchSize: parsed.getInt('snapshot.fetch.size') ?? 1000,
    binlogMetadataBasedSchema: parsed.getBoolean('binlog.metadata.based.schema') ?? false,
    ...(messageKeyColumns === undefined ? {} : { messageKeyColumns }),
    ...(databaseIncludeList === undefined ? {} : { databaseIncludeList }),
    ...(databaseExcludeList === undefined ? {} : { databaseExcludeList }),
    ...(tableIncludeList === undefined ? {} : { tableIncludeList }),
    ...(tableExcludeList === undefined ? {} : { tableExcludeList }),
    includeSchemaChanges: parsed.getBoolean('include.schema.changes') ?? true,
    includeSchemaComments: parsed.getBoolean('include.schema.comments') ?? false,
    tombstonesOnDelete: parsed.getBoolean('tombstones.on.delete') ?? true,
    provideTransactionMetadata: parsed.getBoolean('provide.transaction.metadata') ?? false,
    ignoreGtidOnRecovery: parsed.getBoolean('gtid.ignore.on.recovery') ?? false,
    ...(maxTransactionEvents === undefined ? {} : { maxTransactionEvents }),
    maxQueueSize: parsed.getInt('max.queue.size') ?? 8_192,
    reconnect: { maxRetries: configuredRetries(parsed) },
    ...(columnIncludeList === undefined ? {} : { columnIncludeList }),
    ...(columnExcludeList === undefined ? {} : { columnExcludeList }),
    ...(snapshotIncludeCollectionList === undefined ? {} : { snapshotIncludeCollectionList }),
    snapshotSelectStatementOverrides: parseSnapshotSelectStatementOverrides(parsed, config),
    snapshotLockingMode: parsed.getString('snapshot.locking.mode') as 'minimal' | 'extended' | 'none',
    snapshotLockTimeoutMs: Number(parsed.getLong('snapshot.lock.timeout.ms') ?? 10_000n),
    skippedOperations: parseSkippedOperations(parsed),
    timePrecisionMode: parsed.getString('time.precision.mode') as TemporalPrecisionMode,
    decimalHandlingMode: parsed.getString('decimal.handling.mode') as 'precise' | 'string' | 'double',
    bigintUnsignedHandlingMode: parsed.getString('bigint.unsigned.handling.mode') as 'precise' | 'long',
    binaryHandlingMode: parsed.getString('binary.handling.mode') as 'bytes' | 'base64' | 'base64-url-safe' | 'hex',
    heartbeatIntervalMs: parsed.getInt('heartbeat.interval.ms') ?? 0,
    ...(heartbeatActionQuery === undefined ? {} : { heartbeatActionQuery }),
    ...(signalDataCollectionList === undefined ? {} : { signalDataCollectionList }),
    incrementalSnapshotChunkSize: parsed.getInt('incremental.snapshot.chunk.size') ?? 1024,
    incrementalSnapshotWatermarkingStrategy: (parsed.getString('incremental.snapshot.watermarking.strategy') ?? 'insert_insert') as 'insert_insert' | 'insert_delete',
    schemaHistoryStoreOnlyCapturedTablesDdl: parsed.getBoolean('schema.history.internal.store.only.captured.tables.ddl') ?? false,
    schemaHistoryStoreOnlyCapturedDatabasesDdl: parsed.getBoolean('schema.history.internal.store.only.captured.databases.ddl') ?? false,
    ...(customConverterFactoryRegistry === undefined ? {} : { customConverterFactoryRegistry }),
  };
}

function createKafkaSchemaHistoryStore(
  parsed: Configuration,
  topic: string,
  brokers: readonly string[],
  topicPrefix: string,
): KafkaJsSchemaHistoryStore {
  const protocol = sharedKafkaHistoryProperty(parsed, 'security.protocol') ?? 'PLAINTEXT';
  const saslMechanism = sharedKafkaHistoryProperty(parsed, 'sasl.mechanism');
  const saslUsername = sharedKafkaHistoryProperty(parsed, 'sasl.username');
  const saslPassword = sharedKafkaHistoryProperty(parsed, 'sasl.password') ??
    parsed.getPassword('schema.history.internal.kafka.sasl.password')?.value;
  if (protocol.startsWith('SASL_') && (saslMechanism === undefined || saslUsername === undefined || saslPassword === undefined)) {
    throw new ConnectDataError('SASL schema history requires a mechanism, username, and password');
  }
  if (saslMechanism !== undefined && !protocol.startsWith('SASL_')) {
    throw new ConnectDataError('Kafka schema history SASL settings require a SASL security protocol');
  }
  const useTls = protocol === 'SSL' || protocol === 'SASL_SSL';
  const ca = sharedKafkaHistoryProperty(parsed, 'ssl.ca.pem');
  const cert = sharedKafkaHistoryProperty(parsed, 'ssl.cert.pem');
  const key = sharedKafkaHistoryProperty(parsed, 'ssl.key.pem');
  let sasl: NonNullable<KafkaConfig['sasl']> | undefined;
  if (saslMechanism === 'PLAIN') {
    sasl = { mechanism: 'plain', username: saslUsername!, password: saslPassword! };
  } else if (saslMechanism === 'SCRAM-SHA-256') {
    sasl = { mechanism: 'scram-sha-256', username: saslUsername!, password: saslPassword! };
  } else if (saslMechanism === 'SCRAM-SHA-512') {
    sasl = { mechanism: 'scram-sha-512', username: saslUsername!, password: saslPassword! };
  }
  const kafka: KafkaConfig = {
    clientId: `${topicPrefix}-schema-history`,
    brokers: [...brokers],
    requestTimeout: parsed.getInt('schema.history.internal.kafka.query.timeout.ms') ?? 3000,
    ...(!useTls ? {} : {
      ssl: {
        rejectUnauthorized: parsed.getBoolean('schema.history.internal.kafka.ssl.reject.unauthorized') ?? true,
        ...(ca === undefined ? {} : { ca }),
        ...(cert === undefined ? {} : { cert }),
        ...(key === undefined ? {} : { key }),
      },
    }),
    ...(sasl === undefined ? {} : { sasl }),
  };
  return new KafkaJsSchemaHistoryStore({
    kafka,
    topic,
    replicationFactor: parsed.getInt('schema.history.internal.kafka.topic.replication.factor') ?? 1,
    createTopicTimeoutMs: parsed.getInt('schema.history.internal.kafka.create.timeout.ms') ?? 30_000,
    recoveryPollIntervalMs: parsed.getInt('schema.history.internal.kafka.recovery.poll.interval.ms') ?? 100,
    recoveryAttempts: parsed.getInt('schema.history.internal.kafka.recovery.attempts') ?? 100,
  });
}

function sharedKafkaHistoryProperty(parsed: Configuration, suffix: string): string | undefined {
  const producer = parsed.getString(`schema.history.internal.producer.${suffix}`);
  const consumer = parsed.getString(`schema.history.internal.consumer.${suffix}`);
  if (producer !== undefined && consumer !== undefined && producer !== consumer) {
    throw new ConnectDataError(`Kafka schema history producer and consumer ${suffix} settings must match`);
  }
  return producer ?? consumer ?? parsed.getString(`schema.history.internal.kafka.${suffix}`);
}

function relationalSchemaHistoryOptions(
  config: ConnectorConfig,
  parsed: Configuration,
  topicPrefix: string,
) {
  const filePath = parsed.getString('schema.history.internal.file.filename');
  const kafkaTopic = parsed.getString('schema.history.internal.kafka.topic');
  const kafkaBrokers = parsed.getList('schema.history.internal.kafka.bootstrap.servers');
  const redisAddress = parsed.getString('schema.history.internal.redis.address');
  const s3Configured = isS3SchemaHistoryConfigured(config);
  const azureBlobConfigured = isAzureBlobSchemaHistoryConfigured(config);
  const kafkaConfigured = kafkaTopic !== undefined || kafkaBrokers !== undefined;
  if ((kafkaTopic === undefined) !== (kafkaBrokers === undefined)) {
    throw new ConnectDataError('Kafka schema history requires both topic and bootstrap.servers');
  }
  const backendCount = [filePath !== undefined, kafkaConfigured, redisAddress !== undefined, s3Configured, azureBlobConfigured].filter(Boolean).length;
  if (backendCount > 1) throw new ConnectDataError('Configure only one schema-history backend');
  const store = azureBlobConfigured
    ? AzureBlobSchemaHistoryStore.fromConfig(config)
    : s3Configured
      ? S3SchemaHistoryStore.fromConfig(config)
      : redisAddress !== undefined
        ? RedisSchemaHistoryStore.fromConfig(config)
        : kafkaTopic === undefined || kafkaBrokers === undefined
          ? undefined
          : createKafkaSchemaHistoryStore(parsed, kafkaTopic, kafkaBrokers, topicPrefix);
  return {
    ...(filePath === undefined ? {} : { schemaHistoryFilePath: filePath }),
    ...(store === undefined ? {} : { schemaHistoryStore: store }),
    schemaHistoryStoreOnlyCapturedTablesDdl:
      parsed.getBoolean('schema.history.internal.store.only.captured.tables.ddl') ?? false,
  };
}

function isS3SchemaHistoryConfigured(config: ConnectorConfig): boolean {
  return [
    'region.name',
    'bucket.name',
    'object.name',
    'access.key.id',
    'secret.access.key',
    'endpoint',
    'forcePathStyle',
  ].some((suffix) => (config[`schema.history.internal.s3.${suffix}`]?.trim().length ?? 0) > 0);
}

function isAzureBlobSchemaHistoryConfigured(config: ConnectorConfig): boolean {
  return [
    'account.connectionstring',
    'account.name',
    'account.blob.endpoint',
    'account.container.name',
    'blob.name',
  ].some((suffix) => (config[`schema.history.internal.azure.storage.${suffix}`]?.trim().length ?? 0) > 0);
}

function mongoOptions(
  config: ConnectorConfig,
  snapshotters: SnapshotterRegistry,
  topicNamingStrategies: TopicNamingStrategyRegistry = createBuiltInTopicNamingStrategyRegistry(),
  mongoAuthProviders: MongoDbAuthProviderRegistry = createBuiltInMongoDbAuthProviderRegistry(),
) {
  const parsed = mongoDefinition.parse(config);
  const databaseIncludeList = nonEmptyList(parsed.getList('database.include.list'));
  const databaseExcludeList = nonEmptyList(parsed.getList('database.exclude.list'));
  const collectionIncludeList = nonEmptyList(parsed.getList('collection.include.list'));
  const collectionExcludeList = nonEmptyList(parsed.getList('collection.exclude.list'));
  const fieldExcludeList = parsed.getString('field.exclude.list');
  const fieldRenames = parsed.getString('field.renames');
  const captureTarget = parsed.getString('capture.target');
  const legacyCaptureMode = parsed.getString('capture.mode') ?? 'change_streams_update_full';
  const legacyFullUpdateType = parsed.getString('capture.mode.full.update.type') ?? 'lookup';
  const legacyModes = {
    change_streams: { post: 'off', pre: 'off' },
    change_streams_update_full: { post: legacyFullUpdateType, pre: 'off' },
    change_streams_with_pre_image: { post: 'off', pre: 'when_available' },
    change_streams_update_full_with_pre_image: { post: legacyFullUpdateType, pre: 'when_available' },
  } as const;
  const legacyMode = legacyModes[legacyCaptureMode as keyof typeof legacyModes];
  const postImageMode = Object.hasOwn(config, 'capture.mode.post.image')
    ? parsed.getString('capture.mode.post.image')
    : legacyMode?.post ?? 'lookup';
  const preImageMode = Object.hasOwn(config, 'capture.mode.pre.image')
    ? parsed.getString('capture.mode.pre.image')
    : Object.hasOwn(config, 'full.document.before.change')
      ? parsed.getString('full.document.before.change') === 'whenAvailable'
        ? 'when_available'
        : parsed.getString('full.document.before.change') ?? 'off'
      : legacyMode?.pre ?? 'off';
  const jsonSerializationMode = (Object.hasOwn(config, 'json.serialization.mode')
    ? parsed.getString('json.serialization.mode')
    : parsed.getString('mongodb.json.serialization.mode')) ?? 'legacy';
  const signalDataCollection = parsed.getString('signal.data.collection');
  const captureStartOperationTime = parsed.getLong('capture.start.op.time');
  const cursorPipeline = parseMongoCursorPipeline(parsed.getString('cursor.pipeline'));
  const cursorPipelineOrder = (parsed.getString('cursor.pipeline.order') ?? 'internal_first').trim().toLowerCase();
  const cursorOversizeHandlingMode = (parsed.getString('cursor.oversize.handling.mode') ?? 'fail').trim().toLowerCase();
  const cursorOversizeSkipThreshold = parsed.getInt('cursor.oversize.skip.threshold') ?? 0;
  const configuredSkippedOperations = parsed.getList('skipped.operations') ?? ['t'];
  const skippedOperations = configuredSkippedOperations.includes('none')
    ? []
    : configuredSkippedOperations as MongoSkippedOperation[];
  const filtersMatchMode = (parsed.getString('filters.match.mode') ?? 'regex').trim().toLowerCase();
  const snapshotCollectionFilterOverrides = parseMongoSnapshotCollectionFilterOverrides(
    parsed,
    parsed.getString('snapshot.collection.filter.overrides'),
  );
  const connectionString = requiredString(parsed, 'mongodb.connection.string');
  const uriHasCredentials = mongoConnectionStringHasCredentials(connectionString);
  const tlsStoreOptions = mongoTlsStoreOptions(parsed, connectionString);
  const clientOptions: MongoClientOptions = {
    ...tlsStoreOptions,
    ...(mongoConnectionStringHasOption(connectionString, 'connectTimeoutMS')
      ? {}
      : { connectTimeoutMS: parsed.getInt('mongodb.connect.timeout.ms') ?? 10000 }),
    ...(mongoConnectionStringHasOption(connectionString, 'heartbeatFrequencyMS')
      ? {}
      : { heartbeatFrequencyMS: parsed.getInt('mongodb.heartbeat.frequency.ms') ?? 10000 }),
    ...(mongoConnectionStringHasOption(connectionString, 'serverSelectionTimeoutMS')
      ? {}
      : { serverSelectionTimeoutMS: parsed.getInt('mongodb.server.selection.timeout.ms') ?? 30000 }),
    ...(mongoConnectionStringHasOption(connectionString, 'socketTimeoutMS')
      ? {}
      : { socketTimeoutMS: parsed.getInt('mongodb.socket.timeout.ms') ?? 0 }),
    ...((parsed.getBoolean('mongodb.ssl.enabled') ?? false) &&
      !mongoConnectionStringHasOption(connectionString, 'tls', 'ssl') ? { tls: true } : {}),
    ...((parsed.getBoolean('mongodb.ssl.invalid.hostname.allowed') ?? false) &&
      !mongoConnectionStringHasOption(connectionString, 'tlsAllowInvalidHostnames', 'sslInvalidHostNameAllowed')
      ? { tlsAllowInvalidHostnames: true }
      : {}),
  };
  const authProviderClass = parsed.getString('mongodb.authentication.class') ?? MongoDbAuthProviderClassName.default;
  const authProvider = mongoAuthProviders.create(authProviderClass, parsed);
  authProvider.addAuthConfig(clientOptions);
  if (uriHasCredentials) {
    delete clientOptions.auth;
    delete clientOptions.authSource;
    delete clientOptions.authMechanism;
    delete clientOptions.authMechanismProperties;
  } else {
    if (mongoConnectionStringHasOption(connectionString, 'authSource')) delete clientOptions.authSource;
    if (mongoConnectionStringHasOption(connectionString, 'authMechanism')) delete clientOptions.authMechanism;
    if (mongoConnectionStringHasOption(connectionString, 'authMechanismProperties')) {
      delete clientOptions.authMechanismProperties;
    }
  }
  const maxAwaitTimeMs = Object.hasOwn(config, 'cursor.max.await.time.ms')
    ? parsed.getInt('cursor.max.await.time.ms') ?? 0
    : parsed.getInt('max.await.time.ms') ?? 1000;
  return {
    reconnect: { maxRetries: configuredRetries(parsed) },
    connectionString,
    clientOptions,
    topicPrefix: requiredString(parsed, 'topic.prefix'),
    topicNamingStrategy: createTopicNamingStrategyFromParsed(parsed, topicNamingStrategies, TopicNamingStrategyClassName.default),
    ...(databaseIncludeList === undefined ? {} : { databaseIncludeList }),
    ...(databaseExcludeList === undefined ? {} : { databaseExcludeList }),
    ...(collectionIncludeList === undefined ? {} : { collectionIncludeList }),
    ...(collectionExcludeList === undefined ? {} : { collectionExcludeList }),
    ...(fieldExcludeList === undefined ? {} : { fieldExcludeList }),
    ...(fieldRenames === undefined ? {} : { fieldRenames }),
    cursorPipeline,
    cursorPipelineOrder: cursorPipelineOrder as 'internal_first' | 'user_first' | 'user_only',
    cursorOversizeHandlingMode: cursorOversizeHandlingMode as MongoOversizeHandlingMode,
    cursorOversizeSkipThreshold,
    skippedOperations,
    filtersMatchMode: filtersMatchMode as MongoFiltersMatchMode,
    captureScope: (parsed.getString('capture.scope') ?? 'deployment') as MongoCaptureScope,
    ...(captureTarget === undefined ? {} : { captureTarget }),
    postImageMode: postImageMode as MongoPostImageMode,
    preImageMode: preImageMode as MongoPreImageMode,
    snapshotMode: parsed.getString('snapshot.mode') as 'initial' | 'never' | 'no_data' | 'always' | 'initial_only' | 'when_needed' | 'configuration_based' | 'custom',
    snapshotCollectionFilterOverrides,
    ...(captureStartOperationTime === undefined || captureStartOperationTime === -1n
      ? {}
      : { captureStartOperationTime }),
    snapshotter: snapshotters.createFromConfig(config),
    snapshotFetchSize: parsed.getInt('snapshot.fetch.size') ?? 1000,
    ...(signalDataCollection === undefined ? {} : { signalDataCollection }),
    incrementalSnapshotChunkSize: parsed.getInt('incremental.snapshot.chunk.size') ?? 1024,
    incrementalSnapshotWatermarkingStrategy: (parsed.getString('incremental.snapshot.watermarking.strategy') ?? 'insert_insert') as 'insert_insert' | 'insert_delete',
    maxAwaitTimeMs,
    jsonSerializationMode: jsonSerializationMode as 'legacy' | 'strict' | 'extended' | 'canonical' | 'relaxed',
    tombstonesOnDelete: parsed.getBoolean('tombstones.on.delete') ?? true,
  };
}

function parseMongoCursorPipeline(value: unknown): Document[] {
  if (value === undefined || value === null || value === '') return [];
  if (typeof value !== 'string') throw new ConnectDataError('cursor.pipeline must be a JSON string');
  const pipeline = EJSON.parse(value) as unknown;
  if (!Array.isArray(pipeline)) throw new ConnectDataError('cursor.pipeline must contain a JSON array of stage documents');
  return pipeline.map((stage, index) => {
    if (!isPlainMongoDocument(stage)) throw new ConnectDataError(`cursor.pipeline stage ${index} must be a JSON document`);
    return stage as Document;
  });
}

function parseMongoSnapshotCollectionFilterOverrides(
  configuration: Configuration,
  collectionList: string | undefined,
): Readonly<Record<string, Document>> {
  if (collectionList === undefined || collectionList.trim().length === 0) return Object.freeze({});
  const filters: Record<string, Document> = {};
  for (const namespace of collectionList.split(',').map((item) => item.trim())) {
    const separator = namespace.indexOf('.');
    if (separator <= 0 || separator === namespace.length - 1) {
      throw new ConnectDataError('snapshot.collection.filter.overrides entries must use database.collection names');
    }
    const propertyName = `snapshot.collection.filter.overrides.${namespace}`;
    const filterJson = configuration.getString(propertyName);
    if (filterJson === undefined) continue;
    let filter: unknown;
    try {
      filter = EJSON.parse(filterJson);
    } catch (error) {
      throw new ConnectDataError(`${propertyName} must be a valid MongoDB filter document`, { cause: error });
    }
    if (!isPlainMongoDocument(filter)) {
      throw new ConnectDataError(`${propertyName} must contain a MongoDB filter document`);
    }
    filters[namespace] = filter;
  }
  return Object.freeze(filters);
}

function isPlainMongoDocument(value: unknown): value is Document {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value) as unknown;
  return prototype === Object.prototype || prototype === null;
}

function mongoTlsStoreOptions(configuration: Configuration, connectionString: string): MongoClientOptions {
  const options: MongoClientOptions = {};
  const trustStorePath = configuration.getString('mongodb.ssl.truststore');
  if (trustStorePath !== undefined && !mongoConnectionStringHasOption(connectionString, 'tlsCAFile', 'ca')) {
    const entries = readMongoKeyStore(
      trustStorePath,
      configuration.getPassword('mongodb.ssl.truststore.password')?.value,
      configuration.getString('mongodb.ssl.truststore.type') ?? 'PKCS12',
    );
    const authorities = Object.values(entries).flatMap((entry) => entry.ca === undefined ? [] : [entry.ca]);
    if (authorities.length === 0) {
      throw new ConnectDataError(`No trusted certificates were found in MongoDB trust store ${trustStorePath}`);
    }
    options.ca = authorities;
  }

  const keyStorePath = configuration.getString('mongodb.ssl.keystore');
  if (keyStorePath !== undefined && !mongoConnectionStringHasOption(
    connectionString,
    'tlsCertificateKeyFile',
    'tlsCertificateKeyFilePassword',
    'cert',
    'key',
    'pfx',
    'passphrase',
  )) {
    const keyStoreType = normalizeMongoKeyStoreType(configuration.getString('mongodb.ssl.keystore.type') ?? 'PKCS12');
    const keyStorePassword = configuration.getPassword('mongodb.ssl.keystore.password')?.value;
    if (keyStoreType === 'PKCS12') {
      try {
        options.pfx = readFileSync(keyStorePath);
      } catch (error) {
        throw new ConnectDataError(`Could not read MongoDB key store ${keyStorePath}`, { cause: error });
      }
      if (keyStorePassword !== undefined) options.passphrase = keyStorePassword;
    } else {
      const entries = readMongoKeyStore(keyStorePath, keyStorePassword, keyStoreType);
      const certificate = Object.values(entries).find((entry) => entry.cert !== undefined && entry.key !== undefined);
      if (certificate?.cert === undefined || certificate.key === undefined) {
        throw new ConnectDataError(`No private key and certificate entry was found in MongoDB key store ${keyStorePath}`);
      }
      options.cert = certificate.cert;
      options.key = certificate.key;
    }
  }
  return options;
}

function readMongoKeyStore(
  path: string,
  password: string | undefined,
  type: string,
): import('jks-js').JksResult {
  const storeType = normalizeMongoKeyStoreType(type);
  try {
    const bytes = readFileSync(path);
    return storeType === 'PKCS12'
      ? mongoKeyStore.parsePkcs12(bytes, password ?? '')
      : mongoKeyStore.toPem(bytes, password ?? '');
  } catch (error) {
    throw new ConnectDataError(`Could not read MongoDB TLS store ${path}`, { cause: error });
  }
}

function normalizeMongoKeyStoreType(value: string): 'JKS' | 'PKCS12' {
  const normalized = value.trim().toUpperCase().replaceAll('#', '');
  if (normalized === 'JKS') return 'JKS';
  if (['PKCS12', 'P12', 'PFX'].includes(normalized)) return 'PKCS12';
  throw new ConnectDataError('MongoDB TLS store type must be JKS or PKCS12');
}

function mongoConnectionStringHasOption(connectionString: string, ...optionNames: readonly string[]): boolean {
  const queryStart = connectionString.indexOf('?');
  if (queryStart < 0) return false;
  const query = connectionString.slice(queryStart + 1).split('#', 1)[0] ?? '';
  const names = new Set(optionNames.map((name) => name.toLowerCase()));
  for (const key of new URLSearchParams(query).keys()) {
    if (names.has(key.toLowerCase())) return true;
  }
  return false;
}

function mongoConnectionStringHasCredentials(connectionString: string): boolean {
  const schemeEnd = connectionString.indexOf('://');
  if (schemeEnd < 0) return false;
  const authority = connectionString.slice(schemeEnd + 3).split(/[/?#]/, 1)[0] ?? '';
  return authority.includes('@');
}

function oracleOptions(
  config: ConnectorConfig,
  snapshotters: SnapshotterRegistry,
  customConverterFactoryRegistry?: CustomConverterFactoryRegistry,
  topicNamingStrategies: TopicNamingStrategyRegistry = createBuiltInTopicNamingStrategyRegistry(),
) {
  const parsed = oracleDefinition.parse(config);
  const databaseUrl = parsed.getString('database.url');
  const connectString = databaseUrl === undefined
    ? `${requiredString(parsed, 'database.hostname')}:${parsed.getInt('database.port') ?? 1528}/${parsed.getString('database.pdb.name') ?? requiredString(parsed, 'database.dbname')}`
    : oracleConnectStringFromDatabaseUrl(databaseUrl);
  const privilege = parsed.getString('database.privilege');
  const schemaIncludeList = parsed.getList('schema.include.list');
  const schemaExcludeList = parsed.getList('schema.exclude.list');
  const tableIncludeList = parsed.getList('table.include.list');
  const tableExcludeList = parsed.getList('table.exclude.list');
  const signalDataCollectionList = parsed.getList('signal.data.collection');
  const maxTransactionEvents = parsed.getInt('max.transaction.events');
  return {
    connection: {
      connectString,
      ...(parsed.getString('database.user') === undefined ? {} : { user: parsed.getString('database.user')! }),
      ...(parsed.getPassword('database.password') === undefined ? {} : { password: parsed.getPassword('database.password')!.value }),
      ...(parsed.getBoolean('database.external.auth') === undefined ? {} : { externalAuth: parsed.getBoolean('database.external.auth')! }),
      ...(parsed.getString('database.config.dir') === undefined ? {} : { configDir: parsed.getString('database.config.dir')! }),
      ...(parsed.getString('database.wallet.location') === undefined ? {} : { walletLocation: parsed.getString('database.wallet.location')! }),
      ...(parsed.getPassword('database.wallet.password') === undefined ? {} : { walletPassword: parsed.getPassword('database.wallet.password')!.value }),
      ...(parsed.getString('database.connection.class') === undefined ? {} : { connectionClass: parsed.getString('database.connection.class')! }),
      ...(privilege === undefined ? {} : { privilege: privilege as 'SYSDBA' | 'SYSOPER' | 'SYSASM' | 'SYSBACKUP' | 'SYSDG' | 'SYSKM' | 'SYSRAC' }),
    },
    topicPrefix: requiredString(parsed, 'topic.prefix'),
    connectionAdapter: parsed.getString('database.connection.adapter') as 'LogMiner' | 'OLR',
    ...(maxTransactionEvents === undefined ? {} : { maxTransactionEvents }),
    ...(parsed.getString('database.connection.adapter') !== 'OLR' ? {} : {
      openLogReplicator: {
        source: requiredString(parsed, 'openlogreplicator.source'),
        host: requiredString(parsed, 'openlogreplicator.host'),
        port: parsed.getInt('openlogreplicator.port')!,
      },
    }),
    topicNamingStrategy: createTopicNamingStrategyFromParsed(parsed, topicNamingStrategies, TopicNamingStrategyClassName.schema),
    ...relationalSchemaHistoryOptions(config, parsed, requiredString(parsed, 'topic.prefix')),
    snapshotMode: parsed.getString('snapshot.mode') as 'initial' | 'initial_only' | 'always' | 'no_data' | 'recovery' | 'when_needed' | 'configuration_based' | 'custom',
    snapshotter: snapshotters.createFromConfig(config),
    snapshotFetchSize: parsed.getInt('snapshot.fetch.size') ?? 1000,
    queryFetchSize: parsed.getInt('query.fetch.size') ?? 10000,
    queryTimeoutMs: parsed.getInt('database.query.timeout.ms') ?? 600000,
    ...(schemaIncludeList === undefined ? {} : { schemaIncludeList }),
    ...(schemaExcludeList === undefined ? {} : { schemaExcludeList }),
    ...(tableIncludeList === undefined ? {} : { tableIncludeList }),
    ...(tableExcludeList === undefined ? {} : { tableExcludeList }),
    tombstonesOnDelete: parsed.getBoolean('tombstones.on.delete') ?? true,
    includeSchemaChanges: parsed.getBoolean('include.schema.changes') ?? true,
    includeSchemaComments: parsed.getBoolean('include.schema.comments') ?? false,
    intervalHandlingMode: parsed.getString('interval.handling.mode') as 'numeric' | 'string',
    decimalHandlingMode: parsed.getString('decimal.handling.mode') as 'precise' | 'string' | 'double',
    provideTransactionMetadata: parsed.getBoolean('provide.transaction.metadata') ?? false,
    logMiningPollIntervalMs: parsed.getInt('log.mining.poll.interval.ms') ?? 1000,
    ...(signalDataCollectionList === undefined ? {} : { signalDataCollectionList }),
    incrementalSnapshotChunkSize: parsed.getInt('incremental.snapshot.chunk.size') ?? 1024,
    incrementalSnapshotWatermarkingStrategy: (parsed.getString('incremental.snapshot.watermarking.strategy') ??
      'insert_insert') as 'insert_insert' | 'insert_delete',
    ...(customConverterFactoryRegistry === undefined ? {} : { customConverterFactoryRegistry }),
  };
}

function oracleConnectStringFromDatabaseUrl(databaseUrl: string): string {
  const configured = databaseUrl.trim();
  if (configured.length === 0) {
    throw new ConfigurationError('database.url must be a non-empty Oracle connection string');
  }
  if (!/^jdbc:/i.test(configured)) return configured;

  const jdbcPrefix = /^jdbc:(?:oracle:)?(?:thin|oci)(?::thin)?:@/i;
  const prefix = configured.match(jdbcPrefix)?.[0];
  if (prefix === undefined) {
    throw new ConfigurationError('database.url must use an Oracle JDBC connection URL');
  }
  let connectString = configured.slice(prefix.length).trim();
  if (connectString.length === 0) {
    throw new ConfigurationError('Oracle JDBC URL must include a connection string after @');
  }
  if (connectString.includes('?')) {
    throw new ConfigurationError('Oracle JDBC URL query options must be configured through Oracle Net or node-oracledb settings');
  }
  if (connectString.startsWith('//')) connectString = connectString.slice(2);

  const sid = connectString.match(/^(\[[^\]]+\]|[^:/()\s]+):(\d+):([^:/()\s]+)$/);
  if (sid !== null) {
    const host = sid[1]!.startsWith('[') ? sid[1]!.slice(1, -1) : sid[1]!;
    return `(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=${host})(PORT=${sid[2]}))(CONNECT_DATA=(SID=${sid[3]})))`;
  }
  return connectString;
}

function sqlServerDatabase(parsed: Configuration): string {
  const names = parsed.getList('database.names') ?? [];
  const single = parsed.getString('database.dbname');
  const databases = new Set([...names, ...(single === undefined ? [] : [single])]);
  if (databases.size === 1) return [...databases][0]!;
  throw new ConfigurationError(databases.size === 0
    ? 'database.names must name the SQL Server database to capture'
    : `One SQL Server connector captures one database, but database.names and database.dbname name ${databases.size}; ` +
      'run one connector for each database');
}

function sqlServerOptions(
  config: ConnectorConfig,
  snapshotters: SnapshotterRegistry,
  customConverterFactoryRegistry?: CustomConverterFactoryRegistry,
  topicNamingStrategies: TopicNamingStrategyRegistry = createBuiltInTopicNamingStrategyRegistry(),
) {
  const parsed = sqlServerDefinition.parse(config);
  const tableIncludeList = parsed.getList('table.include.list');
  const tableExcludeList = parsed.getList('table.exclude.list');
  const signalDataCollectionList = parsed.getList('signal.data.collection');
  const maxTransactionEvents = parsed.getInt('max.transaction.events');
  return {
    connection: {
      server: requiredString(parsed, 'database.hostname'),
      port: parsed.getInt('database.port') ?? 1433,
      user: requiredString(parsed, 'database.user'),
      ...(parsed.getPassword('database.password') === undefined ? {} : { password: parsed.getPassword('database.password')!.value }),
      database: sqlServerDatabase(parsed),
      options: {
        encrypt: parsed.getBoolean('database.encrypt') ?? true,
        trustServerCertificate: parsed.getBoolean('database.trust.server.certificate') ?? false,
      },
    },
    topicPrefix: requiredString(parsed, 'topic.prefix'),
    topicNamingStrategy: createTopicNamingStrategyFromParsed(
      parsed,
      topicNamingStrategies,
      TopicNamingStrategyClassName.schema,
      true,
    ),
    ...relationalSchemaHistoryOptions(config, parsed, requiredString(parsed, 'topic.prefix')),
    snapshotMode: parsed.getString('snapshot.mode') as 'initial' | 'initial_only' | 'no_data' | 'always' | 'never' | 'recovery' | 'when_needed' | 'when_needed_no_data' | 'configuration_based' | 'custom',
    snapshotter: snapshotters.createFromConfig(config),
    snapshotIsolationMode: parsed.getString('snapshot.isolation.mode') as 'snapshot' | 'repeatable_read' | 'read_committed' | 'read_uncommitted' | 'exclusive',
    dataQueryMode: parsed.getString('data.query.mode') as 'direct' | 'function',
    streamingFetchSize: parsed.getInt('streaming.fetch.size') ?? 0,
    snapshotFetchSize: parsed.getInt('snapshot.fetch.size') ?? 1000,
    ...(maxTransactionEvents === undefined ? {} : { maxTransactionEvents }),
    reconnect: { maxRetries: configuredRetries(parsed) },
    ...(tableIncludeList === undefined ? {} : { tableIncludeList }),
    ...(tableExcludeList === undefined ? {} : { tableExcludeList }),
    tombstonesOnDelete: parsed.getBoolean('tombstones.on.delete') ?? true,
    provideTransactionMetadata: parsed.getBoolean('provide.transaction.metadata') ?? false,
    includeSchemaChanges: parsed.getBoolean('include.schema.changes') ?? true,
    includeSchemaComments: parsed.getBoolean('include.schema.comments') ?? false,
    ...(signalDataCollectionList === undefined ? {} : { signalDataCollectionList }),
    incrementalSnapshotChunkSize: parsed.getInt('incremental.snapshot.chunk.size') ?? 1024,
    incrementalSnapshotWatermarkingStrategy: (parsed.getString('incremental.snapshot.watermarking.strategy') ??
      'insert_insert') as 'insert_insert' | 'insert_delete',
    incrementalSnapshotOptionRecompile: parsed.getBoolean('incremental.snapshot.option.recompile') ?? false,
    ...(customConverterFactoryRegistry === undefined ? {} : { customConverterFactoryRegistry }),
  };
}

/** Connect counts retries from 0 and uses -1 for no limit. */
function configuredRetries(config: Configuration): number {
  const retries = config.getInt('errors.max.retries') ?? -1;
  return retries < 0 ? Number.POSITIVE_INFINITY : retries;
}

function stringField(name: string, documentation: string, required = false): ConfigFieldDefinition {
  return {
    name,
    type: 'string',
    ...(required ? { required: true, validator: ConfigValidators.nonEmptyString } : {}),
    importance: required ? 'high' : 'medium',
    documentation,
  };
}

function createTopicNamingStrategyFromParsed(
  config: Configuration,
  registry: TopicNamingStrategyRegistry,
  defaultStrategy: string,
  multiPartitionMode = false,
): TopicNamingStrategy {
  const properties = {
    ...config.toObject({ redactSensitive: false }),
    multiPartitionMode,
  };
  const name = config.getString('topic.naming.strategy') ?? defaultStrategy;
  return registry.create(name, properties);
}

function booleanField(name: string, documentation: string, defaultValue: boolean): ConfigFieldDefinition {
  return { name, type: 'boolean', defaultValue, importance: 'medium', documentation };
}

function requiredString(config: Configuration, name: string): string {
  const value = config.getString(name);
  if (value === undefined || value.trim().length === 0) throw new TypeError(`${name} is required`);
  return value;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
