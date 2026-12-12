export {
  elasticsearchSinkConfigDefinition,
  normalizeElasticsearchOptions,
  type ElasticsearchEventFormat,
  type ElasticsearchPrimaryKeyMode,
  type ElasticsearchResourceType,
  type ElasticsearchTombstoneMode,
  type ElasticsearchTruncateMode,
  type ElasticsearchWriteMethod,
  type NormalizedElasticsearchOptions,
} from './config.js';
export {
  createElasticsearchClient,
  elasticsearchClientOptions,
  ElasticsearchDocumentWriter,
  type ElasticsearchBulkClient,
  type ElasticsearchClientFactory,
} from './client.js';
export {
  resolveElasticsearchSinkOperation,
  type ElasticsearchSinkOperation,
} from './records.js';
export {
  ElasticsearchSinkConnector,
  type ElasticsearchSinkConnectorConstructionOptions,
} from './sink-connector.js';
export { ElasticsearchServerSink, type ElasticsearchServerRecord } from './server-sink.js';
