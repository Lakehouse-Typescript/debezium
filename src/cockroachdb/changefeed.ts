import { readFileSync } from 'node:fs';
import type { NormalizedCockroachDbConnectorOptions } from './config.js';

export interface CockroachTableId {
  readonly database: string;
  readonly schema: string;
  readonly table: string;
}

export function cockroachTableKey(table: CockroachTableId): string {
  return `${table.database}.${table.schema}.${table.table}`;
}

export function cockroachTopicName(options: NormalizedCockroachDbConnectorOptions, table: CockroachTableId): string {
  return `${options.topicPrefix}.${cockroachTableKey(table)}`;
}

export function cockroachSinkTopicName(options: NormalizedCockroachDbConnectorOptions, table: CockroachTableId): string {
  return `${resolvedSinkTopicPrefix(options)}${cockroachTableKey(table)}`;
}

export function cockroachSinkTopicPrefix(options: NormalizedCockroachDbConnectorOptions): string {
  return resolvedSinkTopicPrefix(options);
}

export function buildCockroachChangefeedQuery(
  options: NormalizedCockroachDbConnectorOptions,
  tables: readonly CockroachTableId[],
  cursor: string | null,
  snapshotCompleted: boolean,
  initialScanOverride?: 'yes' | 'no' | 'only' | null,
): string {
  if (tables.length === 0) throw new TypeError('A CockroachDB changefeed requires at least one table');
  const names = tables.map((table) => [table.database, table.schema, table.table].map(quoteIdentifier).join('.')).join(', ');
  const clauses = [`CREATE CHANGEFEED FOR TABLE ${names}`];
  if (options.sinkType === 'kafka') {
    const sinkUri = withSinkTlsParams(withTopicPrefix(options.sinkUri!, resolvedSinkTopicPrefix(options)), options);
    clauses.push(`INTO '${quoteLiteral(sinkUri)}'`);
  }
  const withOptions: string[] = [];
  if (options.sinkType === 'kafka') withOptions.push('full_table_name');
  withOptions.push("envelope = 'enriched'");
  withOptions.push("format = 'json'");
  withOptions.push(`resolved = '${quoteLiteral(options.resolvedInterval)}'`);
  const scan = initialScanOverride === undefined
    ? initialScan(options.snapshotMode, snapshotCompleted)
    : initialScanOverride;
  if (scan !== null) withOptions.push(`initial_scan = '${scan}'`);
  if (options.includeUpdated) withOptions.push('updated');
  if (options.includeDiff) withOptions.push('diff');
  if (options.enrichedProperties !== undefined && options.enrichedProperties.trim().length > 0) {
    withOptions.push(`enriched_properties = '${quoteLiteral(options.enrichedProperties)}'`);
  }
  if (cursor !== null && cursor !== 'initial' && cursor !== 'now' && options.snapshotMode !== 'always') {
    withOptions.push(`cursor = '${quoteLiteral(cursor)}'`);
  }
  if (options.sinkOptions !== undefined && options.sinkOptions.trim().length > 0) {
    withOptions.push(quoteLiteral(options.sinkOptions));
  }
  if (options.sinkType === 'kafka' && options.kafkaSinkConfig !== undefined && options.kafkaSinkConfig.trim().length > 0) {
    withOptions.push(`kafka_sink_config='${quoteLiteral(options.kafkaSinkConfig)}'`);
  }
  clauses.push(`WITH ${withOptions.join(', ')}`);
  return clauses.join(' ');
}

function initialScan(mode: NormalizedCockroachDbConnectorOptions['snapshotMode'], snapshotCompleted: boolean): 'yes' | 'no' | 'only' | null {
  switch (mode) {
    case 'initial_only': return 'only';
    case 'always': return 'yes';
    case 'no_data':
    case 'never': return 'no';
    case 'initial':
    case 'when_needed': return snapshotCompleted ? 'no' : 'yes';
    case 'configuration_based':
    case 'custom': return null;
  }
}

function withTopicPrefix(sinkUri: string, prefix: string): string {
  if (/[?&](?:topic_name|topic_prefix)=/i.test(sinkUri)) {
    throw new TypeError('cockroachdb.changefeed.sink.uri must not set topic_name or topic_prefix; use cockroachdb.changefeed.sink.topic.prefix');
  }
  const separator = sinkUri.includes('?') ? '&' : '?';
  return `${sinkUri}${separator}topic_prefix=${encodeURIComponent(prefix)}`;
}

function resolvedSinkTopicPrefix(options: NormalizedCockroachDbConnectorOptions): string {
  const configured = options.sinkTopicPrefix?.trim();
  return configured === undefined || configured.length === 0 ? `${options.topicPrefix}.` : configured;
}

function withSinkTlsParams(sinkUri: string, options: NormalizedCockroachDbConnectorOptions): string {
  const files = [options.sinkTlsCaCertFile, options.sinkTlsClientCertFile, options.sinkTlsClientKeyFile];
  if (files.every((file) => file === undefined || file.length === 0)) return sinkUri;
  const cleaned = stripQueryParams(sinkUri, new Set(['ca_cert', 'client_cert', 'client_key', 'tls_enabled']));
  const params: string[] = [];
  const ca = readBase64(options.sinkTlsCaCertFile);
  const cert = readBase64(options.sinkTlsClientCertFile);
  const key = readBase64(options.sinkTlsClientKeyFile);
  if (ca !== undefined) params.push(`ca_cert=${encodeURIComponent(ca)}`);
  if (cert !== undefined) params.push(`client_cert=${encodeURIComponent(cert)}`);
  if (key !== undefined) params.push(`client_key=${encodeURIComponent(key)}`);
  params.push('tls_enabled=true');
  return `${cleaned}${cleaned.includes('?') ? '&' : '?'}${params.join('&')}`;
}

function stripQueryParams(uri: string, excluded: ReadonlySet<string>): string {
  const hashIndex = uri.indexOf('#');
  const fragment = hashIndex < 0 ? '' : uri.slice(hashIndex);
  const withoutFragment = hashIndex < 0 ? uri : uri.slice(0, hashIndex);
  const queryIndex = withoutFragment.indexOf('?');
  if (queryIndex < 0) return uri;
  const base = withoutFragment.slice(0, queryIndex);
  const query = withoutFragment.slice(queryIndex + 1).split('&').filter((parameter) => {
    const name = parameter.split('=', 1)[0] ?? '';
    try { return !excluded.has(decodeURIComponent(name).toLowerCase()); } catch { return true; }
  }).join('&');
  return `${base}${query.length === 0 ? '' : `?${query}`}${fragment}`;
}

function readBase64(path: string | undefined): string | undefined {
  if (path === undefined || path.length === 0) return undefined;
  return readFileSync(path).toString('base64');
}

function quoteIdentifier(value: string): string {
  return `"${value.replaceAll('"', '""')}"`;
}

function quoteLiteral(value: string): string {
  return value.replaceAll("'", "''");
}
