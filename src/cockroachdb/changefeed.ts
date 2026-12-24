import { readFileSync } from 'node:fs';
import { ConnectDataError } from '../connect/data.js';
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
  const withOptions = new Map<string, string | null>();
  if (options.sinkType === 'kafka') withOptions.set('full_table_name', null);
  withOptions.set('envelope', 'enriched');
  withOptions.set('format', 'json');
  const scan = initialScanOverride === undefined
    ? initialScan(options.snapshotMode, snapshotCompleted)
    : initialScanOverride;
  // CockroachDB rejects resolved, updated, and diff together with initial_scan = 'only'.
  if (scan !== 'only') {
    withOptions.set('resolved', options.resolvedInterval);
    withOptions.set('updated', null);
    if (options.includeDiff) withOptions.set('diff', null);
  }
  if (scan !== null) withOptions.set('initial_scan', scan);
  if (options.enrichedProperties !== undefined && options.enrichedProperties.trim().length > 0) {
    withOptions.set('enriched_properties', options.enrichedProperties);
  }
  if (cursor !== null && cursor !== 'initial' && cursor !== 'now') withOptions.set('cursor', cursor);
  if (options.sinkType === 'kafka' && options.kafkaSinkConfig !== undefined && options.kafkaSinkConfig.trim().length > 0) {
    withOptions.set('kafka_sink_config', options.kafkaSinkConfig);
  }
  for (const [name, value] of parseCockroachChangefeedOptions(options.sinkOptions)) withOptions.set(name, value);
  clauses.push(`WITH ${[...withOptions]
    .map(([name, value]) => value === null ? name : `${name} = '${quoteLiteral(value)}'`)
    .join(', ')}`);
  return clauses.join(' ');
}

/** Reads the comma-separated `name=value` pairs of cockroachdb.changefeed.sink.options. */
export function parseCockroachChangefeedOptions(text: string | undefined): ReadonlyMap<string, string | null> {
  const options = new Map<string, string | null>();
  if (text === undefined || text.trim().length === 0) return options;
  const pattern = /\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:=\s*(?:'((?:[^']|'')*)'|([^,']*?)))?\s*(?:,|$)/y;
  while (pattern.lastIndex < text.length) {
    const position = pattern.lastIndex;
    const match = pattern.exec(text);
    if (match === null) {
      throw new ConnectDataError(`cockroachdb.changefeed.sink.options is invalid near '${text.slice(position).trim()}'`);
    }
    const name = match[1]!.toLowerCase();
    if (['envelope', 'format', 'cursor', 'initial_scan', 'full_table_name'].includes(name)) {
      throw new ConnectDataError(`cockroachdb.changefeed.sink.options must not set ${name}; the connector controls it`);
    }
    // One event per column family would look like a row with missing columns.
    if (name === 'split_column_families') continue;
    options.set(name, match[2]?.replaceAll("''", "'") ?? match[3] ?? null);
  }
  return options;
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
