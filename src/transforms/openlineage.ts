/// <reference lib="esnext.disposable" preserve="true" />
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { ConnectDataError, Schema } from '../connect/data.js';
import type { ConnectRecord, RecordHeader } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

const CACHE_SIZE = 64;
const PRODUCER = 'https://github.com/debezium/debezium/tree/main/debezium-openlineage';
const RUN_EVENT_SCHEMA = 'https://openlineage.io/spec/1-0-5/OpenLineage.json#/definitions/RunEvent';
const HEADER_PREFIX = '__debezium.context.';

export interface OpenLineageConnectorContext {
  readonly connectorLogicalName: string;
  readonly connectorName: string;
  readonly taskId: string;
  readonly runId: string;
}

export type OpenLineageRunEvent = Readonly<Record<string, unknown>>;

export interface OpenLineageEmitter {
  emit(event: OpenLineageRunEvent): void | Promise<void>;
  close(): void | Promise<void>;
}

export type OpenLineageEmitterFactory = (
  config: Readonly<Record<string, unknown>>,
  context: OpenLineageConnectorContext,
) => OpenLineageEmitter;

/** Emits OpenLineage RUNNING events when a topic or its value schema is first observed. */
export class OpenLineage<R extends ConnectRecord<R>> implements Transformation<R> {
  private config: Readonly<Record<string, unknown>> = Object.freeze({});
  private readonly topics = new Map<string, true>();
  private readonly schemas = new Map<Schema | null, true>();
  private emitter: OpenLineageEmitter | undefined;
  private connectorContext: OpenLineageConnectorContext | undefined;
  private pending = Promise.resolve();
  private emissionFailure: unknown;
  private closed = false;

  constructor(
    config: Readonly<Record<string, unknown>> = {},
    private readonly emitterFactory: OpenLineageEmitterFactory | null = null,
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.config = Object.freeze({ ...config });
  }

  apply(record: R): R {
    if (this.closed) throw new ConnectDataError('OpenLineage transformation is closed');
    if (shouldSkip(record)) return record;

    const topic = record.topic;
    const newTopic = topic !== null && !this.topics.has(topic);
    const schema = record.valueSchema;
    const newSchema = !this.schemas.has(schema);
    if (topic !== null && newTopic) insertBounded(this.topics, topic);
    if (newSchema) insertBounded(this.schemas, schema);
    if ((!newTopic && !newSchema) || topic === null || !this.isEnabled()) return record;

    this.connectorContext ??= connectorContext(record.headers, this.config);
    this.emitter ??= this.emitterFactory === null
      ? createDefaultEmitter(this.config)
      : this.emitterFactory(this.config, this.connectorContext);
    const event = createRunningEvent(topic, schema, this.config, this.connectorContext);
    this.pending = this.pending.then(() => Promise.resolve(this.emitter!.emit(event)))
      .catch((error: unknown) => { this.emissionFailure ??= error; });
    return record;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.pending;
    await this.emitter?.close();
    if (this.emissionFailure !== undefined) {
      console.error('Failed to emit an OpenLineage event', this.emissionFailure);
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private isEnabled(): boolean {
    const configured = readOptionalBoolean(this.config['openlineage.integration.enabled']);
    if (configured === false) return false;
    return configured === true || this.emitterFactory !== null || hasHttpEndpoint(this.config);
  }
}

class HttpOpenLineageEmitter implements OpenLineageEmitter {
  private readonly headers: Readonly<Record<string, string>>;

  constructor(private readonly options: HttpOpenLineageConfig) {
    this.headers = Object.freeze({
      'content-type': 'application/json',
      ...(options.apiKey === undefined ? {} : { authorization: `Bearer ${options.apiKey}` }),
      ...options.headers,
    });
  }

  async emit(event: OpenLineageRunEvent): Promise<void> {
    const response = await fetch(this.options.url, {
      method: 'POST',
      headers: this.headers,
      body: JSON.stringify(event),
      ...(this.options.timeoutMs === undefined ? {} : { signal: AbortSignal.timeout(this.options.timeoutMs) }),
    });
    if (!response.ok) {
      const responseText = await response.text().catch(() => '');
      throw new ConnectDataError(`OpenLineage endpoint returned HTTP ${response.status}${responseText ? `: ${responseText}` : ''}`);
    }
  }

  close(): void {}
}

class ConsoleOpenLineageEmitter implements OpenLineageEmitter {
  emit(event: OpenLineageRunEvent): void {
    console.log(JSON.stringify(event));
  }

  close(): void {}
}

interface HttpOpenLineageConfig {
  readonly url: string;
  readonly apiKey?: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly timeoutMs?: number;
}

function createRunningEvent(
  topic: string,
  schema: Schema | null,
  config: Readonly<Record<string, unknown>>,
  context: OpenLineageConnectorContext,
): OpenLineageRunEvent {
  const fields = schema?.type === 'struct' ? schema.fields.map((field) => fieldDefinition(field.name, field.schema)) : [];
  const bootstrap = readString(config['openlineage.integration.dataset.kafka.bootstrap.servers']) ??
    readString(config['schema.history.internal.kafka.bootstrap.servers'])?.split(',')[0]?.trim() ?? 'unknown:unknown';
  const description = readString(config['openlineage.integration.job.description']) ??
    `Debezium CDC job for ${context.connectorLogicalName}`;
  const tags = parsePairs(config['openlineage.integration.job.tags'], 'openlineage.integration.job.tags');
  const owners = parsePairs(config['openlineage.integration.job.owners'], 'openlineage.integration.job.owners');
  const jobFacets: Record<string, unknown> = {
    documentation: facet({ description }),
    jobType: facet({ processingType: 'STREAMING', integration: 'DEBEZIUM', jobType: 'TASK' }),
  };
  if (tags.length > 0) jobFacets.tags = facet({ tags: tags.map(([key, value]) => ({ key, value, source: 'CONFIG' })) });
  if (owners.length > 0) jobFacets.ownership = facet({ owners: owners.map(([name, type]) => ({ name, type })) });

  return Object.freeze({
    eventType: 'RUNNING',
    eventTime: new Date().toISOString(),
    producer: PRODUCER,
    schemaURL: RUN_EVENT_SCHEMA,
    run: {
      runId: context.runId,
      facets: {
        processing_engine: facet({ name: 'Debezium', version: 'N/A', openlineageAdapterVersion: 'N/A' }),
      },
    },
    job: {
      namespace: readString(config['openlineage.integration.job.namespace']) ?? context.connectorLogicalName,
      name: `${context.connectorLogicalName}.${context.taskId}`,
      facets: jobFacets,
    },
    inputs: [],
    outputs: [{
      namespace: `kafka://${bootstrap}`,
      name: topic,
      facets: {
        schema: facet({ fields }),
        datasetType: facet({ datasetType: 'STREAM', datasetKind: '' }),
      },
    }],
  });
}

function fieldDefinition(name: string, schema: Schema): Readonly<Record<string, unknown>> {
  const nested = schema.type === 'struct' ? schema.fields.map((field) => fieldDefinition(field.name, field.schema)) : [];
  return Object.freeze({
    name,
    type: schema.type.toUpperCase(),
    ...(schema.doc === undefined ? {} : { description: schema.doc }),
    ...(nested.length === 0 ? {} : { fields: nested }),
  });
}

function facet(fields: Readonly<Record<string, unknown>>): Readonly<Record<string, unknown>> {
  return Object.freeze({ ...fields, _producer: PRODUCER, _schemaURL: 'https://openlineage.io/spec/1-0-5/OpenLineage.json' });
}

function connectorContext(
  headers: readonly RecordHeader[],
  config: Readonly<Record<string, unknown>>,
): OpenLineageConnectorContext {
  const headerValues = new Map<string, unknown>();
  for (const header of headers) if (header.key.startsWith(HEADER_PREFIX)) headerValues.set(header.key, header.value);
  const topicPrefix = readString(config['topic.prefix']) ?? readString(config['name']) ?? 'unknown';
  const connectorLogicalName = headerString(headerValues, 'connectorLogicalName') ?? topicPrefix;
  const connectorName = headerString(headerValues, 'connectorName') ??
    readString(config['connector.class']) ?? readString(config['connector.name']) ?? 'unknown';
  const taskId = headerString(headerValues, 'taskId') ?? readString(config['task.id']) ?? '0';
  const runId = headerString(headerValues, 'runId') ?? readString(config['openlineage.integration.run.id']) ?? randomUUID();
  return Object.freeze({ connectorLogicalName, connectorName, taskId, runId });
}

function headerString(values: ReadonlyMap<string, unknown>, name: string): string | null {
  const value = values.get(`${HEADER_PREFIX}${name}`);
  return typeof value === 'string' ? value : null;
}

function shouldSkip<R extends ConnectRecord<R>>(record: R): boolean {
  if (record.value === null || record.valueSchema?.name === undefined) return false;
  const name = record.valueSchema.name.toLowerCase();
  return name.includes('schemachange') || name.includes('notification') || name.includes('heartbeat');
}

function insertBounded<K>(map: Map<K, true>, key: K): void {
  map.set(key, true);
  if (map.size > CACHE_SIZE) map.delete(map.keys().next().value as K);
}

function hasHttpEndpoint(config: Readonly<Record<string, unknown>>): boolean {
  return readString(config['openlineage.integration.url']) !== null ||
    readString(config['openlineage.url']) !== null || process.env.OPENLINEAGE_URL !== undefined;
}

function createDefaultEmitter(config: Readonly<Record<string, unknown>>): OpenLineageEmitter {
  const filePath = readString(config['openlineage.integration.config.file.path']);
  const fileConfig = filePath === null ? {} : readLineageConfigFile(filePath);
  const fileTransport = getNestedRecord(fileConfig, 'transport');
  const transportType = readString(fileTransport.type)?.toLowerCase() ?? 'http';
  if (transportType === 'console') return new ConsoleOpenLineageEmitter();
  if (transportType !== 'http') {
    throw new ConnectDataError(`OpenLineage transport '${transportType}' is not supported by the built-in emitter`);
  }
  return new HttpOpenLineageEmitter(resolveHttpConfig(config, fileTransport));
}

function resolveHttpConfig(
  config: Readonly<Record<string, unknown>>,
  fileTransport: Readonly<Record<string, unknown>>,
): HttpOpenLineageConfig {
  const rawUrl = readString(config['openlineage.integration.url']) ??
    readString(config['openlineage.url']) ?? process.env.OPENLINEAGE_URL ??
    readString(fileTransport.url);
  if (rawUrl === null) throw new ConnectDataError('OpenLineage is enabled but no OpenLineage URL is configured');

  const endpoint = readString(config['openlineage.integration.endpoint']) ?? process.env.OPENLINEAGE_ENDPOINT ??
    readString(fileTransport.endpoint) ?? '/api/v1/lineage';
  const url = new URL(rawUrl);
  if (!url.pathname.endsWith('/api/v1/lineage')) {
    const suffix = endpoint.startsWith('/') ? endpoint : `/${endpoint}`;
    url.pathname = `${url.pathname.replace(/\/$/, '')}${suffix}`.replace(/\/{2,}/g, '/');
  }
  const rawHeaders = readString(config['openlineage.integration.headers']);
  const fileHeaders = getNestedRecord(fileTransport, 'headers');
  let headers: Readonly<Record<string, string>> = Object.freeze(
    Object.fromEntries(Object.entries(fileHeaders).filter((entry): entry is [string, string] => typeof entry[1] === 'string')),
  );
  if (rawHeaders !== null) {
    let parsed: unknown;
    try { parsed = JSON.parse(rawHeaders) as unknown; } catch (error) {
      throw new ConnectDataError('openlineage.integration.headers must be a JSON object', { cause: error });
    }
    if (!isRecord(parsed) || Object.values(parsed).some((value) => typeof value !== 'string')) {
      throw new ConnectDataError('openlineage.integration.headers must be a string-valued JSON object');
    }
    headers = Object.freeze(parsed as Record<string, string>);
  }
  const timeoutValue = readNumber(config['openlineage.integration.timeout.ms']);
  const auth = getNestedRecord(fileTransport, 'auth');
  const apiKey = readString(config['openlineage.integration.api.key']) ?? process.env.OPENLINEAGE_API_KEY ??
    readString(auth.apiKey) ?? readString(auth.api_key);
  return Object.freeze({ url: url.toString(), headers, ...(apiKey === null ? {} : { apiKey }),
    ...(timeoutValue === null ? {} : { timeoutMs: timeoutValue }) });
}

function readLineageConfigFile(path: string): Readonly<Record<string, unknown>> {
  let contents: string;
  try { contents = readFileSync(path, 'utf8'); } catch (error) {
    throw new ConnectDataError(`Could not read OpenLineage config file '${path}'`, { cause: error });
  }
  try {
    const parsed: unknown = JSON.parse(contents);
    if (isRecord(parsed)) return parsed;
  } catch {}
  return parseSimpleYaml(contents);
}

function parseSimpleYaml(contents: string): Readonly<Record<string, unknown>> {
  const root: Record<string, unknown> = {};
  const stack: Array<{ indent: number; value: Record<string, unknown> }> = [{ indent: -1, value: root }];
  for (const line of contents.split(/\r?\n/)) {
    if (line.trim().length === 0 || line.trimStart().startsWith('#')) continue;
    const indent = line.length - line.trimStart().length;
    const separator = line.indexOf(':', indent);
    if (separator < 0) continue;
    const key = line.slice(indent, separator).trim();
    if (key.length === 0) continue;
    let valueText = stripYamlComment(line.slice(separator + 1).trim());
    while (stack.length > 1 && indent <= stack[stack.length - 1]!.indent) stack.pop();
    const parent = stack[stack.length - 1]!.value;
    if (valueText.length === 0) {
      const nested: Record<string, unknown> = {};
      parent[key] = nested;
      stack.push({ indent, value: nested });
      continue;
    }
    if ((valueText.startsWith('"') && valueText.endsWith('"')) ||
      (valueText.startsWith("'") && valueText.endsWith("'"))) valueText = valueText.slice(1, -1);
    parent[key] = valueText.replace(/\$\{([A-Z0-9_]+)\}/g, (_match, variable: string) => process.env[variable] ?? '');
  }
  return Object.freeze(root);
}

function stripYamlComment(value: string): string {
  let quote = '';
  for (let index = 0; index < value.length; index++) {
    const char = value[index]!;
    if ((char === '"' || char === "'") && (index === 0 || value[index - 1] !== '\\')) {
      quote = quote === char ? '' : quote.length === 0 ? char : quote;
    } else if (char === '#' && quote.length === 0 && (index === 0 || /\s/.test(value[index - 1]!))) {
      return value.slice(0, index).trimEnd();
    }
  }
  return value;
}

function getNestedRecord(value: Readonly<Record<string, unknown>>, key: string): Readonly<Record<string, unknown>> {
  const nested = value[key];
  return isRecord(nested) ? nested : Object.freeze({});
}

function parsePairs(value: unknown, name: string): readonly (readonly [string, string])[] {
  const text = readString(value);
  if (text === null || text.trim().length === 0) return [];
  return Object.freeze(text.split(',').map((entry) => {
    const separator = entry.indexOf('=');
    if (separator < 1) throw new ConnectDataError(`${name} entries must use key=value format`);
    return Object.freeze([entry.slice(0, separator).trim(), entry.slice(separator + 1).trim()] as const);
  }));
}

function readString(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== 'string') throw new ConnectDataError('OpenLineage configuration values must be strings');
  return value;
}

function readOptionalBoolean(value: unknown): boolean | null {
  if (value === undefined || value === null) return null;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && ['true', 'false'].includes(value.trim().toLowerCase())) return value.trim().toLowerCase() === 'true';
  throw new ConnectDataError('openlineage.integration.enabled must be true or false');
}

function readNumber(value: unknown): number | null {
  if (value === undefined || value === null) return null;
  const parsed = typeof value === 'number' ? value : typeof value === 'string' ? Number(value) : Number.NaN;
  if (!Number.isSafeInteger(parsed) || parsed < 1) throw new ConnectDataError('openlineage.integration.timeout.ms must be a positive integer');
  return parsed;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
