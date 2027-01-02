/// <reference lib="esnext.disposable" preserve="true" />
import { optionalDependency } from '../core/optional-dependency.js';
import type { ClientOptions } from '@elastic/elasticsearch';
import { ConnectDataError } from '../connect/data.js';
import type { NormalizedElasticsearchOptions } from './config.js';
import { isObject } from './json-values.js';
import { resolveElasticsearchSinkOperation, type ElasticsearchSinkOperation } from './records.js';
import type { SinkRecord } from '../connect/sink-record.js';

const optionalElasticElasticsearch = optionalDependency<typeof import('@elastic/elasticsearch')>('@elastic/elasticsearch');

export interface ElasticsearchBulkClient {
  bulk(request: { readonly operations: readonly unknown[]; readonly refresh?: boolean | 'wait_for'; readonly pipeline?: string }): Promise<unknown>;
  close(): Promise<void>;
  indices: {
    exists(request: { readonly index: string }): Promise<unknown>;
    refresh?(request: { readonly index: string }): Promise<unknown>;
    create(request: { readonly index: string; readonly mappings?: Readonly<Record<string, unknown>> }): Promise<unknown>;
    delete(request: { readonly index: string }): Promise<unknown>;
    createDataStream?(request: { readonly name: string }): Promise<unknown>;
    putIndexTemplate?(request: {
      readonly name: string;
      readonly index_patterns: readonly string[];
      readonly data_stream: Readonly<Record<string, never>>;
      readonly template: Readonly<Record<string, unknown>>;
    }): Promise<unknown>;
    deleteDataStream?(request: { readonly name: string }): Promise<unknown>;
  };
  deleteByQuery?(request: { readonly index: string; readonly query: Readonly<Record<string, unknown>>; readonly refresh?: boolean; readonly conflicts?: 'abort' }): Promise<unknown>;
}

export type ElasticsearchClientFactory = (options: ClientOptions) => ElasticsearchBulkClient;

export function createElasticsearchClient(options: NormalizedElasticsearchOptions): ElasticsearchBulkClient {
  return new optionalElasticElasticsearch.Client(elasticsearchClientOptions(options)) as unknown as ElasticsearchBulkClient;
}

export function elasticsearchClientOptions(options: NormalizedElasticsearchOptions): ClientOptions {
  return {
    ...(options.connectionUrl === undefined ? {} : { node: options.connectionUrl }),
    ...(options.cloudId === undefined ? {} : { cloud: { id: options.cloudId } }),
    requestTimeout: options.requestTimeoutMs,
    maxRetries: 0,
    enableMetaHeader: true,
    ...(options.username !== undefined && options.password !== undefined
      ? { auth: { username: options.username, password: options.password } }
      : options.apiKey !== undefined
        ? { auth: { apiKey: options.apiKey } }
        : options.bearerToken !== undefined
          ? { auth: { bearer: options.bearerToken } }
          : {}),
    ...(options.tlsCa === undefined && options.tlsRejectUnauthorized
      ? {}
      : { tls: {
        ...(options.tlsCa === undefined ? {} : { ca: options.tlsCa }),
        rejectUnauthorized: options.tlsRejectUnauthorized,
      } }),
  };
}

interface WriteAction {
  readonly lines: readonly unknown[];
  readonly resultKey: string;
  readonly resource: string;
  readonly dedupKey: string | undefined;
  readonly operation: ElasticsearchSinkOperation;
}

interface BulkItemResult {
  readonly status?: number;
  readonly error?: { readonly type?: string; readonly reason?: string };
}

interface BulkResponseLike {
  readonly items?: readonly Readonly<Record<string, BulkItemResult>>[];
}

/** Shared idempotent bulk writer used by the Connect and Server adapters. */
export class ElasticsearchDocumentWriter {
  private readonly ensuredResources = new Set<string>();

  constructor(
    private readonly client: ElasticsearchBulkClient,
    private readonly options: NormalizedElasticsearchOptions,
  ) {}

  async writeBatch(records: readonly SinkRecord[]): Promise<void> {
    let segment: WriteAction[] = [];
    for (const record of records) {
      const operation = resolveElasticsearchSinkOperation(record, this.options);
      if (operation.type === 'skip') continue;
      if (operation.type === 'truncate') {
        await this.sendSegment(segment);
        segment = [];
        await this.truncate(operation.index);
        continue;
      }
      if (operation.type === 'write') await this.ensureResource(operation.index);
      segment.push(toWriteAction(operation));
    }
    await this.sendSegment(segment);
  }

  async close(): Promise<void> {
    await this.client.close();
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async ensureResource(name: string): Promise<void> {
    if (!this.options.resourceAutoCreate || this.ensuredResources.has(name)) return;
    if (this.options.resourceType === 'data_stream') {
      if (this.client.indices.createDataStream === undefined) {
        throw new ConnectDataError('The configured Elasticsearch client does not support data stream creation');
      }
      if (this.client.indices.putIndexTemplate === undefined) {
        throw new ConnectDataError('The configured Elasticsearch client does not support index templates for data streams');
      }
      await this.client.indices.putIndexTemplate({
        name: 'debezium-' + name,
        index_patterns: [name],
        data_stream: {},
        template: { mappings: { dynamic: true } },
      });
      try {
        await this.client.indices.createDataStream({ name });
      } catch (error) {
        if (!isAlreadyExists(error)) throw error;
      }
      this.ensuredResources.add(name);
      return;
    }
    const exists = await this.request(() => this.client.indices.exists({ index: name }));
    if (exists === true || isObjectWithBoolean(exists, 'body', true)) {
      this.ensuredResources.add(name);
      return;
    }
    try {
      await this.client.indices.create({ index: name, mappings: { dynamic: true } });
    } catch (error) {
      if (!isAlreadyExists(error)) throw error;
    }
    this.ensuredResources.add(name);
  }

  private async truncate(name: string): Promise<void> {
    if (!isAllowedResource(name, this.options.truncateAllowedResources)) {
      throw new ConnectDataError('Truncate is not allowed for Elasticsearch resource ' + name);
    }
    if (this.options.truncateMode === 'delete_by_query') {
      if (this.client.deleteByQuery === undefined) throw new ConnectDataError('The configured Elasticsearch client does not support delete_by_query');
      try {
        // The query only finds documents that are visible to searches, which the latest writes are not yet.
        await this.client.indices.refresh?.({ index: name });
        await this.client.deleteByQuery({ index: name, query: { match_all: {} }, refresh: true, conflicts: 'abort' });
      } catch (error) {
        if (!isNotFound(error)) throw error;
      }
      return;
    }
    if (this.options.truncateMode === 'recreate') {
      if (this.options.resourceType === 'data_stream') {
        if (this.client.indices.deleteDataStream === undefined || this.client.indices.createDataStream === undefined) {
          throw new ConnectDataError('The configured Elasticsearch client does not support data stream recreation');
        }
        await this.client.indices.deleteDataStream({ name });
        await this.client.indices.createDataStream({ name });
        return;
      }
      await this.client.indices.delete({ index: name }).catch((error: unknown) => {
        if (!isNotFound(error)) throw error;
      });
      await this.client.indices.create({ index: name, mappings: { dynamic: true } });
    }
  }

  private async sendSegment(actions: readonly WriteAction[]): Promise<void> {
    if (actions.length === 0) return;
    const deduplicated = deduplicateActions(actions);
    const uncertain = new Set<WriteAction>();
    for (const group of groupByPipeline(deduplicated)) {
      let pending = group;
      for (let attempt = 0; pending.length > 0; attempt++) {
        pending = await this.sendActions(pending, attempt, uncertain);
      }
    }
  }

  /** Repeats a request that did not reach Elasticsearch, was rejected as a whole, or got no response. */
  private async request<T>(send: () => Promise<T>, onRetry?: () => void): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      try {
        return await send();
      } catch (error) {
        if (attempt >= this.options.maxRetries || !isTransientFailure(error)) throw error;
        onRetry?.();
      }
      await delay(retryDelay(attempt, this.options.retryBackoffMs, this.options.retryBackoffMaxMs));
    }
  }

  private async sendActions(
    actions: readonly WriteAction[],
    attempt: number,
    uncertain: Set<WriteAction>,
  ): Promise<WriteAction[]> {
    const pipelines = new Set(actions.flatMap((action) => action.operation.type === 'write' && action.operation.pipeline !== undefined
      ? [action.operation.pipeline]
      : []));
    const pipeline = pipelines.values().next().value as string | undefined;
    const result = await this.request(() => this.client.bulk({
      operations: actions.flatMap((action) => action.lines),
      refresh: this.options.refresh,
      ...(pipeline === undefined ? {} : { pipeline }),
    }), () => actions.forEach((action) => uncertain.add(action))) as BulkResponseLike;
    if (!Array.isArray(result.items) || result.items.length !== actions.length) {
      throw new ConnectDataError('Elasticsearch returned an incomplete bulk response');
    }
    const retry: WriteAction[] = [];
    const retriedKeys = new Set<string>();
    const failures: string[] = [];
    for (let index = 0; index < actions.length; index++) {
      const action = actions[index]!;
      if (action.dedupKey !== undefined && retriedKeys.has(action.dedupKey)) {
        // Repeating only the earlier operation would undo this one.
        retry.push(action);
        continue;
      }
      const item = result.items[index];
      const outcome = item?.[action.resultKey];
      if (outcome === undefined) {
        failures.push('Bulk response omitted ' + action.resultKey + ' for ' + action.resource);
        continue;
      }
      const status = outcome.status ?? 0;
      if (status >= 200 && status < 300) continue;
      if (action.operation.type === 'delete' && status === 404) continue;
      // The document is this record's own when an attempt without a response wrote it, or when its ID is the record's position.
      if (action.resultKey === 'create' && status === 409 &&
        (uncertain.has(action) || (this.options.primaryKeyMode === 'kafka' && action.dedupKey !== undefined))) continue;
      if (isTransientStatus(status) && attempt < this.options.maxRetries) {
        retry.push(action);
        if (action.dedupKey !== undefined) retriedKeys.add(action.dedupKey);
        continue;
      }
      const reason = outcome.error?.reason ?? outcome.error?.type ?? 'HTTP ' + status;
      failures.push(action.resultKey + ' ' + action.resource + ' failed: ' + reason);
    }
    if (failures.length > 0) throw new ConnectDataError('Elasticsearch bulk write failed: ' + failures.join('; '));
    if (retry.length > 0) await delay(retryDelay(attempt, this.options.retryBackoffMs, this.options.retryBackoffMaxMs));
    return retry;
  }
}

function toWriteAction(operation: Exclude<ElasticsearchSinkOperation, { type: 'skip' | 'truncate' }>): WriteAction {
  if (operation.type === 'delete') {
    return Object.freeze({
      lines: Object.freeze([{ delete: { _index: operation.index, _id: operation.id } }]),
      resultKey: 'delete',
      resource: operation.index + '/' + operation.id,
      dedupKey: JSON.stringify([operation.index, operation.id]),
      operation,
    });
  }
  const identity = operation.id === undefined ? { _index: operation.index } : { _index: operation.index, _id: operation.id };
  if (operation.method === 'upsert' || operation.method === 'update') {
    return Object.freeze({
      lines: Object.freeze([
        { update: identity },
        { doc: operation.document, ...(operation.method === 'upsert' ? { doc_as_upsert: true } : {}) },
      ]),
      resultKey: 'update',
      resource: operation.index + (operation.id === undefined ? '' : '/' + operation.id),
      dedupKey: operation.id === undefined ? undefined : JSON.stringify([operation.index, operation.id]),
      operation,
    });
  }
  const key = operation.method === 'create' ? 'create' : 'index';
  return Object.freeze({
    lines: Object.freeze([{ [key]: identity }, operation.document]),
    resultKey: key,
    resource: operation.index + (operation.id === undefined ? '' : '/' + operation.id),
    dedupKey: operation.id === undefined ? undefined : JSON.stringify([operation.index, operation.id]),
    operation,
  });
}

function deduplicateActions(actions: readonly WriteAction[]): WriteAction[] {
  const result: (WriteAction | undefined)[] = [];
  const latest = new Map<string, number>();
  for (const action of actions) {
    if (action.dedupKey === undefined) {
      result.push(action);
      continue;
    }
    const previous = latest.get(action.dedupKey);
    if (previous !== undefined && replaces(action, result[previous]!)) result[previous] = undefined;
    latest.set(action.dedupKey, result.length);
    result.push(action);
  }
  return result.filter((action): action is WriteAction => action !== undefined);
}

/** Tells whether the document ends up the same without the previous operation on it. */
function replaces(action: WriteAction, previous: WriteAction): boolean {
  switch (action.resultKey) {
    case 'delete':
    case 'index': return true;
    case 'create': return previous.resultKey !== 'delete';
  }
  if (action.operation.type !== 'write' || previous.operation.type !== 'write' ||
    action.operation.method !== previous.operation.method) return false;
  // Elasticsearch merges partial documents, and also the objects in them.
  const document = action.operation.document as Readonly<Record<string, unknown>>;
  return Object.keys(previous.operation.document as object)
    .every((name) => Object.hasOwn(document, name) && !isObject(document[name]));
}

function groupByPipeline(actions: readonly WriteAction[]): WriteAction[][] {
  const groups: WriteAction[][] = [];
  let current: WriteAction[] = [];
  let pipeline: string | undefined;
  for (const action of actions) {
    const next = action.operation.type === 'write' ? action.operation.pipeline : undefined;
    if (current.length > 0 && next !== pipeline) {
      groups.push(current);
      current = [];
    }
    pipeline = next;
    current.push(action);
  }
  if (current.length > 0) groups.push(current);
  return groups;
}

function isAllowedResource(name: string, patterns: readonly string[]): boolean {
  return patterns.some((pattern) => {
    const escaped = pattern.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replaceAll('\\*', '.*');
    return new RegExp('^' + escaped + '$').test(name);
  });
}

function isTransientStatus(status: number): boolean {
  return status === 429 || status === 408 || status >= 500;
}

function isTransientFailure(error: unknown): boolean {
  const status = statusCode(error);
  if (status !== undefined) return isTransientStatus(status);
  return error instanceof Error && ['ConnectionError', 'NoLivingConnectionsError', 'TimeoutError'].includes(error.name);
}

function retryDelay(attempt: number, initial: number, maximum: number): number {
  if (initial === 0 || maximum === 0) return 0;
  return Math.min(maximum, initial * (2 ** attempt));
}

function delay(milliseconds: number): Promise<void> {
  if (milliseconds <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

function isAlreadyExists(error: unknown): boolean {
  return statusCode(error) === 400 && errorMessage(error).includes('resource_already_exists_exception');
}

function isNotFound(error: unknown): boolean {
  return statusCode(error) === 404;
}

function statusCode(error: unknown): number | undefined {
  if (typeof error !== 'object' || error === null) return undefined;
  const meta = (error as { meta?: { statusCode?: unknown } }).meta;
  return typeof meta?.statusCode === 'number' ? meta.statusCode : undefined;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function isObjectWithBoolean(value: unknown, key: string, expected: boolean): boolean {
  return typeof value === 'object' && value !== null && (value as Record<string, unknown>)[key] === expected;
}
