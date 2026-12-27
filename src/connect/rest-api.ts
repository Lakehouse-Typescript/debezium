import {
  createServer,
  type IncomingMessage,
  type Server,
  type ServerResponse,
} from 'node:http';
import type { AddressInfo } from 'node:net';
import { JsonConverter, JsonNumber, parseConnectJson, stringifyConnectJson } from './converter.js';
import { ConnectConflictError, ConnectDataError, ConnectNotFoundError } from './data.js';
import { ConfigValidationError } from '../config/configuration.js';
import {
  ConnectWorker,
  type ConnectConnectorInfo,
  type ConnectorPluginConfigKeyInfo,
  type ConnectorPluginConfigValidation,
  type ConnectorRuntimeState,
  type SourceOffsetChange,
} from './worker.js';
import type { WorkerTaskState } from './worker-state.js';
import { DEBEZIUM_VERSION } from '../core/version.js';

const DEFAULT_PORT = 8083;
const MAX_REQUEST_BYTES = 1_048_576;

export interface ConnectRestApiOptions {
  readonly host?: string;
  readonly port?: number;
  readonly version?: string;
  readonly commit?: string;
  readonly kafkaClusterId?: string;
  readonly loggerControl?: ConnectLoggerControl;
}

export interface ConnectLoggerLevelInfo {
  readonly level: string | null;
  readonly effectiveLevel: string;
}

/** Connect REST logger operations delegated to the host application's logging system. */
export interface ConnectLoggerControl {
  list(): ConnectLoggerResult<Readonly<Record<string, ConnectLoggerLevelInfo>>>;
  get(logger: string): ConnectLoggerResult<ConnectLoggerLevelInfo>;
  set(logger: string, level: string, scope: string): ConnectLoggerResult<ConnectLoggerLevelInfo>;
}

export interface ConnectRestAddress {
  readonly host: string;
  readonly port: number;
}

/** Kafka Connect-compatible HTTP management surface for a single Connect worker. */
export class ConnectRestApi {
  private readonly worker: ConnectWorker;
  private readonly host: string;
  private readonly port: number;
  private readonly version: string;
  private readonly commit: string | undefined;
  private readonly kafkaClusterId: string | undefined;
  private readonly loggerControl: ConnectLoggerControl | undefined;
  private server: Server | undefined;
  private closeOperation: Promise<void> | null = null;

  constructor(worker: ConnectWorker, options: ConnectRestApiOptions = {}) {
    this.worker = worker;
    this.host = options.host ?? '127.0.0.1';
    this.port = options.port ?? DEFAULT_PORT;
    this.version = options.version ?? DEBEZIUM_VERSION;
    this.commit = options.commit;
    this.kafkaClusterId = options.kafkaClusterId;
    this.loggerControl = options.loggerControl;
    if (!Number.isSafeInteger(this.port) || this.port < 0 || this.port > 65_535) {
      throw new ConnectDataError('Connect REST port must be an integer between 0 and 65535');
    }
  }

  listen(): Promise<ConnectRestAddress> {
    if (this.server !== undefined) return Promise.reject(new ConnectDataError('Connect REST API is already listening'));
    this.closeOperation = null;
    const server = createServer((request, response) => {
      void this.handle(request, response).catch((error: unknown) => this.sendError(response, error));
    });
    this.server = server;
    return new Promise((resolve, reject) => {
      const onError = (error: Error): void => {
        server.off('listening', onListening);
        this.server = undefined;
        reject(error);
      };
      const onListening = (): void => {
        server.off('error', onError);
        const address = server.address();
        if (address === null || typeof address === 'string') {
          this.server = undefined;
          reject(new ConnectDataError('Connect REST API did not bind to a TCP port'));
          return;
        }
        resolve(Object.freeze({ host: this.host, port: (address as AddressInfo).port }));
      };
      server.once('error', onError);
      server.once('listening', onListening);
      server.listen(this.port, this.host);
    });
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    const server = this.server;
    if (server === undefined) return Promise.resolve();
    this.closeOperation = new Promise((resolve, reject) => {
      server.close((error) => {
        this.server = undefined;
        if (error !== undefined) reject(error);
        else resolve();
      });
    });
    return this.closeOperation;
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const url = new URL(request.url ?? '/', 'http://localhost');
    let segments: string[];
    try {
      segments = url.pathname.split('/').filter((segment) => segment.length > 0).map(decodeURIComponent);
    } catch {
      throw new RestApiError(400, 'Request path contains invalid percent encoding');
    }
    const method = request.method ?? 'GET';

    if (segments.length === 0 && method === 'GET') {
      const clusterId = this.kafkaClusterId ?? await this.worker.getKafkaClusterId();
      this.sendJson(response, 200, {
        worker_id: this.worker.workerId,
        version: this.version,
        ...(this.commit === undefined ? {} : { commit: this.commit }),
        ...(clusterId === null || clusterId === undefined ? {} : { kafka_cluster_id: clusterId }),
      });
      return;
    }
    if (segments[0] === 'health' && segments.length === 1 && method === 'GET') {
      this.sendJson(response, 200, {
        status: 'healthy',
        message: 'Worker has completed startup and is ready to handle requests.',
      });
      return;
    }
    if (segments[0] === 'connectors' && segments.length === 1) {
      if (method === 'GET') {
        const expansions = url.searchParams.getAll('expand');
        this.sendJson(response, 200, expansions.length === 0
          ? this.worker.listConnectors()
          : this.expandConnectors(expansions));
        return;
      }
      if (method === 'POST') {
        const body = await readJsonObject(request);
        const name = requireString(body.name, 'name');
        const config = namedConfig(name, parseConfig(body.config));
        const initialState = parseInitialState(body.initial_state);
        const created = await this.worker.addConnector({
          name,
          config,
          ...(initialState === undefined ? {} : { initialState }),
        });
        this.sendCreated(response, created);
        return;
      }
    }
    if (segments[0] === 'connector-plugins' && segments.length === 1 && method === 'GET') {
      this.sendJson(response, 200, this.worker.listConnectorPlugins());
      return;
    }
    if (segments[0] === 'connector-plugins' && segments.length === 3 && segments[2] === 'config' && method === 'GET') {
      const version = url.searchParams.get('version') ?? 'latest';
      const definition = this.worker.getConnectorPluginConfigDefinition(segments[1]!, version);
      this.sendJson(response, 200, definition.map((field) => connectConfigKeyInfo(field)));
      return;
    }
    if (segments[0] === 'connector-plugins' && segments.length === 4 && segments[2] === 'config' &&
      segments[3] === 'validate' && method === 'PUT') {
      const result = await this.worker.validateConnectorPluginConfig(segments[1]!, parseConfig(await readJsonObject(request)));
      this.sendJson(response, 200, connectorConfigValidationInfo(result));
      return;
    }
    if (segments[0] === 'admin' && segments[1] === 'loggers') {
      await this.handleLoggerRoute(segments, url, method, request, response);
      return;
    }
    if (segments[0] === 'connectors' && segments.length >= 2) {
      await this.handleConnectorRoute(segments, url, method, request, response);
      return;
    }
    throw new RestApiError(404, 'Endpoint does not exist');
  }

  private async handleConnectorRoute(
    segments: readonly string[],
    url: URL,
    method: string,
    request: IncomingMessage,
    response: ServerResponse,
  ): Promise<void> {
    const name = segments[1]!;
    const resource = segments[2];
    if (segments.length === 2) {
      if (method === 'GET') {
        this.sendJson(response, 200, connectorInfo(this.worker.getConnector(name)));
        return;
      }
      if (method === 'DELETE') {
        await this.worker.deleteConnector(name);
        response.statusCode = 204;
        response.end();
        return;
      }
    }
    if (resource === 'config' && segments.length === 3) {
      if (method === 'GET') {
        this.sendJson(response, 200, this.worker.getConnectorConfig(name));
        return;
      }
      if (method === 'PUT') {
        const config = namedConfig(name, parseConfig(await readJsonObject(request)));
        if (this.worker.listConnectors().includes(name)) {
          this.sendJson(response, 200, connectorInfo(await this.worker.updateConnectorConfig(name, config)));
        } else {
          this.sendCreated(response, await this.worker.addConnector({ name, config }));
        }
        return;
      }
      if (method === 'PATCH') {
        const patch = parseConfigPatch(await readJsonObject(request));
        if (patch.name !== undefined && patch.name !== name) throw nameMismatch(patch.name, name);
        this.sendJson(response, 200, connectorInfo(await this.worker.patchConnectorConfig(name, patch)));
        return;
      }
    }
    if (resource === 'status' && segments.length === 3 && method === 'GET') {
      this.sendJson(response, 200, connectorStatus(this.worker.getConnector(name)));
      return;
    }
    if (resource === 'tasks' && segments.length === 3 && method === 'GET') {
      const connector = this.worker.getConnector(name);
      this.sendJson(response, 200, connector.tasks.map((task) => ({
        id: { connector: connector.name, task: task.id },
        config: task.config,
      })));
      return;
    }
    if (resource === 'tasks' && segments.length === 5 && segments[4] === 'status' && method === 'GET') {
      const taskId = parseTaskId(segments[3]!);
      const connector = this.worker.getConnector(name);
      const task = connector.tasks.find((candidate) => candidate.id === taskId);
      if (task === undefined) throw new ConnectNotFoundError(`Task ${taskId} for connector ${name} does not exist`);
      this.sendJson(response, 200, taskStatus(task));
      return;
    }
    if (resource === 'tasks' && segments.length === 5 && segments[4] === 'restart' && method === 'POST') {
      await this.worker.restartTask(name, parseTaskId(segments[3]!));
      sendEmpty(response, 204);
      return;
    }
    if (resource === 'topics' && segments.length === 3 && method === 'GET') {
      const info = Object.freeze({ connector: name, topics: this.worker.getConnectorTopics(name) });
      this.sendJson(response, 200, { [name]: info });
      return;
    }
    if (resource === 'topics' && segments.length === 4 && segments[3] === 'reset' && method === 'PUT') {
      this.worker.resetConnectorTopics(name);
      response.statusCode = 202;
      response.end();
      return;
    }
    if (segments.length === 3 && ['pause', 'resume', 'stop'].includes(resource ?? '') && method === 'PUT') {
      if (resource === 'pause') await this.worker.pauseConnector(name);
      else if (resource === 'resume') await this.worker.resumeConnector(name);
      else await this.worker.stopConnector(name);
      sendEmpty(response, resource === 'stop' ? 204 : 202);
      return;
    }
    if (resource === 'restart' && segments.length === 3 && method === 'POST') {
      const includeTasks = parseBooleanQuery(url.searchParams.get('includeTasks'), false);
      const onlyFailed = parseBooleanQuery(url.searchParams.get('onlyFailed'), false);
      const connector = await this.worker.restartConnector(name, { includeTasks, onlyFailed });
      if (includeTasks || onlyFailed) this.sendJson(response, 202, connectorStatus(connector));
      else sendEmpty(response, 204);
      return;
    }
    if (resource === 'offsets' && segments.length === 3 && ['GET', 'PATCH', 'DELETE'].includes(method)) {
      if (method === 'GET') {
        this.sendJson(response, 200, { offsets: await this.worker.getConnectorOffsets(name) });
        return;
      }
      if (method === 'DELETE') {
        await requireStopped(this.worker.resetConnectorOffsets(name));
        this.sendJson(response, 200, { message: 'The offsets for this connector have been reset successfully' });
        return;
      }
      await requireStopped(this.worker.alterConnectorOffsets(name, parseOffsets(await readBody(request))));
      this.sendJson(response, 200, { message: 'The offsets for this connector have been altered successfully' });
      return;
    }
    throw new RestApiError(404, 'Endpoint does not exist');
  }

  private async handleLoggerRoute(
    segments: readonly string[],
    url: URL,
    method: string,
    request: IncomingMessage,
    response: ServerResponse,
  ): Promise<void> {
    const loggerControl = this.loggerControl;
    if (loggerControl === undefined) {
      throw new RestApiError(501, 'Connect REST logger routes require a host logger control adapter');
    }
    if (segments.length === 2 && method === 'GET') {
      this.sendJson(response, 200, await loggerControl.list());
      return;
    }
    if (segments.length === 3 && method === 'GET') {
      this.sendJson(response, 200, await loggerControl.get(segments[2]!));
      return;
    }
    if (segments.length === 3 && method === 'PUT') {
      const body = await readJsonObject(request);
      const level = requireString(body.level, 'level');
      const scope = url.searchParams.get('scope') ?? 'worker';
      if (scope.trim().length === 0) throw new RestApiError(400, 'scope must be a non-empty string');
      this.sendJson(response, 200, await loggerControl.set(segments[2]!, level, scope));
      return;
    }
    throw new RestApiError(404, 'Endpoint does not exist');
  }

  private expandConnectors(expansions: readonly string[]): Readonly<Record<string, unknown>> {
    const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const name of this.worker.listConnectors()) {
      const connector = this.worker.getConnector(name);
      result[name] = {
        ...(expansions.includes('status') ? { status: connectorStatus(connector) } : {}),
        ...(expansions.includes('info') ? { info: connectorInfo(connector) } : {}),
      };
    }
    return result;
  }

  private sendCreated(response: ServerResponse, connector: ConnectConnectorInfo): void {
    response.setHeader('location', `/connectors/${encodeURIComponent(connector.name)}`);
    this.sendJson(response, 201, connectorInfo(connector));
  }

  private sendJson(response: ServerResponse, status: number, body: unknown): void {
    const serialized = stringifyConnectJson(jsonSafe(body));
    response.statusCode = status;
    response.setHeader('content-type', 'application/json; charset=utf-8');
    response.setHeader('content-length', Buffer.byteLength(serialized));
    response.end(serialized);
  }

  private sendError(response: ServerResponse, error: unknown): void {
    if (response.headersSent) {
      response.destroy(error instanceof Error ? error : undefined);
      return;
    }
    const status = error instanceof RestApiError
      ? error.status
      : error instanceof ConnectNotFoundError
        ? 404
        : error instanceof ConnectConflictError
          ? 409
          : error instanceof ConfigValidationError || error instanceof ConnectDataError
            ? 400
            : 500;
    const message = error instanceof Error ? error.message : String(error);
    const details = error instanceof ConfigValidationError ? { errors: error.errors } : {};
    this.sendJson(response, status, { error_code: status, message, ...details });
  }
}

class RestApiError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
    this.name = new.target.name;
  }
}

function sendEmpty(response: ServerResponse, status: number): void {
  response.statusCode = status;
  response.end();
}

function nameMismatch(configured: string | null, name: string): RestApiError {
  return new RestApiError(400, `Connector name configuration (${configured}) doesn't match connector name in the URL (${name})`);
}

function namedConfig(name: string, config: Readonly<Record<string, string>>): Readonly<Record<string, string>> {
  if (config.name !== undefined && config.name !== name) throw nameMismatch(config.name, name);
  return Object.freeze({ ...config, name });
}

async function requireStopped(operation: Promise<void>): Promise<void> {
  try {
    await operation;
  } catch (error) {
    if (error instanceof ConnectConflictError) throw new RestApiError(400, error.message);
    throw error;
  }
}

async function readBody(request: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
    length += buffer.length;
    if (length > MAX_REQUEST_BYTES) throw new RestApiError(413, 'Request body exceeds the maximum size');
    chunks.push(buffer);
  }
  return Buffer.concat(chunks);
}

async function readJsonObject(request: IncomingMessage): Promise<Record<string, unknown>> {
  const body = await readBody(request);
  if (body.length === 0) return {};
  let parsed: unknown;
  try {
    parsed = parseConnectJson(body);
  } catch {
    throw new RestApiError(400, 'Request body must contain valid JSON');
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new RestApiError(400, 'Request body must be a JSON object');
  }
  return parsed as Record<string, unknown>;
}

function parseConfig(value: unknown): Readonly<Record<string, string>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new RestApiError(400, 'config must be a JSON object of string values');
  }
  const config: Record<string, string> = {};
  for (const [key, member] of Object.entries(value)) {
    if (member !== null) config[key] = configText(key, member);
  }
  return Object.freeze(config);
}

function parseConfigPatch(value: Record<string, unknown>): Readonly<Record<string, string | null>> {
  const patch: Record<string, string | null> = {};
  for (const [key, member] of Object.entries(value)) {
    patch[key] = member === null ? null : configText(key, member);
  }
  return Object.freeze(patch);
}

function configText(key: string, value: unknown): string {
  if (typeof value === 'string') return value;
  if (typeof value === 'boolean') return String(value);
  if (value instanceof JsonNumber) return value.value;
  throw new RestApiError(400, `Configuration field ${key} must be a string`);
}

function parseOffsets(body: Buffer): readonly SourceOffsetChange[] {
  let parsed: unknown;
  try {
    // Decoded like a stored offset, so an int64 keeps its exact value.
    parsed = new JsonConverter({ schemasEnable: false }).toConnectData('', body).value;
  } catch {
    throw new RestApiError(400, 'Request body must contain valid JSON');
  }
  const value = typeof parsed === 'object' && parsed !== null && 'offsets' in parsed ? parsed.offsets : undefined;
  if (!Array.isArray(value) || value.length === 0) {
    throw new RestApiError(400, 'Partitions / offsets need to be provided for an alter offsets request');
  }
  return Object.freeze(value.map((item, index) => {
    if (typeof item !== 'object' || item === null || Array.isArray(item)) {
      throw new RestApiError(400, `offsets[${index}] must be an object`);
    }
    const entry = item as Record<string, unknown>;
    if (typeof entry.partition !== 'object' || entry.partition === null || Array.isArray(entry.partition)) {
      throw new RestApiError(400, `offsets[${index}].partition must be an object`);
    }
    if (typeof entry.offset !== 'object' || Array.isArray(entry.offset)) {
      throw new RestApiError(400, `offsets[${index}].offset must be an object or null`);
    }
    return Object.freeze({
      partition: Object.freeze({ ...(entry.partition as Record<string, unknown>) }),
      offset: entry.offset === null ? null : Object.freeze({ ...(entry.offset as Record<string, unknown>) }),
    });
  }));
}

function parseInitialState(value: unknown): 'PAUSED' | 'RUNNING' | 'STOPPED' | undefined {
  if (value === undefined || value === null) return undefined;
  const state = typeof value === 'string' ? value.toUpperCase() : value;
  if (state === 'PAUSED' || state === 'RUNNING' || state === 'STOPPED') return state;
  throw new RestApiError(400, 'initial_state must be RUNNING, PAUSED, or STOPPED');
}

function requireString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new RestApiError(400, `${name} must be a non-empty string`);
  return value;
}

function parseTaskId(value: string): number {
  if (!/^\d+$/.test(value)) throw new RestApiError(400, 'Task ID must be a non-negative integer');
  const taskId = Number(value);
  if (!Number.isSafeInteger(taskId)) throw new RestApiError(400, 'Task ID must be a safe integer');
  return taskId;
}

function parseBooleanQuery(value: string | null, defaultValue: boolean): boolean {
  if (value === null) return defaultValue;
  if (value === 'true') return true;
  if (value === 'false') return false;
  throw new RestApiError(400, 'Query parameter must be true or false');
}

function connectConfigKeyInfo(field: ConnectorPluginConfigKeyInfo, order = -1): Readonly<Record<string, unknown>> {
  return Object.freeze({
    name: field.name,
    type: field.type.toUpperCase(),
    required: field.required,
    default_value: field.defaultValue ?? null,
    importance: (field.importance ?? 'medium').toUpperCase(),
    documentation: field.documentation ?? '',
    group: field.group ?? null,
    width: 'NONE',
    display_name: field.name,
    dependents: [],
    order,
  });
}

function connectorConfigValidationInfo(validation: ConnectorPluginConfigValidation): unknown {
  const groupOrders = new Map<string, number>();
  const groups = new Set<string>();
  const configs = validation.fields.map((field) => {
    const group = field.group ?? '';
    if (group.length > 0) groups.add(group);
    const orderInGroup = (groupOrders.get(group) ?? 0) + 1;
    groupOrders.set(group, orderInGroup);
    const definition = connectConfigKeyInfo({
      name: field.name,
      type: field.type,
      required: field.required,
      ...(field.defaultValue === undefined || field.sensitive
        ? {}
        : { defaultValue: configString(field.defaultValue) }),
      ...(field.documentation === undefined ? {} : { documentation: field.documentation }),
      ...(field.group === undefined ? {} : { group: field.group }),
      ...(field.importance === undefined ? {} : { importance: field.importance }),
    }, group.length === 0 ? -1 : orderInGroup);
    return Object.freeze({
      definition,
      value: Object.freeze({
        name: field.name,
        value: field.value === undefined || field.value === null ? null : configString(field.value),
        errors: field.errors,
        recommended_values: field.sensitive ? [] : (field.allowedValues ?? []).map(configString),
        visible: true,
      }),
    });
  });
  return Object.freeze({
    name: validation.class,
    error_count: validation.errors.length,
    groups: Object.freeze([...groups]),
    configs: Object.freeze(configs),
  });
}

function configString(value: unknown): string {
  if (Array.isArray(value)) return value.map(String).join(',');
  return String(value);
}

function connectorInfo(connector: ConnectConnectorInfo): unknown {
  return {
    name: connector.name,
    config: connector.config,
    tasks: connector.tasks.map((task) => ({ connector: connector.name, task: task.id })),
    type: connector.type,
  };
}

function connectorStatus(info: ConnectConnectorInfo): unknown {
  return {
    name: info.name,
    connector: {
      state: restState(info.state),
      worker_id: info.workerId,
      ...(info.error === undefined ? {} : { trace: info.error }),
    },
    tasks: info.tasks.map(taskStatus),
    type: info.type,
  };
}

function taskStatus(task: { readonly id: number; readonly state: string; readonly workerId: string; readonly error?: string }): unknown {
  return {
    id: task.id,
    state: restState(task.state as ConnectorRuntimeState | WorkerTaskState),
    worker_id: task.workerId,
    ...(task.error === undefined ? {} : { trace: task.error }),
  };
}

function restState(state: ConnectorRuntimeState | WorkerTaskState): string {
  return state === 'STARTING' || state === 'STOPPING' ? 'RESTARTING' : state;
}

function jsonSafe(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (Array.isArray(value)) return value.map(jsonSafe);
  const jsonValue = (value as { toJSON?: () => unknown }).toJSON;
  if (typeof jsonValue === 'function') return jsonSafe(jsonValue.call(value));
  const result: Record<string, unknown> = {};
  for (const [key, member] of Object.entries(value)) result[key] = jsonSafe(member);
  return result;
}

type ConnectLoggerResult<T> = T | Promise<T>;
