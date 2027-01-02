/// <reference lib="esnext.disposable" preserve="true" />
import { createHmac, randomUUID } from 'node:crypto';
import { ConnectDataError } from '../connect/data.js';
import type { EngineFormatSelection } from '../engine/record-format.js';
import type { DebeziumServerBatchAcknowledger, DebeziumServerSink } from './debezium-server.js';

export interface HttpServerSinkHeader {
  readonly key: string;
  readonly value?: unknown;
}

export interface HttpServerSinkRecord {
  readonly value: unknown;
  readonly headers?: readonly HttpServerSinkHeader[];
  readonly sourceRecord?: { readonly headers: readonly HttpServerSinkHeader[] };
}

export type HttpServerSinkAuthentication =
  | {
      readonly type: 'jwt';
      readonly username: string;
      readonly password: string;
      readonly url: string;
      readonly tokenExpirationMinutes?: number;
      readonly refreshTokenExpirationMinutes?: number;
    }
  | {
      readonly type: 'oauth2';
      readonly clientId: string;
      readonly clientSecret: string;
      readonly tokenUrl: string;
      readonly clientAuthMethod?: 'client_secret_basic' | 'client_secret_post';
      readonly tokenHttpMethod?: 'POST' | 'GET';
      readonly scope?: string;
      readonly params?: Readonly<Record<string, string>>;
    }
  | {
      readonly type: 'standard-webhooks';
      readonly secret: string;
    };

export interface HttpServerSinkOptions {
  readonly url?: string;
  readonly timeoutMs?: number;
  readonly retries?: number;
  readonly retryIntervalMs?: number;
  readonly headersEncodeBase64?: boolean;
  readonly headersPrefix?: string;
  readonly batchEnabled?: boolean;
  readonly batchMaxSize?: number;
  readonly format?: 'json' | 'avro' | 'cloud-events' | 'protobuf' | 'json-byte-array' | 'simple-string' | 'binary' | 'connect' | 'client-provided';
  readonly contentType?: string;
  readonly authentication?: HttpServerSinkAuthentication;
  readonly fetch?: typeof globalThis.fetch;
}

interface PreparedPayload {
  readonly body: string | Uint8Array;
  readonly signingText: string;
}

const DEFAULT_TIMEOUT_MS = 60_000;
const DEFAULT_RETRIES = 5;
const DEFAULT_RETRY_INTERVAL_MS = 1_000;
const DEFAULT_HEADERS_PREFIX = 'X-DEBEZIUM-';

export class HttpServerSink implements DebeziumServerSink<HttpServerSinkRecord> {
  private readonly url: string;
  private readonly timeoutMs: number;
  private readonly retries: number;
  private readonly retryIntervalMs: number;
  private readonly headersEncodeBase64: boolean;
  private readonly headersPrefix: string;
  private readonly batchEnabled: boolean;
  private readonly batchMaxSize: number;
  private readonly engineFormat: NonNullable<HttpServerSinkOptions['format']>;
  private readonly contentType: string;
  private readonly fetchImpl: typeof globalThis.fetch;
  private readonly authentication: HttpServerSinkAuthentication | undefined;
  private accessToken: string | undefined;
  private accessTokenExpiresAt = 0;
  private jwtToken: string | undefined;
  private jwtRefreshToken: string | undefined;
  private jwtTokenExpiresAt = 0;
  private standardWebhookSecret: Buffer | undefined;
  private started = false;
  private closed = false;

  static fromConfig(
    config: Readonly<Record<string, unknown>>,
    runtimeOptions: Pick<HttpServerSinkOptions, 'fetch'> = {},
  ): HttpServerSink {
    const prefix = 'debezium.sink.http.';
    const get = (name: string): unknown => config[prefix + name];
    const configuredFormat = optionalConfigString(config['debezium.format.value'], 'debezium.format.value');
    const format = configuredFormat === undefined ? undefined : formatFromConfig(configuredFormat);
    const authenticationType = optionalConfigString(get('authentication.type'), prefix + 'authentication.type')?.toLowerCase();
    let authentication: HttpServerSinkAuthentication | undefined;
    if (authenticationType === 'jwt') {
      authentication = {
        type: 'jwt',
        username: requiredConfigString(get('authentication.jwt.username'), prefix + 'authentication.jwt.username'),
        password: requiredConfigString(get('authentication.jwt.password'), prefix + 'authentication.jwt.password'),
        url: requiredConfigString(get('authentication.jwt.url'), prefix + 'authentication.jwt.url'),
        tokenExpirationMinutes: integerConfig(get('authentication.jwt.token_expiration'), 60, prefix + 'authentication.jwt.token_expiration'),
        refreshTokenExpirationMinutes: integerConfig(get('authentication.jwt.refresh_token_expiration'), 1440, prefix + 'authentication.jwt.refresh_token_expiration'),
      };
    } else if (authenticationType === 'oauth2') {
      const clientAuthMethod = optionalConfigString(get('authentication.oauth2.client_auth_method'), prefix + 'authentication.oauth2.client_auth_method') ?? 'client_secret_basic';
      const tokenHttpMethod = optionalConfigString(get('authentication.oauth2.token_url.http_method'), prefix + 'authentication.oauth2.token_url.http_method') ?? 'POST';
      if (clientAuthMethod !== 'client_secret_basic' && clientAuthMethod !== 'client_secret_post') {
        throw new ConnectDataError(`Unknown OAuth2 client auth method: '${clientAuthMethod}'`);
      }
      if (tokenHttpMethod !== 'POST' && tokenHttpMethod !== 'GET') {
        throw new ConnectDataError(`Unknown OAuth2 token HTTP method: '${tokenHttpMethod}'`);
      }
      const paramsPrefix = prefix + 'authentication.oauth2.params.';
      const params = Object.fromEntries(Object.entries(config)
        .filter(([key]) => key.startsWith(paramsPrefix))
        .map(([key, value]) => [key.slice(paramsPrefix.length), requiredConfigString(value, key)]));
      const scope = optionalConfigString(get('authentication.oauth2.scope'), prefix + 'authentication.oauth2.scope');
      authentication = {
        type: 'oauth2',
        clientId: requiredConfigString(get('authentication.oauth2.client_id'), prefix + 'authentication.oauth2.client_id'),
        clientSecret: requiredConfigString(get('authentication.oauth2.client_secret'), prefix + 'authentication.oauth2.client_secret'),
        tokenUrl: requiredConfigString(get('authentication.oauth2.token_url'), prefix + 'authentication.oauth2.token_url'),
        clientAuthMethod,
        tokenHttpMethod,
        ...(scope === undefined ? {} : { scope }),
        params,
      };
    } else if (authenticationType === 'standard-webhooks') {
      authentication = {
        type: 'standard-webhooks',
        secret: requiredConfigString(get('authentication.webhook.secret'), prefix + 'authentication.webhook.secret'),
      };
    } else if (authenticationType !== undefined) {
      throw new ConnectDataError(`Unknown HTTP authentication type '${authenticationType}'`);
    }

    const url = process.env.K_SINK ?? optionalConfigString(get('url'), prefix + 'url');
    const timeoutMs = integerConfig(get('timeout.ms'), DEFAULT_TIMEOUT_MS, prefix + 'timeout.ms');
    const retries = integerConfig(get('retries'), DEFAULT_RETRIES, prefix + 'retries');
    const retryIntervalMs = integerConfig(get('retry.interval.ms'), DEFAULT_RETRY_INTERVAL_MS, prefix + 'retry.interval.ms', true);
    const headersEncodeBase64 = booleanConfig(get('headers.encode.base64'), true, prefix + 'headers.encode.base64');
    const headersPrefix = optionalConfigString(get('headers.prefix'), prefix + 'headers.prefix') ?? DEFAULT_HEADERS_PREFIX;
    const batchEnabled = booleanConfig(get('batch.enabled'), false, prefix + 'batch.enabled');
    const batchMaxSize = integerConfig(get('batch.max-size'), 200, prefix + 'batch.max-size');
    return new HttpServerSink({
      ...(url === undefined ? {} : { url }),
      timeoutMs,
      retries,
      retryIntervalMs,
      headersEncodeBase64,
      headersPrefix,
      batchEnabled,
      batchMaxSize,
      ...(format === undefined ? {} : { format: format as NonNullable<HttpServerSinkOptions['format']> }),
      ...(authentication === undefined ? {} : { authentication }),
      ...runtimeOptions,
    });
  }

  constructor(options: HttpServerSinkOptions = {}) {
    const configuredUrl = options.url ?? process.env.K_SINK;
    if (configuredUrl === undefined || configuredUrl.length === 0) {
      throw new ConnectDataError('HTTP sink requires a URL or K_SINK environment variable');
    }
    try {
      this.url = new URL(configuredUrl).toString();
    } catch (error) {
      throw new ConnectDataError(`HTTP sink URL is invalid: ${configuredUrl}`, { cause: error });
    }
    this.timeoutMs = positiveInteger(options.timeoutMs ?? DEFAULT_TIMEOUT_MS, 'timeoutMs');
    this.retries = positiveInteger(options.retries ?? DEFAULT_RETRIES, 'retries');
    this.retryIntervalMs = nonNegativeInteger(options.retryIntervalMs ?? DEFAULT_RETRY_INTERVAL_MS, 'retryIntervalMs');
    this.headersEncodeBase64 = options.headersEncodeBase64 ?? true;
    this.headersPrefix = options.headersPrefix ?? DEFAULT_HEADERS_PREFIX;
    this.batchEnabled = options.batchEnabled ?? false;
    this.batchMaxSize = positiveInteger(options.batchMaxSize ?? 200, 'batchMaxSize');
    this.engineFormat = options.format ?? 'json';
    this.contentType = options.contentType ?? contentTypeFor(this.engineFormat);
    this.fetchImpl = options.fetch ?? globalThis.fetch;
    if (typeof this.fetchImpl !== 'function') throw new ConnectDataError('HTTP sink requires a Fetch implementation');
    this.authentication = options.authentication;
    if (this.authentication?.type === 'standard-webhooks') {
      this.standardWebhookSecret = decodeWebhookSecret(this.authentication.secret);
    }
  }

  start(): void {
    if (this.closed) throw new ConnectDataError('HTTP server sink is closed');
    this.started = true;
  }

  async writeBatch<RecordType extends HttpServerSinkRecord>(
    records: readonly RecordType[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<RecordType>,
  ): Promise<void> {
    if (this.closed) throw new ConnectDataError('HTTP server sink is closed');
    if (!this.started) throw new ConnectDataError('HTTP server sink has not started');
    if (this.batchEnabled) {
      await this.writeBatched(records, acknowledgeRecord);
      return;
    }

    for (const record of records) {
      const payload = preparePayload(record.value);
      if (payload === null) {
        acknowledgeRecord?.(record);
        continue;
      }
      const messageId = randomUUID();
      await this.sendWithRetries(payload, messageId, recordHeaders(record), `event ${messageId}`);
      acknowledgeRecord?.(record);
    }
  }

  supportsTombstoneEvents(): boolean {
    return false;
  }

  engineFormatSelection(): EngineFormatSelection {
    if (this.engineFormat === 'connect') return { value: 'connect' };
    return { key: 'json', value: this.engineFormat, header: 'json' };
  }

  close(): void {
    this.closed = true;
    this.started = false;
    this.forgetTokens();
    this.standardWebhookSecret = undefined;
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private forgetTokens(): void {
    this.accessToken = undefined;
    this.jwtToken = undefined;
    this.jwtRefreshToken = undefined;
  }

  private async writeBatched<RecordType extends HttpServerSinkRecord>(
    records: readonly RecordType[],
    acknowledgeRecord?: DebeziumServerBatchAcknowledger<RecordType>,
  ): Promise<void> {
    const nonTombstones = records.filter((record) => record.value !== null && record.value !== undefined);
    for (const record of records) {
      if (record.value === null || record.value === undefined) acknowledgeRecord?.(record);
    }
    for (let from = 0; from < nonTombstones.length; from += this.batchMaxSize) {
      const chunk = nonTombstones.slice(from, from + this.batchMaxSize);
      const values = chunk.map((record) => {
        const payload = preparePayload(record.value);
        if (payload === null) return null;
        if (typeof payload.body !== 'string') {
          throw new ConnectDataError('HTTP sink batch mode requires text-serialized record values');
        }
        return payload.body;
      });
      const body = `[${values.join(',')}]`;
      const messageId = randomUUID();
      await this.sendWithRetries({ body, signingText: body }, messageId, recordHeaders(chunk[0]!), `batch of ${chunk.length} events`);
      for (const record of chunk) acknowledgeRecord?.(record);
    }
  }

  private async sendWithRetries(
    payload: PreparedPayload,
    messageId: string,
    headers: readonly HttpServerSinkHeader[],
    description: string,
  ): Promise<void> {
    let lastFailure: unknown;
    for (let attempt = 1; attempt <= this.retries; attempt++) {
      const requestHeaders = this.buildHeaders(headers);
      try {
        Object.assign(requestHeaders, await this.authorizationHeaders(payload.signingText, messageId));
        const response = await this.fetchImpl(this.url, {
          method: 'POST',
          headers: requestHeaders,
          body: payload.body as BodyInit,
          redirect: 'error',
          signal: AbortSignal.timeout(this.timeoutMs),
        });
        if (response.status >= 200 && response.status < 300) {
          // An unread body keeps the connection from being reused.
          await response.arrayBuffer().catch(() => undefined);
          return;
        }
        if (response.status === 401) this.forgetTokens();
        lastFailure = new ConnectDataError(`HTTP sink returned ${response.status}: ${await response.text()}`);
      } catch (error) {
        lastFailure = error;
      }
      if (attempt < this.retries) await delay(this.retryIntervalMs);
    }
    throw new ConnectDataError(`Exceeded maximum of ${this.retries} attempts to publish ${description}`, {
      ...(lastFailure === undefined ? {} : { cause: lastFailure }),
    });
  }

  private buildHeaders(headers: readonly HttpServerSinkHeader[]): Record<string, string> {
    const result: Record<string, string> = { 'content-type': this.contentType };
    const values = new Map<string, string>();
    for (const header of headers) values.set(header.key, headerValueToString(header.value));
    for (const [key, value] of values) {
      const encoded = this.headersEncodeBase64 ? Buffer.from(value, 'utf8').toString('base64') : value;
      result[`${this.headersPrefix}${key.toUpperCase()}`] = encoded;
    }
    return result;
  }

  private async authorizationHeaders(body: string, messageId: string): Promise<Record<string, string>> {
    switch (this.authentication?.type) {
      case undefined:
        return {};
      case 'jwt':
        await this.authenticateJwt(this.authentication);
        if (this.jwtToken === undefined) throw new ConnectDataError('JWT authentication did not return a token');
        return { Authorization: `Bearer: ${this.jwtToken}` };
      case 'oauth2':
        await this.authenticateOAuth2(this.authentication);
        if (this.accessToken === undefined) throw new ConnectDataError('OAuth2 authentication did not return an access token');
        return { Authorization: `Bearer ${this.accessToken}` };
      case 'standard-webhooks': {
        if (this.standardWebhookSecret === undefined) throw new ConnectDataError('Webhook secret is unavailable');
        const timestamp = Math.floor(Date.now() / 1000);
        const webhookId = `msg_${messageId}`;
        const signature = createHmac('sha256', this.standardWebhookSecret)
          .update(`${webhookId}.${timestamp}.${body}`, 'utf8')
          .digest('base64');
        return {
          'webhook-id': webhookId,
          'webhook-signature': `v1,${signature}`,
          'webhook-timestamp': String(timestamp),
        };
      }
    }
  }

  private async authenticateOAuth2(options: Extract<HttpServerSinkAuthentication, { type: 'oauth2' }>): Promise<void> {
    if (this.accessToken !== undefined && Date.now() < this.accessTokenExpiresAt) return;
    const method = options.tokenHttpMethod ?? 'POST';
    const headers: Record<string, string> = {};
    const url = options.tokenUrl;
    let body: string | undefined;
    if (method === 'GET') {
      headers.Authorization = `Basic ${Buffer.from(`${options.clientId}:${options.clientSecret}`).toString('base64')}`;
    } else {
      const params = new URLSearchParams();
      params.append('grant_type', 'client_credentials');
      if (options.scope !== undefined && options.scope.length > 0) params.append('scope', options.scope);
      if ((options.clientAuthMethod ?? 'client_secret_basic') === 'client_secret_post') {
        params.append('client_id', options.clientId);
        params.append('client_secret', options.clientSecret);
      }
      for (const [key, value] of Object.entries(options.params ?? {})) params.append(key, value);
      body = params.toString();
      headers['content-type'] = 'application/x-www-form-urlencoded';
      if ((options.clientAuthMethod ?? 'client_secret_basic') === 'client_secret_basic') {
        headers.Authorization = `Basic ${Buffer.from(`${options.clientId}:${options.clientSecret}`).toString('base64')}`;
      }
    }
    const response = await this.fetchImpl(url, {
      method,
      headers,
      ...(body === undefined ? {} : { body }),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    const responseText = await response.text();
    if (!response.ok) throw new ConnectDataError(`OAuth2 token request failed with status ${response.status}: ${responseText}`);
    let tokenResponse: { access_token?: unknown; expires_in?: unknown };
    try {
      tokenResponse = JSON.parse(responseText) as typeof tokenResponse;
    } catch (error) {
      throw new ConnectDataError('Could not parse OAuth2 token response', { cause: error });
    }
    if (typeof tokenResponse.access_token !== 'string' || tokenResponse.access_token.length === 0) {
      throw new ConnectDataError('OAuth2 token response did not contain an access_token');
    }
    const expiresIn = typeof tokenResponse.expires_in === 'number' ? tokenResponse.expires_in : 0;
    this.accessToken = tokenResponse.access_token;
    this.accessTokenExpiresAt = Date.now() + 0.9 * expiresIn * 1000;
  }

  private async authenticateJwt(options: Extract<HttpServerSinkAuthentication, { type: 'jwt' }>): Promise<void> {
    if (this.jwtToken !== undefined && Date.now() < this.jwtTokenExpiresAt) return;
    const refresh = this.jwtToken !== undefined && this.jwtRefreshToken !== undefined;
    const baseUrl = options.url.endsWith('/') ? options.url : `${options.url}/`;
    const url = refresh ? `${baseUrl}auth/refreshToken` : `${baseUrl}auth/authenticate`;
    const payload = refresh
      ? {
          jwt_refresh_token: this.jwtRefreshToken,
          token_expiry_in_minutes: options.tokenExpirationMinutes ?? 60,
          refresh_token_expiry_in_minutes: options.refreshTokenExpirationMinutes ?? 1440,
        }
      : {
          username: options.username,
          password: options.password,
          token_expiry_in_minutes: options.tokenExpirationMinutes ?? 60,
          refresh_token_expiry_in_minutes: options.refreshTokenExpirationMinutes ?? 1440,
        };
    const response = await this.fetchImpl(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    const responseText = await response.text();
    if (!response.ok && refresh) {
      this.forgetTokens();
      return this.authenticateJwt(options);
    }
    if (!response.ok) throw new ConnectDataError('Failed to authenticate successfully with the JWT endpoint');
    let tokenResponse: { jwt?: unknown; jwt_refresh_token?: unknown; expires_in?: unknown };
    try {
      tokenResponse = JSON.parse(responseText) as typeof tokenResponse;
    } catch (error) {
      throw new ConnectDataError('Could not deserialize JWT authorization response', { cause: error });
    }
    if (typeof tokenResponse.jwt !== 'string' || typeof tokenResponse.jwt_refresh_token !== 'string') {
      throw new ConnectDataError('JWT authorization response must include jwt and jwt_refresh_token');
    }
    const expiresInMs = typeof tokenResponse.expires_in === 'number' ? tokenResponse.expires_in : 0;
    this.jwtToken = tokenResponse.jwt;
    this.jwtRefreshToken = tokenResponse.jwt_refresh_token;
    this.jwtTokenExpiresAt = Date.now() + 0.9 * expiresInMs;
  }
}

function contentTypeFor(format: NonNullable<HttpServerSinkOptions['format']>): string {
  switch (format) {
    case 'avro': return 'avro/bytes';
    case 'cloud-events': return 'application/cloudevents+json';
    case 'json': return 'application/json';
    default: return 'application/json';
  }
}

function formatFromConfig(value: string): NonNullable<HttpServerSinkOptions['format']> {
  switch (value.toLowerCase()) {
    case 'json': return 'json';
    case 'jsonbytearray':
    case 'json-byte-array': return 'json-byte-array';
    case 'cloudevents':
    case 'cloud-events': return 'cloud-events';
    case 'avro': return 'avro';
    case 'protobuf': return 'protobuf';
    case 'binary': return 'binary';
    case 'connect': return 'connect';
    case 'simplestring':
    case 'simple-string': return 'simple-string';
    case 'clientprovided':
    case 'client-provided': return 'client-provided';
    default: throw new ConnectDataError(`Unknown format '${value}' for option 'debezium.format.value'`);
  }
}

function preparePayload(value: unknown): PreparedPayload | null {
  if (value === null || value === undefined) return null;
  if (typeof value === 'string') return { body: value, signingText: value };
  if (value instanceof Uint8Array) {
    return { body: value, signingText: Buffer.from(value).toString('utf8') };
  }
  throw new ConnectDataError('HTTP sink requires a serialized string or byte-array value; select an Engine format');
}

function recordHeaders(record: HttpServerSinkRecord): readonly HttpServerSinkHeader[] {
  if (record.headers !== undefined && record.headers.length > 0) return record.headers;
  return record.sourceRecord?.headers ?? [];
}

function headerValueToString(value: unknown): string {
  if (value === null || value === undefined) return 'null';
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  return String(value);
}

function decodeWebhookSecret(value: string): Buffer {
  const encoded = value.startsWith('whsec_') ? value.slice('whsec_'.length) : value;
  const secret = Buffer.from(encoded, 'base64');
  if (secret.length < 24 || secret.length > 64) {
    throw new ConnectDataError('Webhook secret must decode to between 24 and 64 bytes');
  }
  return secret;
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new ConnectDataError(`${name} must be a positive safe integer`);
  return value;
}

function nonNegativeInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0) throw new ConnectDataError(`${name} must be a non-negative safe integer`);
  return value;
}

function optionalConfigString(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  throw new ConnectDataError(`${name} must be a string, number, or boolean`);
}

function requiredConfigString(value: unknown, name: string): string {
  const result = optionalConfigString(value, name);
  if (result === undefined || result.length === 0) throw new ConnectDataError(`${name} is required`);
  return result;
}

function integerConfig(value: unknown, defaultValue: number, name: string, allowZero = false): number {
  const result = value === undefined || value === null || value === '' ? defaultValue : Number(value);
  const valid = Number.isSafeInteger(result) && (allowZero ? result >= 0 : result > 0);
  if (!valid) throw new ConnectDataError(`${name} must be ${allowZero ? 'a non-negative' : 'a positive'} safe integer`);
  return result;
}

function booleanConfig(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined || value === null || value === '') return defaultValue;
  if (value === true || value === 'true') return true;
  if (value === false || value === 'false') return false;
  throw new ConnectDataError(`${name} must be true or false`);
}

function delay(milliseconds: number): Promise<void> {
  return milliseconds === 0 ? Promise.resolve() : new Promise((resolve) => setTimeout(resolve, milliseconds));
}
