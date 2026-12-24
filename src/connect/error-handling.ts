import { ConnectDataError } from './data.js';

const MAX_TIMER_DELAY_MS = 2_147_483_647;
const CONNECT_RETRY_MIN_DELAY_MS = 300;
const CONNECT_RETRY_DEFAULT_MAX_DELAY_MS = 60_000;
const DEFAULT_DLQ_REPLICATION_FACTOR = 3;

export type ConnectErrorTolerance = 'none' | 'all';

export type ConnectConversionStage = 'KEY_CONVERTER' | 'VALUE_CONVERTER' | 'HEADER_CONVERTER';

export interface ConnectErrorHandlingSettings {
  readonly tolerance: ConnectErrorTolerance;
  readonly retryTimeoutMs: number;
  readonly retryDelayMs: number;
  readonly retryUsesConnectBackoff: boolean;
  readonly retryMaxDelayMs: number;
  readonly logEnabled: boolean;
  readonly logIncludeRecord: boolean;
  readonly deadLetterQueueTopic?: string;
  readonly deadLetterQueueReplicationFactor: number;
  readonly deadLetterQueueContextHeaders: boolean;
}

export interface ConnectErrorHandlingFallbacks {
  readonly retryTimeoutMs?: number;
  readonly retryDelayMs?: number;
}

export function createConnectErrorHandlingSettings(
  config: Readonly<Record<string, string>>,
  fallbacks: ConnectErrorHandlingFallbacks = {},
): ConnectErrorHandlingSettings {
  const retryUsesConnectBackoff = config['errors.retry.timeout'] !== undefined ||
    config['errors.retry.delay.max.ms'] !== undefined;
  const retryDelayMs = fallbacks.retryDelayMs ?? 1000;
  const retryTimeoutMs = configuredRetryTimeout(config['errors.retry.timeout'], fallbacks.retryTimeoutMs ?? 0);
  const retryMaxDelayMs = configuredRetryDelayMax(
    config['errors.retry.delay.max.ms'],
    retryUsesConnectBackoff ? CONNECT_RETRY_DEFAULT_MAX_DELAY_MS : retryDelayMs,
  );
  validateTimer(retryDelayMs, 'retryDelayMs');
  validateTimer(retryMaxDelayMs, 'errors.retry.delay.max.ms');
  if (retryUsesConnectBackoff && retryMaxDelayMs < 1) {
    throw new ConnectDataError('errors.retry.delay.max.ms must be a positive integer');
  }

  const deadLetterQueueTopic = configuredDeadLetterQueueTopic(config['errors.deadletterqueue.topic.name']);
  return Object.freeze({
    tolerance: configuredErrorTolerance(config['errors.tolerance']),
    retryTimeoutMs,
    retryDelayMs,
    retryUsesConnectBackoff,
    retryMaxDelayMs,
    logEnabled: configuredErrorBoolean(config['errors.log.enable'], false, 'errors.log.enable'),
    logIncludeRecord: configuredErrorBoolean(
      config['errors.log.include.messages'], false, 'errors.log.include.messages'),
    ...(deadLetterQueueTopic === undefined ? {} : { deadLetterQueueTopic }),
    deadLetterQueueReplicationFactor: configuredDlqReplicationFactor(
      config['errors.deadletterqueue.topic.replication.factor']),
    deadLetterQueueContextHeaders: configuredErrorBoolean(
      config['errors.deadletterqueue.context.headers.enable'], false,
      'errors.deadletterqueue.context.headers.enable'),
  });
}

export function connectRetryBackoff(attempt: number, maximumDelayMs: number): number {
  const delay = CONNECT_RETRY_MIN_DELAY_MS * (2 ** attempt);
  if (delay <= maximumDelayMs) return delay;
  return Math.floor(Math.random() * maximumDelayMs);
}

function configuredRetryTimeout(value: string | undefined, fallback: number): number {
  if (value === undefined) return fallback;
  const timeout = integerValue(value, 'errors.retry.timeout');
  if (timeout < -1) throw new ConnectDataError('errors.retry.timeout must be -1 or a non-negative safe integer');
  return timeout;
}

function configuredRetryDelayMax(value: string | undefined, fallback: number): number {
  if (value === undefined) return fallback;
  const delay = integerValue(value, 'errors.retry.delay.max.ms');
  if (delay < 0 || delay > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`errors.retry.delay.max.ms must be between 1 and ${MAX_TIMER_DELAY_MS}`);
  }
  return delay;
}

function configuredErrorTolerance(value: string | undefined): ConnectErrorTolerance {
  if (value === undefined) return 'none';
  const tolerance = value.trim().toLowerCase();
  if (tolerance !== 'none' && tolerance !== 'all') {
    throw new ConnectDataError('errors.tolerance must be none or all');
  }
  return tolerance;
}

function configuredErrorBoolean(value: string | undefined, fallback: boolean, name: string): boolean {
  if (value === undefined) return fallback;
  const normalized = value.trim().toLowerCase();
  if (normalized === 'true') return true;
  if (normalized === 'false') return false;
  throw new ConnectDataError(`${name} must be true or false`);
}

function configuredDeadLetterQueueTopic(value: string | undefined): string | undefined {
  if (value === undefined || value.trim().length === 0) return undefined;
  return value.trim();
}

function configuredDlqReplicationFactor(value: string | undefined): number {
  if (value === undefined) return DEFAULT_DLQ_REPLICATION_FACTOR;
  const factor = integerValue(value, 'errors.deadletterqueue.topic.replication.factor');
  if (factor < 1 || factor > 32_767) {
    throw new ConnectDataError('errors.deadletterqueue.topic.replication.factor must be a positive short integer');
  }
  return factor;
}

function integerValue(value: string, name: string): number {
  if (value.trim().length === 0) throw new ConnectDataError(`${name} must be an integer`);
  const parsed = Number(value.trim());
  if (!Number.isSafeInteger(parsed)) throw new ConnectDataError(`${name} must be a safe integer`);
  return parsed;
}

function validateTimer(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_TIMER_DELAY_MS) {
    throw new ConnectDataError(`${name} must be an integer between 0 and ${MAX_TIMER_DELAY_MS}`);
  }
}
