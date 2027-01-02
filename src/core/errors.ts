import { DebeziumError } from '../error-definitions.js';
export { DebeziumError } from '../error-definitions.js';

export class ConfigurationError extends DebeziumError {}

export class CheckpointError extends DebeziumError {}

export class SourceError extends DebeziumError {}

export class SinkError extends DebeziumError {}

export function isCheckpointError(error: unknown): error is CheckpointError {
  return error instanceof CheckpointError;
}

export function isConfigurationError(error: unknown): error is ConfigurationError {
  return error instanceof ConfigurationError;
}

export function isSinkError(error: unknown): error is SinkError {
  return error instanceof SinkError;
}

export function isSourceError(error: unknown): error is SourceError {
  return error instanceof SourceError;
}
