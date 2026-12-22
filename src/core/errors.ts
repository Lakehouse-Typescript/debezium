import { DebeziumError } from '../error-definitions.js';
export { DebeziumError } from '../error-definitions.js';

export class ConfigurationError extends DebeziumError {}

export class CheckpointError extends DebeziumError {}

export class SourceError extends DebeziumError {}

export class SinkError extends DebeziumError {}
