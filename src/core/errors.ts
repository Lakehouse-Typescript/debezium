export class DebeziumError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class ConfigurationError extends DebeziumError {}

export class CheckpointError extends DebeziumError {}

export class SourceError extends DebeziumError {}

export class SinkError extends DebeziumError {}
