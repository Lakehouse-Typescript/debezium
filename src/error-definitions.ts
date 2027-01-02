export class ConnectDataError extends TypeError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class DebeziumError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export class RetriableConnectError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export function isDebeziumError(error: unknown): error is DebeziumError {
  return error instanceof DebeziumError;
}

export function isConnectDataError(error: unknown): error is ConnectDataError {
  return error instanceof ConnectDataError;
}

export function isRetriableConnectError(error: unknown): error is RetriableConnectError {
  return error instanceof RetriableConnectError;
}
