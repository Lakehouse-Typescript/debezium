export type PostgresConnectorLogLevel = 'info' | 'warn';

export interface PostgresConnectorLogEntry {
  readonly level: PostgresConnectorLogLevel;
  readonly message: string;
}

export type PostgresConnectorLogger = (entry: PostgresConnectorLogEntry) => void;
