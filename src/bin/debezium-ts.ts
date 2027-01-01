#!/usr/bin/env node
import { createRequire } from 'node:module';
import { readFile } from 'node:fs/promises';
import { assertStoragePathsDoNotOverlap } from '../core/file-system.js';
import { JsonLinesFileSink } from '../core/sink.js';
import { PostgresConnector } from '../postgres/connector.js';
import type { PostgresConnectionOptions, PostgresConnectorOptions } from '../postgres/config.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'debezium-ts' || invokedName === 'debezium-typescript'
  ? invokedName
  : 'debezium';

interface CliConfig extends Omit<
  PostgresConnectorOptions,
  'snapshotter' | 'snapshotterProperties' | 'customConverters' | 'customConverterFactoryRegistry' | 'columnMappers' |
  'topicNamingStrategy'
> {
  readonly checkpointPath?: string;
  readonly outputPath?: string;
}

interface CliArguments {
  readonly configPath: string;
  readonly checkpointPath: string | undefined;
  readonly outputPath: string | undefined;
}

const CLI_CONFIG_FIELDS = {
  connection: true,
  slotName: true,
  publicationName: true,
  pluginName: true,
  dropSlotOnStop: true,
  offsetMismatchStrategy: true,
  slotStreamParams: true,
  slotMaxRetries: true,
  slotRetryDelayMs: true,
  statusUpdateIntervalMs: true,
  streamingBatchSize: true,
  streamingBatchIntervalMs: true,
  streamingBatchMaxBytes: true,
  lsnFlushMode: true,
  flushLsnSource: true,
  lsnFlushTimeoutMs: true,
  lsnFlushTimeoutAction: true,
  replicaIdentityAutosetValues: true,
  topicPrefix: true,
  slotFailover: true,
  publicationAutoCreateMode: true,
  publishViaPartitionRoot: true,
  snapshotMode: true,
  snapshotIsolationMode: true,
  snapshotDelayMs: true,
  tableIncludeList: true,
  tableExcludeList: true,
  snapshotIncludeCollectionList: true,
  columnIncludeList: true,
  columnExcludeList: true,
  skipMessagesWithoutChange: true,
  messagePrefixIncludeList: true,
  messagePrefixExcludeList: true,
  signalDataCollectionList: true,
  readOnly: true,
  incrementalSnapshotChunkSize: true,
  incrementalSnapshotWatermarkingStrategy: true,
  snapshotBatchSize: true,
  snapshotLockingMode: true,
  snapshotLockTimeoutMs: true,
  maxTransactionEvents: true,
  schemaIncludeList: true,
  schemaExcludeList: true,
  messageKeyColumns: true,
  skippedOperations: true,
  snapshotSelectStatementOverrides: true,
  timePrecisionMode: true,
  heartbeatActionQuery: true,
  maxTransactionBytes: true,
  tombstonesOnDelete: true,
  provideTransactionMetadata: true,
  includeSchemaChanges: true,
  includeSchemaComments: true,
  hstoreHandlingMode: true,
  binaryHandlingMode: true,
  pgoutputDataFormat: true,
  pgoutputOrigin: true,
  intervalHandlingMode: true,
  decimalHandlingMode: true,
  moneyFractionDigits: true,
  heartbeatIntervalMs: true,
  heartbeatTopicPrefix: true,
  unavailableValuePlaceholder: true,
  reconnect: true,
  checkpointPath: true,
  outputPath: true,
} as const satisfies Record<keyof CliConfig, true>;

const CONNECTION_CONFIG_FIELDS = {
  host: true,
  port: true,
  database: true,
  user: true,
  password: true,
  ssl: true,
  applicationName: true,
  connectionTimeoutMillis: true,
} as const satisfies Record<keyof PostgresConnectionOptions, true>;

const RECONNECT_CONFIG_FIELDS = {
  initialDelayMs: true,
  maxDelayMs: true,
  maxRetries: true,
} as const;

async function main(): Promise<void> {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../../package.json') as { version: string };
    console.log(version);
    return;
  }
  const args = parseArguments(process.argv.slice(2));
  if (args === null) return;
  const config = await readConfig(args.configPath);
  const checkpointPath = resolvePath(
    args.checkpointPath ?? config.checkpointPath ?? './debezium-offset.json',
    'checkpointPath',
  );
  const outputPath = resolvePath(
    args.outputPath ?? config.outputPath ?? './debezium-events.ndjson',
    'outputPath',
  );
  await assertStoragePathsDoNotOverlap(checkpointPath, outputPath);
  const { checkpointPath: _configuredCheckpoint, outputPath: _configuredOutput, ...connectorOptions } = config;
  const sink = await JsonLinesFileSink.open(outputPath);
  const shutdown = new AbortController();
  const stop = (signal: NodeJS.Signals): void => {
    process.exitCode = signal === 'SIGINT' ? 130 : 143;
    shutdown.abort(new Error(`Shutdown requested by ${signal}`));
  };
  const stopOnInterrupt = (): void => stop('SIGINT');
  const stopOnTermination = (): void => stop('SIGTERM');
  let connector: PostgresConnector | null = null;
  let runError: unknown;
  let runFailed = false;

  process.once('SIGINT', stopOnInterrupt);
  process.once('SIGTERM', stopOnTermination);
  try {
    connector = await PostgresConnector.open(connectorOptions, checkpointPath, sink);
    await connector.run({
      signal: shutdown.signal,
      logger: ({ level, message }) => {
        process.stderr.write(`${new Date().toISOString()} ${level.toUpperCase()} ${message.replace(/\r?\n/g, ' ')}\n`);
      },
    });
  } catch (error) {
    runError = error;
    runFailed = true;
  }

  process.removeListener('SIGINT', stopOnInterrupt);
  process.removeListener('SIGTERM', stopOnTermination);
  try {
    if (connector === null) await sink.close();
    else await connector.close();
  } catch (closeError) {
    if (runFailed) {
      throw new AggregateError([runError, closeError], 'PostgreSQL capture and shutdown both failed');
    }
    throw closeError;
  }
  if (runFailed) throw runError;
}

function parseArguments(args: readonly string[]): CliArguments | null {
  let configPath: string | undefined;
  let checkpointPath: string | undefined;
  let outputPath: string | undefined;
  for (let index = 0; index < args.length; index++) {
    const arg = args[index];
    if (arg === '--help' || arg === '-h') {
      printUsage();
      return null;
    }
    const value = args[index + 1];
    if (arg === '--config') configPath = requireValue(value, arg, index);
    else if (arg === '--checkpoint') checkpointPath = requireValue(value, arg, index);
    else if (arg === '--output') outputPath = requireValue(value, arg, index);
    else throw new Error(`Unknown argument ${String(arg)}. Run ${cliName} --help for usage.`);
    if (arg === '--config' || arg === '--checkpoint' || arg === '--output') index += 1;
  }
  if (configPath === undefined) throw new Error('Pass --config with a JSON configuration file');
  return { configPath, checkpointPath, outputPath };
}

function requireValue(value: string | undefined, flag: string, index: number): string {
  if (value === undefined || value.startsWith('--')) throw new Error(`${flag} requires a value at argument ${index + 1}`);
  return value;
}

function resolvePath(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new Error(`${name} must be a non-empty path`);
  }
  return value;
}

async function readConfig(path: string): Promise<CliConfig> {
  let content: string;
  try {
    content = await readFile(path, 'utf8');
  } catch (error) {
    throw new Error(`Could not read configuration file ${path}`, { cause: error });
  }
  let config: unknown;
  try {
    config = JSON.parse(content) as unknown;
  } catch (error) {
    throw new Error(`Configuration file ${path} contains invalid JSON`, { cause: error });
  }
  if (typeof config !== 'object' || config === null || Array.isArray(config)) {
    throw new Error('Configuration file must contain a JSON object');
  }
  const fields = config as Record<string, unknown>;
  assertKnownFields(fields, CLI_CONFIG_FIELDS, 'configuration');
  const connection = fields.connection;
  if (typeof connection === 'object' && connection !== null && !Array.isArray(connection)) {
    assertKnownFields(connection as Record<string, unknown>, CONNECTION_CONFIG_FIELDS, 'connection');
  }
  const reconnect = fields.reconnect;
  if (typeof reconnect === 'object' && reconnect !== null && !Array.isArray(reconnect)) {
    assertKnownFields(reconnect as Record<string, unknown>, RECONNECT_CONFIG_FIELDS, 'reconnect');
  }
  return config as CliConfig;
}

function assertKnownFields<K extends string>(
  fields: Record<string, unknown>,
  knownFields: Readonly<Record<K, true>>,
  name: string,
): void {
  for (const field of Object.keys(fields)) {
    if (!Object.hasOwn(knownFields, field)) throw new Error(`Unknown ${name} field ${JSON.stringify(field)}`);
  }
}

function printUsage(): void {
  process.stdout.write(
    `Usage: ${cliName} --config <file.json> [--checkpoint <file>] [--output <file>]

Options:
  --config <file>      Read the JSON connector configuration
  --checkpoint <file>  Save capture progress for the next run
  --output <file>      Write captured events to a file
  -h, --help           Show this help
  --version            Print the installed version

Example:
  ${cliName} --config connector.json --checkpoint offsets.json --output events.jsonl
`,
  );
}

main().catch((error: unknown) => {
  process.stderr.write(`${formatError(error)}\n`);
  process.exitCode = 1;
});

function formatError(error: unknown, seen = new Set<Error>()): string {
  if (!(error instanceof Error)) return String(error);
  if (seen.has(error)) return error.message;
  seen.add(error);

  const code = 'code' in error && typeof error.code === 'string' ? ` (${error.code})` : '';
  const message = `${error.message}${code}`;
  if (error instanceof AggregateError) {
    const errors = [...error.errors].map((nested) => formatError(nested, seen));
    if (errors.length > 0) return `${message}: ${errors.join('; ')}`;
  }
  return error.cause === undefined ? message : `${message}: ${formatError(error.cause, seen)}`;
}
