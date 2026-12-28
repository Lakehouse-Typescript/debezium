import { readFileSync } from 'node:fs';
import type { ConfigDefinition, ConfigFieldDefinition, Configuration } from '../config/configuration.js';
import { ConfigurationError } from '../core/errors.js';
import { TEMPORAL_PRECISION_MODES } from '../relational/temporal-precision.js';
import type { ConnectorConfig } from './connector.js';

export type SkippedOperation = 'c' | 'u' | 'd' | 't';

export const skippedOperationsField: ConfigFieldDefinition = {
  name: 'skipped.operations',
  type: 'list',
  defaultValue: ['t'],
  importance: 'low',
  documentation: 'Streamed operations to leave out: c, u, d, t, or none.',
  validator: (value) => Array.isArray(value) &&
    value.every((operation) => ['c', 'u', 'd', 't', 'none'].includes(operation as string)) &&
    (!value.includes('none') || value.length === 1)
    ? undefined
    : 'must be none or a list of c, u, d, and t',
};

export function timePrecisionModeField(defaultValue: (typeof TEMPORAL_PRECISION_MODES)[number]): ConfigFieldDefinition {
  return {
    name: 'time.precision.mode',
    type: 'string',
    defaultValue,
    allowedValues: [...TEMPORAL_PRECISION_MODES],
    importance: 'medium',
    documentation: 'Representation of dates, times, and timestamps.',
  };
}

export function parseSkippedOperations(parsed: Configuration): readonly SkippedOperation[] {
  return (parsed.getList('skipped.operations') ?? ['t']).filter((name): name is SkippedOperation => name !== 'none');
}

const SELECT_OVERRIDES = 'snapshot.select.statement.overrides';

/** Reads the query of every table named in `snapshot.select.statement.overrides`. */
export function parseSnapshotSelectStatementOverrides(
  parsed: Configuration,
  config: ConnectorConfig,
): Readonly<Record<string, string>> {
  return Object.fromEntries((parsed.getList(SELECT_OVERRIDES) ?? []).map((table) => {
    const query = config[`${SELECT_OVERRIDES}.${table}`];
    if (typeof query !== 'string' || query.trim().length === 0) {
      throw new ConfigurationError(`${SELECT_OVERRIDES}.${table} must contain a SELECT statement`);
    }
    return [table, query];
  }));
}

export interface TlsFiles {
  readonly ca?: Buffer;
  readonly cert?: Buffer;
  readonly key?: Buffer;
  readonly passphrase?: string;
}

/** Reads the certificate files behind the `database.ssl*` options. */
export function parseTlsFiles(parsed: Configuration): TlsFiles {
  const read = (name: string): Buffer | undefined => {
    const path = parsed.getString(name);
    if (path === undefined) return undefined;
    try {
      return readFileSync(path);
    } catch (error) {
      throw new ConfigurationError(`Could not read the file in ${name}`, { cause: error });
    }
  };
  const ca = read('database.sslrootcert');
  const cert = read('database.sslcert');
  const key = read('database.sslkey');
  const passphrase = parsed.getPassword('database.sslpassword')?.value;
  if ((cert === undefined) !== (key === undefined)) {
    throw new ConfigurationError('database.sslcert and database.sslkey must be set together');
  }
  return {
    ...(ca === undefined ? {} : { ca }),
    ...(cert === undefined ? {} : { cert }),
    ...(key === undefined ? {} : { key }),
    ...(passphrase === undefined ? {} : { passphrase }),
  };
}

/** Options read by the worker, converters, transforms, or column mappers rather than by the connector definition. */
const SHARED_OPTIONS = new Set([
  'name', 'connector.class', 'tasks.max', 'transforms', 'predicates', 'config.action.reload', 'exactly.once.support',
  'debezium.sink.type', 'debezium.sink.iceberg.location', 'debezium.sink.iceberg.topic', 'debezium.sink.iceberg.keys',
  'offsets.storage.topic', 'errors.tolerance', 'column.propagate.source.type', 'datatype.propagate.source.type',
]);
const SHARED_OPTION_PREFIXES = [
  'key.converter', 'value.converter', 'header.converter', 'transforms.', 'predicates.', 'topic.creation.', 'transaction.boundary',
  'errors.log.', 'errors.retry.', 'producer.', 'consumer.', 'admin.', 'offset.', 'openlineage.', 'column.mask.',
  'column.truncate.', 'schema.history.', 'snapshot.mode.', `${SELECT_OVERRIDES}.`,
];

/** Names the options that nothing reads, so that a typo or an unsupported Debezium option does not go unnoticed. */
export function unusedConnectorOptions(config: ConnectorConfig, definition: ConfigDefinition): readonly string[] {
  const converterAliases = String(config['converters'] ?? '').split(',').map((alias) => alias.trim())
    .filter((alias) => alias.length > 0).flatMap((alias) => [`${alias}.`, `custom.converter.${alias}.`]);
  const prefixes = [...SHARED_OPTION_PREFIXES, ...converterAliases];
  const defined = new Set(definition.all().map((field) => field.name));
  return Object.keys(config).filter((name) => config[name] !== undefined && config[name] !== null &&
    !defined.has(name) && !SHARED_OPTIONS.has(name) && !prefixes.some((prefix) => name.startsWith(prefix))).sort();
}
