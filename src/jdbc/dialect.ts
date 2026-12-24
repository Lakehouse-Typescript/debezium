import { ConnectDataError, type Schema } from '../connect/data.js';
import type { JdbcInsertMode } from './config.js';
import {
  mySqlColumnDefinition,
  postgresColumnDefinition,
  type JdbcColumnContext,
  type JdbcColumnDefinition,
} from './schema-evolution.js';
import { bindJdbcValue, type JdbcFlavor } from './values.js';

export interface JdbcChangeField {
  readonly name: string;
  readonly schema: Schema | null;
  readonly value: unknown;
}

export interface JdbcTableIdentifier {
  readonly name: string;
}

export interface JdbcTargetColumn {
  readonly name: string;
  /** Database type name, with domains and aliases resolved to their base type. */
  readonly type: string;
  /** Element type when the column is a database array. */
  readonly elementType?: string;
}

export interface JdbcTargetTable {
  readonly table: JdbcTableIdentifier;
  readonly columns: ReadonlyMap<string, JdbcTargetColumn>;
}

export interface JdbcDialect {
  readonly name: string;
  /** Whether DDL can run inside the transaction that writes records. */
  readonly transactionalDdl?: boolean;
  /** Applies the case that the database gives to unquoted names. */
  foldIdentifier?(identifier: string): string;
  quoteIdentifier(identifier: string, force?: boolean): string;
  placeholder(index: number): string;
  insertStatement(table: JdbcTableIdentifier, columns: readonly string[]): string;
  upsertStatement(table: JdbcTableIdentifier, columns: readonly string[], keyColumns: readonly string[]): string;
  updateStatement(table: JdbcTableIdentifier, columns: readonly string[], keyColumns: readonly string[]): string | null;
  deleteStatement(table: JdbcTableIdentifier, keyColumns: readonly string[]): string;
  truncateStatement(table: JdbcTableIdentifier): string;
  /** Converts a Connect value for the target column. Without it, providers receive the Connect value unchanged. */
  bindValue?(field: JdbcChangeField, column: JdbcTargetColumn | undefined, timeZone: string): unknown;
  /** Describes a column for a field. Dialects without it do not support schema.evolution=basic. */
  columnDefinition?(field: JdbcChangeField, context: JdbcColumnContext): JdbcColumnDefinition;
  createTableStatement?(table: JdbcTableIdentifier, columns: readonly JdbcColumnDefinition[], keyColumns: readonly string[]): string;
  addColumnsStatement?(table: JdbcTableIdentifier, columns: readonly JdbcColumnDefinition[]): string;
}

export interface JdbcSinkClient {
  begin(): Promise<void>;
  execute(sql: string, parameters: readonly unknown[]): Promise<void>;
  /** Returns null when the table does not exist. */
  describeTable?(table: JdbcTableIdentifier, exactNames: boolean): Promise<JdbcTargetTable | null>;
  commit(): Promise<void>;
  rollback(): Promise<void>;
  close(): Promise<void>;
}

/** `retriable` errors keep the connection, `disconnected` errors need a new one. */
export type JdbcErrorKind = 'retriable' | 'disconnected' | 'permanent';

export interface JdbcSinkClientProvider {
  readonly name: string;
  readonly schemes: readonly string[];
  readonly dialect: JdbcDialect;
  /** Classifies errors that can succeed on a new attempt. Without it, every error is permanent. */
  classifyError?(error: unknown): JdbcErrorKind;
  connect(options: {
    readonly connectionUrl: string;
    readonly username?: string;
    readonly password?: string;
  }): Promise<JdbcSinkClient>;
}

export function sqlForChange(
  dialect: JdbcDialect,
  table: JdbcTableIdentifier,
  mode: JdbcInsertMode,
  columns: readonly string[],
  keyColumns: readonly string[],
): string | null {
  if (mode === 'insert') return dialect.insertStatement(table, columns);
  if (keyColumns.length === 0) throw new ConnectDataError(`${mode} writes require record key fields`);
  return mode === 'upsert'
    ? dialect.upsertStatement(table, columns, keyColumns)
    : dialect.updateStatement(table, columns, keyColumns);
}

export function parametersForChange(
  columns: readonly string[],
  fields: ReadonlyMap<string, JdbcChangeField>,
  keyColumns: readonly string[],
  keys: ReadonlyMap<string, JdbcChangeField>,
  mode: JdbcInsertMode,
): readonly unknown[] {
  if (mode === 'update') {
    const updateColumns = columns.filter((column) => !keyColumns.includes(column));
    return Object.freeze([
      ...updateColumns.map((column) => requiredField(fields, column).value),
      ...keyColumns.map((column) => requiredField(keys, column).value),
    ]);
  }
  return Object.freeze(columns.map((column) => {
    const key = keys.get(column);
    return key === undefined ? requiredField(fields, column).value : key.value;
  }));
}

export function deleteParameters(
  keyColumns: readonly string[],
  keys: ReadonlyMap<string, JdbcChangeField>,
): readonly unknown[] {
  if (keyColumns.length === 0) throw new ConnectDataError('Delete events require record key fields');
  return Object.freeze(keyColumns.map((column) => requiredField(keys, column).value));
}

function requiredField(fields: ReadonlyMap<string, JdbcChangeField>, name: string): JdbcChangeField {
  const field = fields.get(name);
  if (field === undefined) throw new ConnectDataError(`JDBC record is missing field ${name}`);
  return field;
}

export function createPostgresDialect(quoteIdentifiers: boolean): JdbcDialect {
  return createDialect('postgres', '"', (index) => `$${index}`, quoteIdentifiers, 'postgres');
}

export function createMySqlDialect(quoteIdentifiers: boolean): JdbcDialect {
  return createDialect('mysql', '`', () => '?', quoteIdentifiers, 'mysql');
}

export function createSqlServerDialect(quoteIdentifiers: boolean): JdbcDialect {
  return createDialect('sqlserver', '[]', (index) => `@p${index}`, quoteIdentifiers, 'sqlserver');
}

export function createOracleDialect(quoteIdentifiers: boolean): JdbcDialect {
  return createDialect('oracle', '"', (index) => `:${index}`, quoteIdentifiers, 'oracle');
}

function createDialect(
  name: string,
  quote: '"' | '`' | '[]',
  placeholder: (index: number) => string,
  quoteAll: boolean,
  upsertFlavor: JdbcFlavor,
): JdbcDialect {
  const quoteIdentifier = (identifier: string, force = quoteAll): string => {
    if (identifier.length === 0) throw new ConnectDataError('JDBC identifiers must be non-empty');
    // Only Oracle folds simple lowercase names to another case. Elsewhere quoting them also allows reserved words.
    if (!force && upsertFlavor === 'oracle' && /^[a-z][a-z0-9_]*$/.test(identifier)) return identifier;
    if (quote === '[]') return `[${identifier.replaceAll(']', ']]')}]`;
    const escaped = identifier.replaceAll(quote, quote + quote);
    return quote === '"' ? `"${escaped}"` : `\`${escaped}\``;
  };
  const table = (identifier: JdbcTableIdentifier): string => identifier.name.split('.').map((part) => quoteIdentifier(part)).join('.');
  const columnsSql = (columns: readonly string[]): string => columns.map((column) => quoteIdentifier(column)).join(', ');
  const valuesSql = (count: number): string => Array.from({ length: count }, (_, index) => placeholder(index + 1)).join(', ');
  const assignments = (columns: readonly string[]): string => columns.map((column, index) =>
    `${quoteIdentifier(column)} = ${placeholder(index + 1)}`).join(', ');
  const where = (columns: readonly string[], offset: number): string => columns.map((column, index) =>
    `${quoteIdentifier(column)} = ${placeholder(offset + index + 1)}`).join(' AND ');
  const dialect: JdbcDialect = {
    name,
    quoteIdentifier,
    placeholder,
    insertStatement(identifier: JdbcTableIdentifier, columns: readonly string[]) {
      if (columns.length === 0) {
        return upsertFlavor === 'postgres'
          ? `INSERT INTO ${table(identifier)} DEFAULT VALUES`
          : upsertFlavor === 'mysql'
            ? `INSERT INTO ${table(identifier)} () VALUES ()`
            : `INSERT INTO ${table(identifier)} DEFAULT VALUES`;
      }
      return `INSERT INTO ${table(identifier)} (${columnsSql(columns)}) VALUES (${valuesSql(columns.length)})`;
    },
    upsertStatement(identifier: JdbcTableIdentifier, columns: readonly string[], keyColumns: readonly string[]) {
      if (keyColumns.length === 0) throw new ConnectDataError('Upsert requires record key fields');
      const nonKeyColumns = columns.filter((column) => !keyColumns.includes(column));
      const insert = this.insertStatement(identifier, columns);
      if (upsertFlavor === 'sqlserver') {
        const source = `USING (VALUES (${valuesSql(columns.length)})) AS source (${columnsSql(columns)})`;
        const condition = keyColumns.map((column) =>
          `target.${quoteIdentifier(column)} = source.${quoteIdentifier(column)}`).join(' AND ');
        const matched = nonKeyColumns.length === 0 ? '' :
          ` WHEN MATCHED THEN UPDATE SET ${nonKeyColumns.map((column) =>
            `${quoteIdentifier(column)} = source.${quoteIdentifier(column)}`).join(', ')}`;
        const insertClause = ` WHEN NOT MATCHED BY TARGET THEN INSERT (${columnsSql(columns)}) ` +
          `VALUES (${columns.map((column) => `source.${quoteIdentifier(column)}`).join(', ')})`;
        return `MERGE INTO ${table(identifier)} AS target ${source} ON (${condition})${matched}${insertClause};`;
      }
      if (upsertFlavor === 'oracle') {
        const source = `USING (SELECT ${columns.map((column, index) =>
          `${placeholder(index + 1)} AS ${quoteIdentifier(column)}`).join(', ')} FROM DUAL) source`;
        const condition = keyColumns.map((column) =>
          `target.${quoteIdentifier(column)} = source.${quoteIdentifier(column)}`).join(' AND ');
        const matched = nonKeyColumns.length === 0 ? '' :
          ` WHEN MATCHED THEN UPDATE SET ${nonKeyColumns.map((column) =>
            `${quoteIdentifier(column)} = source.${quoteIdentifier(column)}`).join(', ')}`;
        const insertClause = ` WHEN NOT MATCHED THEN INSERT (${columnsSql(columns)}) ` +
          `VALUES (${columns.map((column) => `source.${quoteIdentifier(column)}`).join(', ')})`;
        return `MERGE INTO ${table(identifier)} target ${source} ON (${condition})${matched}${insertClause}`;
      }
      if (upsertFlavor === 'postgres') {
        const conflict = columnsSql(keyColumns);
        const action = nonKeyColumns.length === 0
          ? 'DO NOTHING'
          : `DO UPDATE SET ${nonKeyColumns.map((column) =>
            `${quoteIdentifier(column)} = EXCLUDED.${quoteIdentifier(column)}`).join(', ')}`;
        return `${insert} ON CONFLICT (${conflict}) ${action}`;
      }
      const action = nonKeyColumns.length === 0
        ? `${quoteIdentifier(keyColumns[0]!)} = ${quoteIdentifier(keyColumns[0]!)}`
        : nonKeyColumns.map((column) => `${quoteIdentifier(column)} = VALUES(${quoteIdentifier(column)})`).join(', ');
      return `${insert} ON DUPLICATE KEY UPDATE ${action}`;
    },
    updateStatement(identifier: JdbcTableIdentifier, columns: readonly string[], keyColumns: readonly string[]) {
      const nonKeyColumns = columns.filter((column) => !keyColumns.includes(column));
      if (nonKeyColumns.length === 0) return null;
      return `UPDATE ${table(identifier)} SET ${assignments(nonKeyColumns)} WHERE ${where(keyColumns, nonKeyColumns.length)}`;
    },
    deleteStatement(identifier: JdbcTableIdentifier, keyColumns: readonly string[]) {
      if (keyColumns.length === 0) throw new ConnectDataError('Delete requires record key fields');
      return `DELETE FROM ${table(identifier)} WHERE ${where(keyColumns, 0)}`;
    },
    truncateStatement(identifier: JdbcTableIdentifier) { return `TRUNCATE TABLE ${table(identifier)}`; },
    ...(upsertFlavor === 'postgres' ? { foldIdentifier: foldPostgresIdentifier } : {}),
    bindValue: (field, column, timeZone) => bindJdbcValue(upsertFlavor, field, column, timeZone),
    ...(upsertFlavor === 'postgres' || upsertFlavor === 'mysql' ? {
      transactionalDdl: upsertFlavor === 'postgres',
      columnDefinition: upsertFlavor === 'postgres' ? postgresColumnDefinition : mySqlColumnDefinition,
      createTableStatement(identifier: JdbcTableIdentifier, columns: readonly JdbcColumnDefinition[], keyColumns: readonly string[]) {
        const definitions = columns.map((column) => `${quoteIdentifier(column.name)} ${column.definition}`);
        if (keyColumns.length > 0) definitions.push(`PRIMARY KEY (${columnsSql(keyColumns)})`);
        return `CREATE TABLE IF NOT EXISTS ${table(identifier)} (${definitions.join(', ')})`;
      },
      addColumnsStatement(identifier: JdbcTableIdentifier, columns: readonly JdbcColumnDefinition[]) {
        return `ALTER TABLE ${table(identifier)} ${columns.map((column) =>
          `ADD COLUMN ${quoteIdentifier(column.name)} ${column.definition}`).join(', ')}`;
      },
    } : {}),
  };
  return Object.freeze(dialect);
}

export function foldPostgresIdentifier(identifier: string): string {
  return identifier.replace(/[A-Z]/g, (letter) => letter.toLowerCase());
}
