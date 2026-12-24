import { resolveMessageKeyColumns } from '../relational/message-key-columns.js';
import type { NormalizedPostgresConnectorOptions } from './config.js';

/** The columns `messageKeyColumns` selects as the key of a table, if any. */
export function messageKeyColumnsFor(
  options: NormalizedPostgresConnectorOptions,
  schema: string,
  table: string,
  columns: readonly string[],
): readonly string[] | undefined {
  const name = `${schema}.${table}`;
  return resolveMessageKeyColumns(options.messageKeyColumns, [name, `${options.connection.database}.${name}`], columns);
}
