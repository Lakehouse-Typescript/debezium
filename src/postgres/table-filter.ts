import { compileWholeValueRegex } from '../core/regex.js';

export type PostgresTableMatcher = (schema: string, table: string) => boolean;

export interface PostgresTableFilter {
  readonly schemaIncludeList?: readonly string[];
  readonly schemaExcludeList?: readonly string[];
  readonly tableIncludeList?: readonly string[];
  readonly tableExcludeList?: readonly string[];
}

/** Matches tables whose schema and full `schema.table` name both pass their include and exclude lists. */
export function createPostgresTableMatcher(filter: PostgresTableFilter): PostgresTableMatcher {
  const matchesSchema = createListMatcher(filter.schemaIncludeList, filter.schemaExcludeList);
  const matchesTable = createListMatcher(filter.tableIncludeList, filter.tableExcludeList);
  return (schema, table) => matchesSchema(schema) && matchesTable(`${schema}.${table}`);
}

function createListMatcher(
  includeList: readonly string[] = [],
  excludeList: readonly string[] = [],
): (name: string) => boolean {
  const includes = includeList.map(compileWholeValueRegex);
  const excludes = excludeList.map(compileWholeValueRegex);
  return (name) => (includes.length === 0 || includes.some((pattern) => pattern.test(name))) &&
    !excludes.some((pattern) => pattern.test(name));
}
