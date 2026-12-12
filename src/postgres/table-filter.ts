import { compileWholeValueRegex } from '../core/regex.js';

export type PostgresTableMatcher = (schema: string, table: string) => boolean;

export function createPostgresTableMatcher(
  tableIncludeList: readonly string[],
  tableExcludeList: readonly string[],
): PostgresTableMatcher {
  const includes = tableIncludeList.map(compileWholeValueRegex);
  const excludes = tableExcludeList.map(compileWholeValueRegex);
  return (schema, table) => {
    const name = `${schema}.${table}`;
    return (includes.length === 0 || includes.some((pattern) => pattern.test(name))) &&
      !excludes.some((pattern) => pattern.test(name));
  };
}
