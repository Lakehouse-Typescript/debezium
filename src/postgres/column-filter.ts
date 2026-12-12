import type { JsonObject } from '../core/types.js';
import { compileWholeValueRegex } from '../core/regex.js';

export interface PostgresColumnMatcher {
  readonly isFiltering: boolean;
  matches(schema: string, table: string, column: string): boolean;
}

export function createPostgresColumnMatcher(
  columnIncludeList: readonly string[],
  columnExcludeList: readonly string[],
): PostgresColumnMatcher {
  const includes = columnIncludeList.map(compileWholeValueRegex);
  const excludes = columnExcludeList.map(compileWholeValueRegex);
  if (includes.length === 0 && excludes.length === 0) {
    return { isFiltering: false, matches: () => true };
  }
  return {
    isFiltering: true,
    matches: (schema, table, column) => {
      const name = `${schema}.${table}.${column}`;
      return (includes.length === 0 || includes.some((pattern) => pattern.test(name))) &&
        !excludes.some((pattern) => pattern.test(name));
    },
  };
}

export function filterPostgresRow(
  row: JsonObject | null,
  schema: string,
  table: string,
  matcher: PostgresColumnMatcher,
): JsonObject | null {
  if (row === null || !matcher.isFiltering) return row;
  const filtered = Object.create(null) as JsonObject;
  for (const [column, value] of Object.entries(row)) {
    if (matcher.matches(schema, table, column)) filtered[column] = value;
  }
  return filtered;
}
