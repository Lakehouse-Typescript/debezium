import { ConfigurationError } from '../core/errors.js';

export interface MessageKeyColumnMapping {
  readonly tablePattern: RegExp;
  readonly columnNames: readonly string[];
}

/** Parses Debezium's `message.key.columns`: `<table-pattern>:<column>[,<column>...][;...]`. */
export function parseMessageKeyColumns(value: string | undefined): readonly MessageKeyColumnMapping[] {
  if (value === undefined) return Object.freeze([]);
  if (value.trim().length === 0) throw new ConfigurationError('message.key.columns must not be empty');
  return Object.freeze(value.split(';').map((entry) => {
    const match = /^\s*([^:]+):([^:,]+(?:,[^:,]+)*)\s*$/.exec(entry);
    const tablePatternText = match?.[1]?.trim() ?? '';
    const columnNames = match?.[2]?.split(',').map((name) => name.trim()) ?? [];
    if (tablePatternText.length === 0 || columnNames.length === 0 || columnNames.includes('')) {
      throw new ConfigurationError(
        `message.key.columns entry ${entry} must use <table-pattern>:<column>[,<column>...] form`,
      );
    }
    let tablePattern: RegExp;
    try {
      tablePattern = new RegExp(`^(?:${tablePatternText})$`);
    } catch (error) {
      throw new ConfigurationError('message.key.columns contains an invalid table pattern', { cause: error });
    }
    return Object.freeze({ tablePattern, columnNames: Object.freeze(columnNames) });
  }));
}

/** Returns the configured key of a table in column order, or undefined when its primary key applies. */
export function resolveMessageKeyColumns(
  mappings: readonly MessageKeyColumnMapping[],
  tableNames: readonly string[],
  columnNames: readonly string[],
): readonly string[] | undefined {
  if (mappings.length === 0) return undefined;
  const selected = new Set<string>();
  for (const mapping of mappings) {
    if (!tableNames.some((tableName) => mapping.tablePattern.test(tableName))) continue;
    for (const name of columnNames) if (mapping.columnNames.includes(name)) selected.add(name);
  }
  return selected.size === 0 ? undefined : Object.freeze([...selected]);
}
