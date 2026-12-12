import { open, mkdir, readFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import type { SchemaChangeColumnMetadata } from '../core/types.js';
import { ConnectDataError } from './data.js';
import type { SourceOffset } from './connector.js';

export interface SchemaHistoryColumn extends SchemaChangeColumnMetadata {
  readonly hasDefaultValue?: boolean;
  readonly oracle?: Readonly<{ octetLength: number }>;
}

export interface SchemaHistoryTableSchema {
  readonly database?: string;
  readonly schema?: string;
  readonly name?: string;
  readonly defaultCharsetName?: string | null;
  readonly comment?: string | null;
  readonly primaryKeyColumnNames: readonly string[];
  readonly columns: readonly SchemaHistoryColumn[];
  readonly attributes?: readonly Readonly<{ name: string; value: string }>[];
  readonly connectorMetadata?: Readonly<Record<string, unknown>>;
}

export interface SchemaHistoryTableChange {
  readonly type: 'CREATE' | 'ALTER' | 'DROP';
  readonly id: string;
  readonly previousId?: string;
  readonly table?: SchemaHistoryTableSchema;
}

export interface SchemaHistoryRecord {
  readonly source: Readonly<Record<string, unknown>>;
  readonly position: SourceOffset;
  readonly databaseName?: string | null;
  readonly schemaName?: string | null;
  readonly ddl?: string | null;
  readonly tableChanges?: readonly SchemaHistoryTableChange[];
  readonly ts_ms: number;
}

export interface SchemaHistoryStore {
  load(): Promise<readonly SchemaHistoryRecord[]>;
  append(record: SchemaHistoryRecord): Promise<void>;
  close?(): Promise<void>;
}

export class MemorySchemaHistoryStore implements SchemaHistoryStore {
  private readonly records: SchemaHistoryRecord[] = [];

  async load(): Promise<readonly SchemaHistoryRecord[]> {
    return Object.freeze([...this.records]);
  }

  async append(record: SchemaHistoryRecord): Promise<void> {
    this.records.push(record);
  }
}

export class FileSchemaHistoryStore implements SchemaHistoryStore {
  readonly filename: string;
  private records: SchemaHistoryRecord[] | null = null;
  private writes: Promise<void> = Promise.resolve();

  constructor(filename: string) {
    if (typeof filename !== 'string' || filename.trim().length === 0) {
      throw new ConnectDataError('Schema history filename must be a non-empty string');
    }
    this.filename = resolve(filename);
  }

  async load(): Promise<readonly SchemaHistoryRecord[]> {
    if (this.records !== null) return Object.freeze([...this.records]);
    const parent = dirname(this.filename);
    await mkdir(parent, { recursive: true });
    const file = await open(this.filename, 'a');
    await file.close();
    const contents = await readFile(this.filename, 'utf8');
    const records: SchemaHistoryRecord[] = [];
    for (const [index, line] of contents.split(/\r?\n/).entries()) {
      if (line.length === 0) continue;
      let value: unknown;
      try {
        value = JSON.parse(line);
      } catch (error) {
        throw new ConnectDataError(`Schema history file contains invalid JSON on line ${index + 1}`, { cause: error });
      }
      records.push(parseSchemaHistoryRecordValue(value, `line ${index + 1}`));
    }
    this.records = records;
    return Object.freeze([...records]);
  }

  async append(record: SchemaHistoryRecord): Promise<void> {
    await this.load();
    const line = JSON.stringify(record);
    if (line === undefined) throw new ConnectDataError('Schema history record cannot be serialized as JSON');
    const write = this.writes.then(async () => {
      const file = await open(this.filename, 'a');
      try {
        await file.writeFile(line + '\n', 'utf8');
        await file.sync();
      } finally {
        await file.close();
      }
      this.records!.push(record);
    });
    this.writes = write.catch(() => undefined);
    await write;
  }
}

export function quoteSchemaHistoryTableId(database: string, name: string): string {
  return quoteSchemaHistoryTableIdParts([database, name]);
}

export function quoteSchemaHistoryTableIdParts(parts: readonly string[]): string {
  if (!Array.isArray(parts) || parts.length < 2 || parts.some((part) => typeof part !== 'string' || part.length === 0)) {
    throw new ConnectDataError('Schema history table id requires at least two non-empty identifiers');
  }
  return parts.map(quoteSchemaHistoryIdentifier).join('.');
}

export function parseSchemaHistoryTableId(identifier: string): Readonly<{ database: string; name: string }> {
  const parts = parseSchemaHistoryTableIdParts(identifier);
  return Object.freeze({ database: parts[parts.length - 2]!, name: parts[parts.length - 1]! });
}

export function parseSchemaHistoryTableIdParts(identifier: string): readonly string[] {
  if (typeof identifier !== 'string' || identifier.length === 0) {
    throw new ConnectDataError('Schema history table id must be a non-empty string');
  }
  const parts: string[] = [];
  let value = '';
  let quote: '"' | '`' | null = null;
  for (let index = 0; index < identifier.length; index++) {
    const character = identifier[index]!;
    if (quote !== null) {
      if (character === quote && identifier[index + 1] === quote) {
        value += quote;
        index++;
      } else if (character === quote) {
        quote = null;
      } else {
        value += character;
      }
    } else if (character === '"' || character === '`') {
      quote = character;
    } else if (character === '.') {
      parts.push(value.trim());
      value = '';
    } else {
      value += character;
    }
  }
  parts.push(value.trim());
  if (quote !== null || parts.length < 2 || parts.some((part) => part.length === 0)) {
    throw new ConnectDataError(`Schema history contains an invalid table id: ${identifier}`);
  }
  return Object.freeze(parts);
}

function quoteSchemaHistoryIdentifier(value: string): string {
  return '"' + value.replaceAll('"', '""') + '"';
}

export function parseSchemaHistoryRecordValue(value: unknown, location = 'record'): SchemaHistoryRecord {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ConnectDataError(`Schema history ${location} must be an object`);
  }
  const record = value as Record<string, unknown>;
  if (!isObject(record.source) || !isObject(record.position)) {
    throw new ConnectDataError(`Schema history ${location} must contain source and position objects`);
  }
  const timestamp = record.ts_ms;
  const tableChanges = record.tableChanges;
  if (tableChanges !== undefined && !Array.isArray(tableChanges)) {
    throw new ConnectDataError(`Schema history ${location} has invalid tableChanges`);
  }
  return Object.freeze({
    source: Object.freeze({ ...record.source }),
    position: Object.freeze({ ...record.position }),
    ...(typeof record.databaseName === 'string' || record.databaseName === null ? { databaseName: record.databaseName } : {}),
    ...(typeof record.schemaName === 'string' || record.schemaName === null ? { schemaName: record.schemaName } : {}),
    ...(typeof record.ddl === 'string' || record.ddl === null ? { ddl: record.ddl } : {}),
    ...(tableChanges === undefined
      ? {}
      : { tableChanges: Object.freeze(tableChanges.map((change) => parseSchemaHistoryTableChange(change, location))) }),
    ts_ms: typeof timestamp === 'number' && Number.isFinite(timestamp) ? timestamp : 0,
  });
}

function parseSchemaHistoryTableChange(value: unknown, location: string): SchemaHistoryTableChange {
  if (!isObject(value) ||
    (value.type !== 'CREATE' && value.type !== 'ALTER' && value.type !== 'DROP') ||
    typeof value.id !== 'string' ||
    (value.previousId !== undefined && typeof value.previousId !== 'string')) {
    throw new ConnectDataError(`Schema history ${location} has an invalid table change`);
  }
  const table = value.table;
  if (table !== undefined &&
    (!isObject(table) || !Array.isArray(table.primaryKeyColumnNames) || !Array.isArray(table.columns) ||
      !table.primaryKeyColumnNames.every((name) => typeof name === 'string') ||
      !table.columns.every(isObject))) {
    throw new ConnectDataError(`Schema history ${location} has invalid table metadata`);
  }
  return Object.freeze({
    type: value.type,
    id: value.id,
    ...(typeof value.previousId === 'string' ? { previousId: value.previousId } : {}),
    ...(table === undefined ? {} : { table: table as unknown as SchemaHistoryTableSchema }),
  });
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
