import type { SourceOffset } from '../connect/connector.js';
import { optionalDependency } from '../core/optional-dependency.js';
import {
  parseSchemaHistoryTableId,
  quoteSchemaHistoryTableId,
  type SchemaHistoryRecord,
  type SchemaHistoryTableChange,
  type SchemaHistoryTableSchema,
} from '../connect/schema-history.js';
import type { SchemaChangeTable } from '../connect/schema-change.js';
import type { BinlogTableCatalog, BinlogTableName } from './ddl.js';

const optionalVlaskyZongji = optionalDependency<typeof import('@vlasky/zongji')>('@vlasky/zongji');

/** Rebuilds the table definitions that were in effect at an offset. */
export function restoreSchemaHistory(
  catalog: BinlogTableCatalog,
  records: readonly SchemaHistoryRecord[],
  topicPrefix: string,
  offset: SourceOffset,
): void {
  for (const record of records) {
    const sourceName = record.source.name ?? record.source.server;
    if (typeof sourceName === 'string' && sourceName !== topicPrefix) continue;
    if (!binlogHistoryPositionAtOrBefore(record.position, offset)) continue;
    if (isSnapshotHistoryPosition(record.position)) catalog.clear();
    for (const change of record.tableChanges ?? []) {
      const id = parseSchemaHistoryTableId(change.id);
      if (change.previousId !== undefined) {
        const previous = parseSchemaHistoryTableId(change.previousId);
        catalog.delete(previous.database, previous.name);
      }
      if (change.type === 'DROP' || change.table === undefined) {
        catalog.delete(id.database, id.name);
        continue;
      }
      catalog.set(schemaTableFromHistory(change.table, change.table.database ?? id.database, change.table.name ?? id.name));
    }
  }
}

export function serializeSchemaHistoryTableChange(
  type: SchemaHistoryTableChange['type'],
  database: string,
  name: string,
  table: SchemaChangeTable | null,
  previous?: BinlogTableName,
): SchemaHistoryTableChange {
  const serializedTable: SchemaHistoryTableSchema | undefined = table === null
    ? undefined
    : Object.freeze({
      defaultCharsetName: table.defaultCharsetName ?? null,
      comment: table.comment ?? null,
      primaryKeyColumnNames: Object.freeze([...table.primaryKeyColumnNames]),
      columns: Object.freeze(table.columns.map((column) => Object.freeze({
        name: column.name,
        jdbcType: column.jdbcType,
        ...(column.nativeType == null ? {} : { nativeType: column.nativeType }),
        typeName: column.typeName,
        ...(column.typeExpression == null ? {} : { typeExpression: column.typeExpression }),
        ...(column.charsetName == null ? {} : { charsetName: column.charsetName }),
        ...(column.length == null ? {} : { length: column.length }),
        ...(column.scale == null ? {} : { scale: column.scale }),
        position: column.position,
        ...(column.optional == null ? {} : { optional: column.optional }),
        ...(column.autoIncremented == null ? {} : { autoIncremented: column.autoIncremented }),
        ...(column.generated == null ? {} : { generated: column.generated }),
        ...(column.comment == null ? {} : { comment: column.comment }),
        hasDefaultValue: column.defaultValueExpression != null,
        ...(column.defaultValueExpression == null ? {} : { defaultValueExpression: column.defaultValueExpression }),
        ...(column.enumValues == null ? {} : { enumValues: Object.freeze([...column.enumValues]) }),
      }))),
      attributes: Object.freeze([]),
    });
  return Object.freeze({
    type,
    id: quoteSchemaHistoryTableId(database, name),
    ...(previous === undefined ? {} : { previousId: quoteSchemaHistoryTableId(previous.database, previous.name) }),
    ...(serializedTable === undefined ? {} : { table: serializedTable }),
  });
}

function schemaTableFromHistory(
  history: SchemaHistoryTableSchema,
  database: string,
  name: string,
): SchemaChangeTable {
  return Object.freeze({
    database,
    name,
    ...(history.defaultCharsetName === undefined ? {} : { defaultCharsetName: history.defaultCharsetName }),
    ...(history.comment === undefined ? {} : { comment: history.comment }),
    primaryKeyColumnNames: Object.freeze([...history.primaryKeyColumnNames]),
    columns: Object.freeze(history.columns.map((column) => Object.freeze({ ...column }))),
  });
}

function binlogHistoryPositionAtOrBefore(recorded: SourceOffset, desired: SourceOffset): boolean {
  const recordedGtids = typeof recorded.gtids === 'string' && recorded.gtids.length > 0 ? recorded.gtids : null;
  const desiredGtids = typeof desired.gtids === 'string' && desired.gtids.length > 0 ? desired.gtids : null;
  if (desiredGtids !== null) {
    if (recordedGtids === null) return true;
    const mariaDbPosition = isMariaDbGtidPosition(recordedGtids) && isMariaDbGtidPosition(desiredGtids);
    if (mariaDbPosition) {
      const recordedEntries = recordedGtids.split(',');
      const desiredSet = optionalVlaskyZongji.MariadbGtidPosition.parse(desiredGtids);
      if (recordedGtids !== desiredGtids) {
        return recordedEntries.every((gtid) => desiredSet.covers(gtid));
      }
      if (!isSnapshotHistoryPosition(recorded) && isSnapshotHistoryPosition(desired)) return false;
      return (sourcePositionNumber(recorded.row) ?? 0) <=
        (sourcePositionNumber(desired.row) ?? Number.MAX_SAFE_INTEGER);
    }
    const recordedSet = optionalVlaskyZongji.GtidSet.parse(recordedGtids).toString();
    const desiredSet = optionalVlaskyZongji.GtidSet.parse(desiredGtids).toString();
    if (recordedSet !== desiredSet) {
      return mysqlGtidSetIsContainedWithin(recordedSet, desiredSet);
    }
    if (!isSnapshotHistoryPosition(recorded) && isSnapshotHistoryPosition(desired)) return false;
    return (sourcePositionNumber(recorded.row) ?? 0) <=
      (sourcePositionNumber(desired.row) ?? Number.MAX_SAFE_INTEGER);
  }
  if (recordedGtids !== null) return false;

  const recordedFile = typeof recorded.file === 'string' ? recorded.file : null;
  const desiredFile = typeof desired.file === 'string' ? desired.file : null;
  if (recordedFile !== null && desiredFile !== null && recordedFile !== desiredFile) {
    const recordedParts = /^(.*?)(\d+)$/.exec(recordedFile);
    const desiredParts = /^(.*?)(\d+)$/.exec(desiredFile);
    if (recordedParts === null || desiredParts === null || recordedParts[1] !== desiredParts[1]) return true;
    const recordedSequence = Number(recordedParts[2]);
    const desiredSequence = Number(desiredParts[2]);
    if (recordedSequence !== desiredSequence) return recordedSequence < desiredSequence;
  }
  const recordedPosition = sourcePositionNumber(recorded.pos);
  const desiredPosition = sourcePositionNumber(desired.pos);
  if (recordedPosition === null || desiredPosition === null) return true;
  if (recordedPosition !== desiredPosition) return recordedPosition < desiredPosition;
  const recordedRow = sourcePositionNumber(recorded.row) ?? 0;
  const desiredRow = sourcePositionNumber(desired.row) ?? Number.MAX_SAFE_INTEGER;
  return recordedRow <= desiredRow;
}

function isMariaDbGtidPosition(value: string): boolean {
  return /^\d+-\d+-\d+(?:,\d+-\d+-\d+)*$/.test(value);
}

function mysqlGtidSetIsContainedWithin(recorded: string, desired: string): boolean {
  const recordedIntervals = parseMysqlGtidSet(recorded);
  const desiredIntervals = parseMysqlGtidSet(desired);
  for (const [source, intervals] of recordedIntervals) {
    const candidates = desiredIntervals.get(source) ?? [];
    for (const interval of intervals) {
      let next = interval.start;
      for (const candidate of candidates) {
        if (candidate.end < next) continue;
        if (candidate.start > next) break;
        if (candidate.end >= interval.end) {
          next = interval.end + 1n;
          break;
        }
        next = candidate.end + 1n;
      }
      if (next <= interval.end) return false;
    }
  }
  return true;
}

function parseMysqlGtidSet(value: string): Map<string, { start: bigint; end: bigint }[]> {
  const result = new Map<string, { start: bigint; end: bigint }[]>();
  for (const entry of value.split(',')) {
    const [uuid, ...parts] = entry.split(':');
    if (uuid === undefined || uuid.length === 0) continue;
    let tag = '';
    for (const part of parts) {
      const range = /^(\d+)(?:-(\d+))?$/.exec(part);
      if (range === null) {
        tag = part;
        continue;
      }
      const start = BigInt(range[1]!);
      const end = BigInt(range[2] ?? range[1]!);
      const key = uuid + '\u0000' + tag;
      const intervals = result.get(key) ?? [];
      intervals.push({ start, end });
      result.set(key, intervals);
    }
  }
  for (const intervals of result.values()) intervals.sort((left, right) =>
    left.start < right.start ? -1 : left.start > right.start ? 1 : 0);
  return result;
}

function sourcePositionNumber(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'bigint') {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : null;
  }
  if (typeof value === 'string' && /^\d+$/.test(value)) {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : null;
  }
  return null;
}

function isSnapshotHistoryPosition(position: SourceOffset): boolean {
  return position.snapshot === true || position.snapshot === 'true' || position.snapshot === 'last';
}
