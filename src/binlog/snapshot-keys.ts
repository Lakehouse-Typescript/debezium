import type { SourceOffset } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';
import { IncrementalSnapshotContext } from '../connect/incremental-snapshot.js';

/** Selects the rows after one key and up to another; the key is given as SQL expressions. */
export function buildBinlogChunkPredicate(
  keyColumns: readonly string[],
  startKey: readonly unknown[] | null,
  maximumKey: readonly unknown[],
  additionalCondition: string,
): { readonly sql: string; readonly values: readonly unknown[] } {
  const tuple = `(${keyColumns.join(', ')})`;
  const placeholders = `(${keyColumns.map(() => '?').join(', ')})`;
  const clauses: string[] = [];
  const values: unknown[] = [];
  if (additionalCondition.trim().length > 0) clauses.push(`(${additionalCondition})`);
  if (startKey !== null) {
    if (startKey.length !== keyColumns.length) throw new ConnectDataError('Incremental snapshot start key has the wrong number of values');
    clauses.push(`${tuple} > ${placeholders}`);
    values.push(...startKey);
  }
  if (maximumKey.length !== keyColumns.length) throw new ConnectDataError('Incremental snapshot maximum key has the wrong number of values');
  clauses.push(`${tuple} <= ${placeholders}`);
  values.push(...maximumKey);
  return Object.freeze({ sql: clauses.join(' AND '), values: Object.freeze(values) });
}

export function createBinlogIncrementalSnapshotContext(
  offset?: SourceOffset,
): IncrementalSnapshotContext<string> {
  const options = {
    encodeKeys: encodeBinlogSnapshotKeys,
    decodeKeys: decodeBinlogSnapshotKeys,
    cloneKeys: (keys: readonly unknown[] | null): readonly unknown[] | null =>
      keys === null ? null : decodeBinlogSnapshotKeys(encodeBinlogSnapshotKeys(keys)),
  };
  return offset === undefined
    ? new IncrementalSnapshotContext(options)
    : IncrementalSnapshotContext.load(offset, options);
}

function encodeBinlogSnapshotKeys(keys: readonly unknown[] | null): string {
  return JSON.stringify(keys === null ? null : keys.map(encodeBinlogKeyValue));
}

function decodeBinlogSnapshotKeys(value: string): readonly unknown[] | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value) as unknown;
  } catch (error) {
    throw new ConnectDataError('MySQL incremental snapshot key contains invalid JSON', { cause: error });
  }
  if (parsed === null) return null;
  if (!Array.isArray(parsed)) throw new ConnectDataError('MySQL incremental snapshot key must be an array or null');
  return Object.freeze(parsed.map(decodeBinlogKeyValue));
}

function encodeBinlogKeyValue(value: unknown): unknown {
  if (typeof value === 'bigint') return { $dbz: 'bigint', value: value.toString() };
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return { $dbz: 'bytes', value: Buffer.from(value).toString('base64') };
  }
  if (value instanceof Date) return { $dbz: 'date', value: value.toISOString() };
  if (Array.isArray(value)) return value.map(encodeBinlogKeyValue);
  if (typeof value === 'object' && value !== null) {
    const entry = value as Record<string, unknown>;
    const encoded: Record<string, unknown> = {};
    for (const name of Object.keys(entry).sort()) encoded[name] = encodeBinlogKeyValue(entry[name]);
    return encoded;
  }
  return value;
}

function decodeBinlogKeyValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(decodeBinlogKeyValue);
  if (typeof value !== 'object' || value === null) return value;
  const entry = value as Record<string, unknown>;
  if (entry.$dbz === 'bigint' && typeof entry.value === 'string') return BigInt(entry.value);
  if (entry.$dbz === 'bytes' && typeof entry.value === 'string') return Buffer.from(entry.value, 'base64');
  if (entry.$dbz === 'date' && typeof entry.value === 'string') return new Date(entry.value);
  const decoded: Record<string, unknown> = {};
  for (const [name, nested] of Object.entries(entry)) decoded[name] = decodeBinlogKeyValue(nested);
  return decoded;
}

export function serializeBinlogKey(values: readonly unknown[]): string {
  return JSON.stringify(values.map(encodeBinlogKeyValue));
}
