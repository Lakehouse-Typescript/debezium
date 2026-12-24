import { ConfigurationError } from '../core/errors.js';

const POSTGRES_EPOCH_UNIX_US = 946_684_800_000_000n;
const UINT64_MODULUS = 1n << 64n;
const MAX_SIGNED_POSTGRES_TIMESTAMP_UNIX_US = (1n << 63n) - 1n + POSTGRES_EPOCH_UNIX_US;

export interface EventTimestamp {
  readonly ts_ms: number;
  readonly ts_us: bigint;
  readonly ts_ns: bigint;
}

export function parseLsn(value: string): bigint {
  const match = /^([0-9a-f]+)\/([0-9a-f]+)$/i.exec(value);
  if (match === null || match[1] === undefined || match[2] === undefined ||
    match[1].length > 8 || match[2].length > 8) {
    throw new ConfigurationError(`Invalid PostgreSQL LSN ${value}`);
  }
  const high = BigInt(`0x${match[1]}`);
  const low = BigInt(`0x${match[2]}`);
  return (high << 32n) | low;
}

export function normalizeLsn(value: string): string {
  const position = parseLsn(value);
  const high = Number(position >> 32n).toString(16).toUpperCase();
  const low = Number(position & 0xffff_ffffn).toString(16).toUpperCase().padStart(8, '0');
  return `${high}/${low}`;
}

export function lsnToDecimal(value: string): string {
  return parseLsn(value).toString();
}

export function lsnToBigInt(value: string): bigint {
  return parseLsn(value);
}

export function compareLsns(left: string, right: string): number {
  const a = parseLsn(left);
  const b = parseLsn(right);
  return a < b ? -1 : a > b ? 1 : 0;
}

export function commitTimeToTimestamp(value: bigint | BigInt): EventTimestamp {
  let unixUs = BigInt(String(value));
  if (unixUs > MAX_SIGNED_POSTGRES_TIMESTAMP_UNIX_US) unixUs -= UINT64_MODULUS;
  return {
    ts_ms: Number(floorDivide(unixUs, 1000n)),
    ts_us: unixUs,
    ts_ns: unixUs * 1000n,
  };
}

const MAX_CLOCK_DRIFT_MS = 5;
let clockOffsetNs = BigInt(Date.now()) * 1_000_000n - process.hrtime.bigint();

export function processingTimestamp(): EventTimestamp {
  const now = Date.now();
  let unixNs = clockOffsetNs + process.hrtime.bigint();
  if (Math.abs(Number(unixNs / 1_000_000n) - now) > MAX_CLOCK_DRIFT_MS) {
    // The monotonic clock misses suspends and NTP corrections, so follow the system clock when they part.
    clockOffsetNs += BigInt(now) * 1_000_000n - unixNs;
    unixNs = BigInt(now) * 1_000_000n;
  }
  return {
    ts_ms: Number(unixNs / 1_000_000n),
    ts_us: unixNs / 1000n,
    ts_ns: unixNs,
  };
}

export function quoteIdentifier(value: string): string {
  return `"${value.replaceAll('"', '""')}"`;
}

export function quoteLiteral(value: string): string {
  return `E'${value.replaceAll('\\', '\\\\').replaceAll("'", "''")}'`;
}

export function quoteReplicationLiteral(value: string): string {
  if (value.includes('\0')) throw new ConfigurationError('PostgreSQL replication options cannot contain null bytes');
  return `'${value.replaceAll("'", "''")}'`;
}

export function collectionName(schema: string, table: string): string {
  return `${schema}.${table}`;
}

function floorDivide(value: bigint, divisor: bigint): bigint {
  if (value >= 0n) return value / divisor;
  return -((-value + divisor - 1n) / divisor);
}
