import { Struct } from './data.js';

/** Copy Connect values into native rows while retaining precise scalar and binary values. */
export function plainConnectValue(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (value instanceof Uint8Array) return Uint8Array.from(value);
  if (value instanceof Date) return new Date(value.getTime());
  if (Array.isArray(value)) return value.map(plainConnectValue);
  if (value instanceof Map) return new Map(Array.from(value, ([key, item]) => [plainConnectValue(key), plainConnectValue(item)]));
  const entries = value instanceof Struct ? value.entries() : Object.entries(value);
  return Object.fromEntries(entries.map(([key, item]) => [key, plainConnectValue(item)]));
}
