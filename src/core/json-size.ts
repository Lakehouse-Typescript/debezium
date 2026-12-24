import { constants as bufferConstants } from 'node:buffer';
import { types } from 'node:util';
import { stringifyJson } from './sink.js';

const keySizes = new Map<string, number>();
const omitted = -1;
const unsupported = -2;

function stringSize(value: string): number {
  // JSON escapes these characters, so only then does its text have to be written out.
  return /[\u0000-\u001f"\\\ud800-\udfff]/.test(value)
    ? Buffer.byteLength(JSON.stringify(value))
    : Buffer.byteLength(value) + 2;
}

function keySize(key: string): number {
  const cached = keySizes.get(key);
  if (cached !== undefined) return cached;
  const size = stringSize(key);
  if (key.length <= 128 && keySizes.size < 512) keySizes.set(key, size);
  return size;
}

function plainJsonSize(value: unknown, depth: number): number {
  if (value === null) return 4;
  switch (typeof value) {
    case 'string': return stringSize(value);
    case 'boolean': return value ? 4 : 5;
    case 'number': return Number.isFinite(value) ? String(value).length : stringSize(String(value));
    case 'bigint': return String(value).length;
    case 'undefined': return omitted;
    case 'object': break;
    default: return unsupported;
  }
  if (depth > 16 || types.isProxy(value)) return unsupported;
  if (Array.isArray(value)) {
    let size = 2 + Math.max(0, value.length - 1);
    for (const member of value as readonly unknown[]) {
      const part = plainJsonSize(member, depth + 1);
      if (part === unsupported) return unsupported;
      size += part === omitted ? 4 : part;
      if (size > bufferConstants.MAX_STRING_LENGTH) return unsupported;
    }
    return size;
  }
  if (value instanceof Uint8Array) return Math.ceil(value.byteLength / 3) * 4 + 2;
  const prototype = Object.getPrototypeOf(value);
  if (prototype === Date.prototype) return stringSize((value as Date).toISOString());
  if (prototype !== null && prototype !== Object.prototype) return unsupported;
  let size = 2, count = 0;
  for (const key of Object.keys(value)) {
    const property = Object.getOwnPropertyDescriptor(value, key);
    if (property === undefined || !('value' in property)) return unsupported;
    const part = plainJsonSize(property.value, depth + 1);
    if (part === unsupported) return unsupported;
    if (part === omitted) continue;
    size += (count++ === 0 ? 0 : 1) + keySize(key) + 1 + part;
    if (size > bufferConstants.MAX_STRING_LENGTH) return unsupported;
  }
  return size;
}

export function jsonByteLength(value: unknown): number {
  try {
    const size = plainJsonSize(value, 0);
    if (size >= 0 && size <= bufferConstants.MAX_STRING_LENGTH) return size;
  } catch {
    // Let the serializer report errors with its usual context.
  }
  return Buffer.byteLength(stringifyJson(value));
}
