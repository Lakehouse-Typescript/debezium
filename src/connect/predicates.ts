import { ConnectDataError, Struct } from './data.js';
import type { ConnectRecord } from './record.js';

export interface RecordPredicate<R extends ConnectRecord<R>> {
  configure(config: Readonly<Record<string, unknown>>): void;
  test(record: R): boolean;
  close(): void | Promise<void>;
}

export class TopicNameMatches<R extends ConnectRecord<R>> implements RecordPredicate<R> {
  private pattern: RegExp | null = null;

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const pattern = config['pattern'];
    if (typeof pattern !== 'string' || pattern.length === 0) {
      throw new ConnectDataError('pattern must be a non-empty Java regular expression');
    }
    try {
      this.pattern = new RegExp(pattern);
    } catch (error) {
      throw new ConnectDataError('pattern is not a valid regular expression', { cause: error });
    }
  }

  test(record: R): boolean {
    if (record.topic === null || this.pattern === null) return false;
    const result = this.pattern.exec(record.topic);
    return result?.index === 0 && result[0] === record.topic;
  }

  close(): void {}
}

export class HasHeaderKey<R extends ConnectRecord<R>> implements RecordPredicate<R> {
  private name = '';

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const name = config['name'];
    if (typeof name !== 'string' || name.trim().length === 0) {
      throw new ConnectDataError('name must be a non-empty header name');
    }
    this.name = name;
  }

  test(record: R): boolean {
    return record.headers.some((header) => header.key === this.name);
  }

  close(): void {}
}

export class RecordIsTombstone<R extends ConnectRecord<R>> implements RecordPredicate<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(_config: Readonly<Record<string, unknown>>): void {}

  test(record: R): boolean {
    return record.value === null;
  }

  close(): void {}
}

/** Matches a scalar value field with a regular expression. */
export class FieldValueMatches<R extends ConnectRecord<R>> implements RecordPredicate<R> {
  private path: readonly string[] = Object.freeze([]);
  private pattern: RegExp | null = null;
  private fullMatch = true;
  private failOnUnevaluable = false;

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const rawPath = config['field'];
    if (typeof rawPath !== 'string' || rawPath.trim().length === 0) {
      throw new ConnectDataError('field must be a non-empty dot-separated value path');
    }
    const segments = rawPath.split('.');
    if (segments.some((segment) => segment.trim().length === 0)) {
      throw new ConnectDataError(`field path ${rawPath} cannot contain empty segments`);
    }
    const expression = config['pattern'];
    if (typeof expression !== 'string') throw new ConnectDataError('pattern must be a regular expression string');
    try {
      this.pattern = new RegExp(expression);
    } catch (error) {
      throw new ConnectDataError('pattern is not a valid regular expression', { cause: error });
    }
    const matchMode = readEnumConfig(config['match.mode'], 'match.mode', 'full', ['full', 'partial']);
    const unevaluable = readEnumConfig(config['unevaluable.value'], 'unevaluable.value', 'ignore', ['ignore', 'fail']);
    this.path = Object.freeze(segments);
    this.fullMatch = matchMode === 'full';
    this.failOnUnevaluable = unevaluable === 'fail';
  }

  test(record: R): boolean {
    if (record.value === null) return false;
    if (!(record.value instanceof Struct)) return this.unevaluable('the record value is not a struct');
    let current = record.value;
    for (let index = 0; index < this.path.length; index++) {
      const name = this.path[index]!;
      const field = current.schema.field(name);
      if (field === undefined) return this.unevaluable(`field ${name} is absent from the path`);
      let value = current.get(name);
      if (value === null && field.schema.hasDefaultValue) value = field.schema.defaultValue;
      if (index < this.path.length - 1) {
        if (!(value instanceof Struct)) return this.unevaluable(`path segment ${name} is not a struct`);
        current = value;
        continue;
      }
      if (value === null) return this.unevaluable(`field ${this.path.join('.')} is null`);
      if (value instanceof Struct || value instanceof Map || Array.isArray(value) || value instanceof Uint8Array) {
        return this.unevaluable(`field ${this.path.join('.')} is a struct, map, list, or binary value`);
      }
      const text = String(value);
      if (this.pattern === null) throw new ConnectDataError('FieldValueMatches is not configured');
      this.pattern.lastIndex = 0;
      const match = this.pattern.exec(text);
      return this.fullMatch
        ? match !== null && match.index === 0 && match[0] === text
        : match !== null;
    }
    return false;
  }

  close(): void {}

  private unevaluable(reason: string): false {
    if (this.failOnUnevaluable) throw new ConnectDataError(`Cannot evaluate FieldValueMatches on ${this.path.join('.')}: ${reason}`);
    return false;
  }
}

function readEnumConfig(value: unknown, name: string, fallback: string, allowed: readonly string[]): string {
  if (value === undefined || value === null || value === '') return fallback;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be ${allowed.join(' or ')}`);
  const normalized = value.trim().toLowerCase();
  if (!allowed.includes(normalized)) throw new ConnectDataError(`${name} must be ${allowed.join(' or ')}`);
  return normalized;
}
