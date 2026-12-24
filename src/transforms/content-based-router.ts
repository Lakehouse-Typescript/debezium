import { createContext, Script } from 'node:vm';
import { ConnectDataError, Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { compileJavaFullMatch } from './regex-router.js';

export interface ScriptBindings {
  readonly key: unknown;
  readonly value: unknown;
  readonly keySchema: unknown;
  readonly valueSchema: unknown;
  readonly topic: string | null;
  readonly header: Readonly<Record<string, { readonly schema: unknown; readonly value: unknown }>>;
}

export interface ScriptingEngine {
  evaluate(bindings: ScriptBindings): unknown;
}

export type ScriptingEngineFactory = (language: string, expression: string) => ScriptingEngine;

type NullHandlingMode = 'keep' | 'drop' | 'evaluate';

/** Shared expression setup and record filtering for scripting transformations. */
export abstract class ScriptingTransformation<R extends ConnectRecord<R>> implements Transformation<R> {
  protected engine: ScriptingEngine | undefined;
  private nullHandling: NullHandlingMode = 'keep';
  private topicPattern: RegExp | undefined;

  protected constructor(
    config: Readonly<Record<string, unknown>> = {},
    private readonly createEngine: ScriptingEngineFactory = createJavaScriptExpressionEngine,
  ) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const language = requiredString(config['language'], 'language');
    const expression = requiredString(config[this.expressionConfigName()], this.expressionConfigName());
    this.engine = this.createEngine(language, expression);
    this.nullHandling = readNullHandling(config['null.handling.mode']);
    this.topicPattern = readTopicPattern(config['topic.regex']);
  }

  apply(record: R): R | null {
    if (this.topicPattern !== undefined && !matchesTopic(this.topicPattern, record.topic)) return record;
    if (record.value === null) {
      if (this.nullHandling === 'keep') return record;
      if (this.nullHandling === 'drop') return null;
    }
    const engine = this.engine;
    if (engine === undefined) throw new ConnectDataError('Scripting transformation has not been configured');
    return this.applyExpression(record, engine.evaluate(scriptBindings(record)));
  }

  close(): void {}

  protected abstract expressionConfigName(): string;
  protected abstract applyExpression(record: R, result: unknown): R | null;
}

/** Filters records when a Debezium scripting condition evaluates to false. */
export class DebeziumFilter<R extends ConnectRecord<R>> extends ScriptingTransformation<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}, createEngine: ScriptingEngineFactory = createJavaScriptExpressionEngine) {
    super(config, createEngine);
  }

  protected expressionConfigName(): string {
    return 'condition';
  }

  protected applyExpression(record: R, result: unknown): R | null {
    if (typeof result !== 'boolean') {
      throw new ConnectDataError(`Debezium Filter condition must return a boolean, received ${typeof result}`);
    }
    return result ? record : null;
  }
}

/** Routes records by evaluating a configured expression against their key, value, topic, schemas, and headers. */
export class ContentBasedRouter<R extends ConnectRecord<R>> extends ScriptingTransformation<R> {
  constructor(config: Readonly<Record<string, unknown>> = {}, createEngine: ScriptingEngineFactory = createJavaScriptExpressionEngine) {
    super(config, createEngine);
  }

  protected expressionConfigName(): string {
    return 'topic.expression';
  }

  protected applyExpression(record: R, result: unknown): R {
    if (result === null) return record;
    if (typeof result !== 'string') {
      throw new ConnectDataError(`ContentBasedRouter expression must return a string or null, received ${typeof result}`);
    }
    return record.newRecord(
      result,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      record.headers,
    );
  }
}

/** Creates the built-in V8 expression engine for the `jsr223.graal.js` language. */
export function createJavaScriptExpressionEngine(language: string, expression: string): ScriptingEngine {
  const normalized = normalizeLanguage(language);
  if (normalized !== 'graal.js') {
    throw new ConnectDataError(`Scripting language ${language} is not registered`);
  }
  let script: Script;
  try {
    script = new Script(expression, { filename: 'ContentBasedRouter' });
  } catch (error) {
    throw new ConnectDataError(`Could not compile ContentBasedRouter expression: ${errorMessage(error)}`, { cause: error });
  }
  return Object.freeze({
    evaluate(bindings: ScriptBindings): unknown {
      try {
        const context = createContext({ ...bindings });
        return script.runInContext(context, { timeout: 1_000 });
      } catch (error) {
        throw new ConnectDataError(`Could not evaluate ContentBasedRouter expression: ${errorMessage(error)}`, { cause: error });
      }
    },
  });
}

export function normalizeLanguage(language: string): string {
  for (const prefix of ['jsr223.', 'wasm.']) {
    if (language.startsWith(prefix)) return language.slice(prefix.length);
  }
  throw new ConnectDataError("language must start with 'jsr223.' or 'wasm.'");
}

function scriptBindings<R extends ConnectRecord<R>>(record: R): ScriptBindings {
  const header: Record<string, { readonly schema: unknown; readonly value: unknown }> = Object.create(null) as Record<
    string,
    { readonly schema: unknown; readonly value: unknown }
  >;
  for (const entry of record.headers) {
    header[entry.key] = Object.freeze({ schema: entry.schema ?? null, value: toScriptValue(entry.value ?? null) });
  }
  return Object.freeze({
    key: toScriptValue(record.key),
    value: toScriptValue(record.value),
    keySchema: record.keySchema,
    valueSchema: record.valueSchema,
    topic: record.topic,
    header: Object.freeze(header),
  });
}

function toScriptValue(value: unknown, seen = new WeakMap<object, unknown>()): unknown {
  // As in Graal.js, an INT64 is a number in expressions, so that === and arithmetic with literals work.
  if (typeof value === 'bigint') return Number.isSafeInteger(Number(value)) ? Number(value) : value;
  if (value === null || typeof value !== 'object' || value instanceof Date || value instanceof Uint8Array) return value;
  const previous = seen.get(value);
  if (previous !== undefined) return previous;
  if (value instanceof Struct) {
    const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    seen.set(value, result);
    for (const field of value.schema.fields) result[field.name] = toScriptValue(value.get(field.name), seen);
    return result;
  }
  if (Array.isArray(value)) {
    const result: unknown[] = [];
    seen.set(value, result);
    for (const member of value) result.push(toScriptValue(member, seen));
    return result;
  }
  if (value instanceof Map) {
    const entries = [...value.entries()];
    if (entries.every(([key]) => typeof key === 'string')) {
      const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
      seen.set(value, result);
      for (const [key, member] of entries) result[key as string] = toScriptValue(member, seen);
      return result;
    }
    const result: unknown[][] = [];
    seen.set(value, result);
    for (const [key, member] of entries) result.push([toScriptValue(key, seen), toScriptValue(member, seen)]);
    return result;
  }
  const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  seen.set(value, result);
  for (const [key, member] of Object.entries(value)) result[key] = toScriptValue(member, seen);
  return result;
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) throw new ConnectDataError(`${name} must be a non-empty string`);
  return value;
}

function readNullHandling(value: unknown): NullHandlingMode {
  if (value === undefined || value === null) return 'keep';
  if (typeof value !== 'string') throw new ConnectDataError('null.handling.mode must be keep, drop, or evaluate');
  const normalized = value.trim().toLowerCase();
  if (normalized !== 'keep' && normalized !== 'drop' && normalized !== 'evaluate') {
    throw new ConnectDataError('null.handling.mode must be keep, drop, or evaluate');
  }
  return normalized;
}

function readTopicPattern(value: unknown): RegExp | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value !== 'string') throw new ConnectDataError('topic.regex must be a string');
  try {
    return compileJavaFullMatch(value);
  } catch (error) {
    throw new ConnectDataError('topic.regex is invalid', { cause: error });
  }
}

function matchesTopic(pattern: RegExp, topic: string | null): boolean {
  return topic !== null && pattern.test(topic);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
