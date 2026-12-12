import {
  context,
  propagation,
  SpanKind,
  trace,
  type HrTime,
  type Span,
  type TextMapGetter,
} from '@opentelemetry/api';
import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import { Envelope, EnvelopeFieldName } from '../connect/envelope.js';
import type { ConnectRecord, RecordHeader } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

type SpanContextFormat = 'properties' | 'json';
type Carrier = Readonly<Record<string, string>>;

const DEFAULT_CONTEXT_FIELD = 'tracingspancontext';
const DEFAULT_OPERATION_NAME = 'debezium-read';
const TRACER_NAME = 'io.debezium.transforms.tracing.TracingSpanUtil';
const carrierGetter: TextMapGetter<Carrier> = {
  keys(carrier): string[] { return Object.keys(carrier); },
  get(carrier, key): string | undefined { return carrier[key]; },
};

/** Activates OpenTelemetry spans for Debezium envelopes and propagates trace headers. */
export class ActivateTracingSpan<R extends ConnectRecord<R>> implements Transformation<R> {
  private spanContextField = DEFAULT_CONTEXT_FIELD;
  private spanContextFormat: SpanContextFormat = 'properties';
  private operationName = DEFAULT_OPERATION_NAME;
  private requireContextField = false;

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.spanContextField = readString(config['tracing.span.context.field'], DEFAULT_CONTEXT_FIELD, 'tracing.span.context.field');
    this.spanContextFormat = readFormat(config['tracing.span.context.format']);
    this.operationName = readString(config['tracing.operation.name'], DEFAULT_OPERATION_NAME, 'tracing.operation.name');
    this.requireContextField = readBoolean(
      config['tracing.with.context.field.only'], false, 'tracing.with.context.field.only',
    );
  }

  apply(record: R): R {
    if (record.value === null || !Envelope.isEnvelopeSchema(record.valueSchema) || !(record.value instanceof Struct)) {
      return record;
    }
    const envelope = record.value;
    const after = readStruct(envelope, EnvelopeFieldName.AFTER);
    const source = readStruct(envelope, EnvelopeFieldName.SOURCE);
    const contextValue = after === null ? null : readStringField(after, this.spanContextField);
    if (contextValue === null && this.requireContextField) return record;

    const parent = contextValue === null
      ? context.active()
      : propagation.extract(context.active(), deserializeContext(contextValue, this.spanContextFormat), carrierGetter);
    const tracer = trace.getTracer(TRACER_NAME);
    const sourceStartTime = source === null ? undefined : readSpanStartTime(source);
    const txLogSpan = tracer.startSpan('db-log-write', {
      kind: SpanKind.INTERNAL,
      ...(sourceStartTime === undefined ? {} : { startTime: sourceStartTime }),
    }, parent);
    let headers: readonly RecordHeader[] = record.headers;
    try {
      const transactionContext = trace.setSpan(parent, txLogSpan);
      context.with(transactionContext, () => {
        if (source !== null) {
          for (const field of source.schema.fields) {
            setSpanAttribute(txLogSpan, source, field.name, sourceAttributeName(field.name));
          }
        }

        const processingStartTime = readSpanStartTime(envelope);
        const processingSpan = tracer.startSpan(this.operationName,
          processingStartTime === undefined ? {} : { startTime: processingStartTime });
        try {
          context.with(trace.setSpan(context.active(), processingSpan), () => {
            setSpanAttribute(processingSpan, envelope, EnvelopeFieldName.OPERATION, EnvelopeFieldName.OPERATION);
            setSpanAttribute(processingSpan, envelope, EnvelopeFieldName.TIMESTAMP, EnvelopeFieldName.TIMESTAMP);
          });
        } finally {
          processingSpan.end();
        }

        headers = injectHeaders(headers);
      });
    } finally {
      txLogSpan.end();
    }

    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      headers,
    );
  }

  close(): void {}
}

function deserializeContext(serialized: string, format: SpanContextFormat): Carrier {
  if (format === 'json') {
    let value: unknown;
    try {
      value = JSON.parse(serialized) as unknown;
    } catch (error) {
      throw new ConnectDataError('Unable to parse tracing span context as JSON', { cause: error });
    }
    if (!isRecord(value)) throw new ConnectDataError('Tracing span context must be a JSON object');
    return Object.freeze(Object.fromEntries(Object.entries(value)
      .filter((entry): entry is [string, string] => typeof entry[1] === 'string')));
  }
  return Object.freeze(parseProperties(serialized));
}

function parseProperties(value: string): Record<string, string> {
  const properties: Record<string, string> = {};
  for (const rawLine of value.split(/\r?\n/)) {
    let line = rawLine.replace(/^\s+/, '');
    if (line.length === 0 || line[0] === '#' || line[0] === '!') continue;
    let separator = -1;
    let escaped = false;
    for (let index = 0; index < line.length; index++) {
      const char = line[index]!;
      if (!escaped && (char === '=' || char === ':' || /\s/.test(char))) {
        separator = index;
        break;
      }
      escaped = char === '\\' && !escaped;
      if (char !== '\\') escaped = false;
    }
    let key: string;
    let member: string;
    if (separator < 0) {
      key = line;
      member = '';
    } else {
      key = line.slice(0, separator);
      let start = separator;
      while (start < line.length && /\s/.test(line[start]!)) start++;
      if (line[start] === '=' || line[start] === ':') start++;
      while (start < line.length && /\s/.test(line[start]!)) start++;
      member = line.slice(start);
    }
    properties[unescapeProperty(key)] = unescapeProperty(member);
  }
  return properties;
}

function unescapeProperty(value: string): string {
  return value.replace(/\\(u[\da-fA-F]{4}|t|r|n|f|.)/g, (_match, escaped: string) => {
    if (escaped.startsWith('u')) return String.fromCharCode(Number.parseInt(escaped.slice(1), 16));
    switch (escaped) {
      case 't': return '\t';
      case 'r': return '\r';
      case 'n': return '\n';
      case 'f': return '\f';
      default: return escaped;
    }
  });
}

function injectHeaders(existing: readonly RecordHeader[]): readonly RecordHeader[] {
  const headers = [...existing];
  const carrier: Record<string, string> = Object.create(null) as Record<string, string>;
  const setter = {
    set(target: Record<string, string>, key: string, value: string): void {
      target[key] = value;
      const filtered = headers.filter((header) => header.key !== key);
      filtered.push({ key, schema: Schema.STRING_SCHEMA, value });
      headers.splice(0, headers.length, ...filtered);
    },
  };
  propagation.inject(context.active(), carrier, setter);
  return Object.freeze(headers);
}

function readSpanStartTime(value: Struct): HrTime | undefined {
  for (const field of [EnvelopeFieldName.TIMESTAMP_NS, EnvelopeFieldName.TIMESTAMP_US, EnvelopeFieldName.TIMESTAMP]) {
    if (value.schema.field(field) === undefined || !value.has(field)) continue;
    const timestamp = value.get<unknown>(field);
    if (timestamp === null) continue;
    const units = field === EnvelopeFieldName.TIMESTAMP_NS ? 1_000_000_000n
      : field === EnvelopeFieldName.TIMESTAMP_US ? 1_000_000n : 1_000n;
    const epoch = toBigInt(timestamp);
    let seconds = epoch / units;
    let remainder = epoch % units;
    if (remainder < 0n) {
      seconds -= 1n;
      remainder += units;
    }
    const nanoseconds = remainder * (1_000_000_000n / units);
    return [Number(seconds), Number(nanoseconds)];
  }
  return undefined;
}

function setSpanAttribute(span: Span, value: Struct, field: string, attribute: string): void {
  if (value.schema.field(field) === undefined) return;
  const member = value.get(field);
  if (member !== null && member !== undefined) span.setAttribute(attribute, String(member));
}

function sourceAttributeName(field: string): string {
  if (field === 'db') return 'db.instance';
  if (field === 'connector') return 'db.type';
  if (field === 'name') return 'db.cdc-name';
  return `db.${field}`;
}

function readStruct(value: Struct, field: string): Struct | null {
  if (value.schema.field(field) === undefined) return null;
  const member = value.get(field);
  return member instanceof Struct ? member : null;
}

function readStringField(value: Struct, field: string): string | null {
  if (value.schema.field(field) === undefined) return null;
  const member = value.get(field);
  return typeof member === 'string' ? member : null;
}

function readString(value: unknown, fallback: string, name: string): string {
  if (value === undefined || value === null) return fallback;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function readFormat(value: unknown): SpanContextFormat {
  if (value === undefined || value === null) return 'properties';
  if (typeof value !== 'string') throw new ConnectDataError('tracing.span.context.format must be properties or json');
  const format = value.trim().toLowerCase();
  if (format !== 'properties' && format !== 'json') {
    throw new ConnectDataError('tracing.span.context.format must be properties or json');
  }
  return format;
}

function readBoolean(value: unknown, fallback: boolean, name: string): boolean {
  if (value === undefined || value === null) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string' && value.trim().toLowerCase() === 'true') return true;
  if (typeof value === 'string' && value.trim().toLowerCase() === 'false') return false;
  throw new ConnectDataError(`${name} must be true or false`);
}

function toBigInt(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  throw new ConnectDataError('Tracing timestamp must be a bigint or safe integer');
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
