import {
  context,
  propagation,
  SpanKind,
  SpanStatusCode,
  trace,
  type Span,
  type TextMapGetter,
  type TextMapSetter,
} from '@opentelemetry/api';
import type { IHeaders, Message } from 'kafkajs';
import { ConnectDataError } from './data.js';

export const DEBEZIUM_TRACING_PRODUCER_INTERCEPTOR =
  'io.debezium.tracing.DebeziumTracingProducerInterceptor';

export interface KafkaProducerRecord {
  readonly topic: string;
  readonly message: Message;
}

/** TypeScript producer interceptor contract for KafkaJS-backed Connect and Server producers. */
export interface KafkaProducerInterceptor {
  onSend(record: KafkaProducerRecord): KafkaProducerRecord | Promise<KafkaProducerRecord>;
  onAcknowledgement?(record: KafkaProducerRecord, error?: unknown): void | Promise<void>;
  close?(): void | Promise<void>;
}

export type KafkaProducerInterceptorFactory = (
  config: Readonly<Record<string, unknown>>,
) => KafkaProducerInterceptor;

/** Resolves Java-compatible Kafka producer interceptor class names to TypeScript implementations. */
export class KafkaProducerInterceptorRegistry {
  private readonly factories = new Map<string, KafkaProducerInterceptorFactory>();

  register(className: string, factory: KafkaProducerInterceptorFactory): this {
    const normalized = className.trim();
    if (normalized.length === 0) throw new ConnectDataError('Kafka producer interceptor class name must not be empty');
    if (this.factories.has(normalized)) {
      throw new ConnectDataError(`Kafka producer interceptor '${normalized}' is already registered`);
    }
    this.factories.set(normalized, factory);
    return this;
  }

  create(
    classNames: readonly string[],
    config: Readonly<Record<string, unknown>> = {},
  ): readonly KafkaProducerInterceptor[] {
    return classNames.map((className) => {
      const normalized = className.trim();
      const factory = this.factories.get(normalized);
      if (factory === undefined) {
        throw new ConnectDataError(`Kafka producer interceptor '${normalized}' is not registered`);
      }
      return factory(config);
    });
  }
}

/** Creates the built-in Kafka producer interceptors. */
export function createBuiltInKafkaProducerInterceptorRegistry(): KafkaProducerInterceptorRegistry {
  return new KafkaProducerInterceptorRegistry()
    .register(DEBEZIUM_TRACING_PRODUCER_INTERCEPTOR, () => new DebeziumTracingProducerInterceptor());
}

/** Extracts trace context from Kafka headers and creates a producer span for each record. */
export class DebeziumTracingProducerInterceptor implements KafkaProducerInterceptor {
  private readonly tracer = trace.getTracer(DEBEZIUM_TRACING_PRODUCER_INTERCEPTOR);
  private readonly producerSpans = new WeakMap<KafkaProducerRecord, Span>();

  onSend(record: KafkaProducerRecord): KafkaProducerRecord {
    const parent = propagation.extract(context.active(), record.message.headers ?? emptyHeaders, kafkaHeaderGetter);
    const onSendSpan = this.tracer.startSpan('onSend', { kind: SpanKind.INTERNAL }, parent);
    const onSendContext = trace.setSpan(parent, onSendSpan);
    let producerSpan: Span | undefined;
    try {
      producerSpan = this.tracer.startSpan('send', {
        kind: SpanKind.PRODUCER,
        attributes: {
          'messaging.system': 'kafka',
          'messaging.destination.name': record.topic,
          'messaging.operation.name': 'send',
          'messaging.operation.type': 'send',
          ...(record.message.partition === undefined
            ? {}
            : { 'messaging.destination.partition.id': String(record.message.partition) }),
        },
      }, onSendContext);
      const headers = copyHeaders(record.message.headers);
      propagation.inject(trace.setSpan(onSendContext, producerSpan), headers, kafkaHeaderSetter);
      const output: KafkaProducerRecord = {
        topic: record.topic,
        message: {
          ...record.message,
          ...(Object.keys(headers).length === 0 ? {} : { headers }),
        },
      };
      this.producerSpans.set(output, producerSpan);
      return output;
    } catch (error) {
      if (producerSpan !== undefined) {
        producerSpan.recordException(asException(error));
        producerSpan.setStatus({ code: SpanStatusCode.ERROR, message: errorMessage(error) });
        producerSpan.end();
      }
      throw error;
    } finally {
      onSendSpan.end();
    }
  }

  onAcknowledgement(record: KafkaProducerRecord, error?: unknown): void {
    const span = this.producerSpans.get(record);
    if (span === undefined) return;
    this.producerSpans.delete(record);
    if (error !== undefined && error !== null) {
      span.recordException(asException(error));
      span.setStatus({ code: SpanStatusCode.ERROR, message: errorMessage(error) });
    }
    span.end();
  }
}

const emptyHeaders = Object.freeze(Object.create(null)) as IHeaders;

const kafkaHeaderGetter: TextMapGetter<IHeaders> = {
  keys(carrier): string[] {
    return Object.keys(carrier);
  },
  get(carrier, key): string | undefined {
    const value = carrier[key];
    const last = Array.isArray(value) ? value[value.length - 1] : value;
    if (typeof last === 'string') return last;
    return Buffer.isBuffer(last) ? last.toString('utf8') : undefined;
  },
};

const kafkaHeaderSetter: TextMapSetter<IHeaders> = {
  set(carrier, key, value): void {
    const previous = carrier[key];
    if (previous === undefined) carrier[key] = value;
    else if (Array.isArray(previous)) carrier[key] = [...previous, value];
    else carrier[key] = [previous, value];
  },
};

function copyHeaders(headers: IHeaders | undefined): IHeaders {
  const copy = Object.create(null) as IHeaders;
  if (headers === undefined) return copy;
  for (const [key, value] of Object.entries(headers)) {
    copy[key] = Array.isArray(value) ? [...value] : value;
  }
  return copy;
}

function asException(error: unknown): Error | string {
  return error instanceof Error || typeof error === 'string' ? error : String(error);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
