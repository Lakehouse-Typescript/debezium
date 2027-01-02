/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError, Schema } from './data.js';
import {
  fromConnectDataAsync,
  type Converter,
  type HeaderConverter,
  type SchemaAndValue,
} from './converter.js';
import type { RecordHeader } from './record.js';
import type { ConverterRegistry } from './converter-registry.js';

export type ConverterDelegateFactory = (
  name: string,
  config: Readonly<Record<string, unknown>>,
  isKey: boolean,
) => Converter;

/** Debezium converter for raw bytes with an optional configured converter for other values. */
export class DebeziumByteArrayConverter implements Converter, HeaderConverter {
  private delegate: Converter | undefined;

  constructor(private readonly createDelegate: ConverterDelegateFactory = missingDelegateFactory) {}

  configure(config: Readonly<Record<string, unknown>>, isKey = false): void {
    const name = config['delegate.converter.type'];
    let nextDelegate: Converter | undefined;
    if (name === undefined) {
      nextDelegate = undefined;
    } else {
      if (typeof name !== 'string' || name.trim().length === 0) {
        throw new ConnectDataError('delegate.converter.type must be a non-empty converter class name');
      }
      const nestedConfig = Object.fromEntries(Object.entries(config)
        .filter(([key]) => key.startsWith('delegate.converter.type.'))
        .map(([key, value]) => [key.slice('delegate.converter.type.'.length), value]));
      nextDelegate = this.createDelegate(name, Object.freeze(nestedConfig), isKey);
    }
    const previousDelegate = this.delegate;
    this.delegate = nextDelegate;
    previousDelegate?.close();
  }

  fromConnectData(topic: string, schema: Schema | null, value: unknown, headers?: readonly RecordHeader[]): Uint8Array | null {
    if (schema !== null && schema.type !== 'bytes') return this.delegateOrThrow(topic, schema, value, headers);
    if (value === null) return null;
    if (value instanceof Uint8Array) return value;
    return this.delegateOrThrow(topic, schema, value, headers);
  }

  async fromConnectDataAsync(
    topic: string,
    schema: Schema | null,
    value: unknown,
    headers?: readonly RecordHeader[],
  ): Promise<Uint8Array | null> {
    if (schema !== null && schema.type !== 'bytes') return this.delegateOrThrowAsync(topic, schema, value, headers);
    if (value === null) return null;
    if (value instanceof Uint8Array) return value;
    return this.delegateOrThrowAsync(topic, schema, value, headers);
  }

  toConnectData(_topic: string, value: Uint8Array | null): SchemaAndValue {
    return Object.freeze({ schema: Schema.primitive('bytes', { optional: true }), value });
  }

  fromConnectHeader(topic: string, _headerKey: string, schema: Schema | null, value: unknown): Uint8Array | null {
    return this.fromConnectData(topic, schema, value);
  }

  fromConnectHeaderAsync(topic: string, _headerKey: string, schema: Schema | null, value: unknown): Promise<Uint8Array | null> {
    return this.fromConnectDataAsync(topic, schema, value);
  }

  toConnectHeader(topic: string, _headerKey: string, value: Uint8Array | null): SchemaAndValue {
    return this.toConnectData(topic, value);
  }

  close(): void {
    const delegate = this.delegate;
    this.delegate = undefined;
    delegate?.close();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  private delegateOrThrow(topic: string, schema: Schema | null, value: unknown, headers?: readonly RecordHeader[]): Uint8Array | null {
    if (this.delegate === undefined) {
      const type = schema?.type ?? (value === null ? 'null' : value instanceof Uint8Array ? 'bytes' : typeof value);
      throw new ConnectDataError(
        `A ${topic} value of type '${type}' requires delegate.converter.type to be configured`,
      );
    }
    return this.delegate.fromConnectData(topic, schema, value, headers);
  }

  private async delegateOrThrowAsync(
    topic: string,
    schema: Schema | null,
    value: unknown,
    headers?: readonly RecordHeader[],
  ): Promise<Uint8Array | null> {
    if (this.delegate === undefined) {
      const type = schema?.type ?? (value === null ? 'null' : value instanceof Uint8Array ? 'bytes' : typeof value);
      throw new ConnectDataError(
        `A ${topic} value of type '${type}' requires delegate.converter.type to be configured`,
      );
    }
    return fromConnectDataAsync(this.delegate, topic, schema, value, headers);
  }
}

/** Debezium converter for serialized payloads stored in byte arrays or buffers. */
export class BinaryDataConverter extends DebeziumByteArrayConverter {
  constructor(registry?: ConverterRegistry, createDelegate?: ConverterDelegateFactory) {
    super(createDelegate ?? (registry === undefined
      ? missingDelegateFactory
      : (name, config, isKey) => registry.createConverter(name, config, isKey)));
  }
}

function missingDelegateFactory(name: string): never {
  throw new ConnectDataError(`Delegate converter ${name} requires a ConverterRegistry`);
}
