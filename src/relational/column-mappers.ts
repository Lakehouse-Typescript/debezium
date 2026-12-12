import { createHash } from 'node:crypto';
import { ConnectDataError, SchemaBuilder } from '../connect/data.js';
import type { CustomValueConverter, RelationalColumn } from './column-metadata.js';
import { toRelationalColumnMetadata } from './column-metadata.js';

export interface ColumnMapper {
  create(column: RelationalColumn): CustomValueConverter | null;
  alterFieldSchema(column: RelationalColumn, schemaBuilder: SchemaBuilder): void;
}

interface MapperRule {
  readonly matches: (column: RelationalColumn) => boolean;
  readonly mapper: ColumnMapper;
}

interface CachedMappingConverter {
  readonly mapper: ColumnMapper;
  readonly fingerprint: string;
  readonly converter: CustomValueConverter | null;
}

/** Selects schema and value mappings using Debezium's relational column configuration. */
export class ColumnMappers {
  private readonly mappingConverters = new Map<string, CachedMappingConverter>();

  constructor(private readonly rules: readonly MapperRule[] = []) {}

  static create(config: Readonly<Record<string, unknown>>): ColumnMappers {
    const builder = new ColumnMappersBuilder();
    const entries = Object.entries(config).filter((entry) => entry[1] !== undefined && entry[1] !== null);
    for (const [name, value] of entries) {
      const truncate = /^column\.truncate\.to\.(\d+)\.chars$/.exec(name);
      if (truncate !== null) {
        builder.truncateStrings(String(value), Number(truncate[1]));
      }
    }
    for (const [name, value] of entries) {
      const mask = /^column\.mask\.with\.(\d+)\.chars$/.exec(name);
      if (mask !== null) {
        builder.maskStrings(String(value), Number(mask[1]));
      }
    }
    const columnPatterns = config['column.propagate.source.type'];
    if (columnPatterns !== undefined && columnPatterns !== null) {
      builder.propagateSourceTypeToSchemaParameter(String(columnPatterns));
    }
    const datatypePatterns = config['datatype.propagate.source.type'];
    if (datatypePatterns !== undefined && datatypePatterns !== null) {
      builder.propagateSourceTypeToSchemaParameterByDatatype(String(datatypePatterns));
    }
    for (const [name, value] of entries) {
      const hash = /^column\.mask\.hash\.(?!v2\.)(.+?)\.with\.salt\.(.+)$/.exec(name);
      if (hash !== null) {
        builder.maskStringsByHashing(String(value), hash[1]!, hash[2]!, 'v1');
      }
    }
    for (const [name, value] of entries) {
      const hashV2 = /^column\.mask\.hash\.v2\.(.+?)\.with\.salt\.(.+)$/.exec(name);
      if (hashV2 !== null) {
        builder.maskStringsByHashing(String(value), hashV2[1]!, hashV2[2]!, 'v2');
      }
    }
    return builder.build();
  }

  mapperFor(column: RelationalColumn): ColumnMapper | null {
    return this.rules.find((rule) => rule.matches(column))?.mapper ?? null;
  }

  mappingConverterFor(column: RelationalColumn): CustomValueConverter | null {
    const mapper = this.mapperFor(column);
    if (mapper === null) return null;
    const key = `${column.dataCollection()}\u0000${column.name()}`;
    const fingerprint = mappingFingerprint(column);
    const cached = this.mappingConverters.get(key);
    if (cached?.mapper === mapper && cached.fingerprint === fingerprint) return cached.converter;
    const converter = mapper.create(column);
    this.mappingConverters.set(key, { mapper, fingerprint, converter });
    return converter;
  }

  alterFieldSchema(column: RelationalColumn, schemaBuilder: SchemaBuilder): SchemaBuilder {
    const mapper = this.mapperFor(column);
    if (mapper !== null) {
      this.mappingConverterFor(column);
      mapper.alterFieldSchema(column, schemaBuilder);
    }
    return schemaBuilder;
  }

  applyValue(column: RelationalColumn, value: unknown): unknown {
    const converter = this.mappingConverterFor(column);
    return converter === null ? value : converter(value);
  }

  isEmpty(): boolean {
    return this.rules.length === 0;
  }
}

export class ColumnMappersBuilder {
  private readonly rules: MapperRule[] = [];

  map(fullyQualifiedColumnNames: string, mapper: ColumnMapper): this {
    const matchers = compilePatterns(fullyQualifiedColumnNames);
    this.rules.push({
      matches: (column) => matchAny(matchers, `${column.dataCollection()}.${column.name()}`),
      mapper,
    });
    return this;
  }

  mapByDatatype(columnDatatypes: string, mapper: ColumnMapper): this {
    const matchers = compilePatterns(columnDatatypes);
    this.rules.push({
      matches: (column) => matchAny(matchers, `${column.dataCollection()}.${column.typeName()}`),
      mapper,
    });
    return this;
  }

  truncateStrings(fullyQualifiedColumnNames: string, maxLength: number): this {
    if (!Number.isSafeInteger(maxLength) || maxLength < 0) {
      throw new ConnectDataError('Maximum column truncation length must be a non-negative integer');
    }
    return this.map(fullyQualifiedColumnNames, new TruncateColumn(maxLength));
  }

  maskStrings(fullyQualifiedColumnNames: string, mask: number | string, maskChar = '*'): this {
    const value = typeof mask === 'number'
      ? maskChar.repeat(validateMaskLength(mask))
      : mask;
    return this.map(fullyQualifiedColumnNames, new MaskStrings(value));
  }

  maskStringsByHashing(
    fullyQualifiedColumnNames: string,
    hashAlgorithm: string,
    salt: string,
    version: 'v1' | 'v2' = 'v1',
  ): this {
    try {
      createHash(hashAlgorithm);
    } catch (error) {
      throw new ConnectDataError(`Unsupported column mask hash algorithm ${hashAlgorithm}`, { cause: error });
    }
    return this.map(fullyQualifiedColumnNames, new HashStrings(hashAlgorithm, salt, version));
  }

  propagateSourceTypeToSchemaParameter(fullyQualifiedColumnNames: string): this {
    return this.map(fullyQualifiedColumnNames, new PropagateSourceMetadata());
  }

  propagateSourceTypeToSchemaParameterByDatatype(columnDatatypes: string): this {
    return this.mapByDatatype(columnDatatypes, new PropagateSourceMetadata());
  }

  build(): ColumnMappers {
    return new ColumnMappers(Object.freeze([...this.rules]));
  }
}

class TruncateColumn implements ColumnMapper {
  constructor(private readonly maxLength: number) {}

  create(column: RelationalColumn): CustomValueConverter | null {
    const metadata = toRelationalColumnMetadata(column);
    if (metadata.length !== null && metadata.length >= 0 && metadata.length <= this.maxLength) return null;
    return (value) => {
      if (typeof value === 'string' && value.length > this.maxLength) {
        let end = this.maxLength;
        if (end > 0 && isHighSurrogate(value.charCodeAt(end - 1)) && isLowSurrogate(value.charCodeAt(end))) end--;
        return value.slice(0, end);
      }
      if (value instanceof Uint8Array && value.byteLength > this.maxLength) return value.slice(0, this.maxLength);
      return value;
    };
  }

  alterFieldSchema(column: RelationalColumn, schemaBuilder: SchemaBuilder): void {
    const metadata = toRelationalColumnMetadata(column);
    if (metadata.length === null || metadata.length < 0 || metadata.length > this.maxLength) {
      schemaBuilder.parameter('truncateLength', String(this.maxLength));
    }
  }
}

class MaskStrings implements ColumnMapper {
  constructor(private readonly maskValue: string) {}

  create(column: RelationalColumn): CustomValueConverter | null {
    if (!isTextType(column.jdbcType())) return null;
    return () => this.maskValue;
  }

  alterFieldSchema(_column: RelationalColumn, schemaBuilder: SchemaBuilder): void {
    schemaBuilder.parameter('masked', 'true');
  }
}

class HashStrings implements ColumnMapper {
  constructor(
    private readonly algorithm: string,
    private readonly salt: string,
    private readonly version: 'v1' | 'v2',
  ) {}

  create(column: RelationalColumn): CustomValueConverter | null {
    const length = column.length();
    if (!isTextType(column.jdbcType())) return null;
    return (value) => {
      if (typeof value !== 'string') return null;
      const bytes = this.version === 'v1' ? javaSerializedString(value) : Buffer.from(value, 'utf8');
      const hashed = createHash(this.algorithm).update(this.salt, 'utf8').update(bytes).digest('hex');
      return length !== null && length > 0 ? hashed.slice(0, length) : hashed;
    };
  }

  alterFieldSchema(_column: RelationalColumn, schemaBuilder: SchemaBuilder): void {
    schemaBuilder.parameter('masked', 'true');
  }
}

class PropagateSourceMetadata implements ColumnMapper {
  create(_column: RelationalColumn): null {
    return null;
  }

  alterFieldSchema(column: RelationalColumn, schemaBuilder: SchemaBuilder): void {
    schemaBuilder.parameter('__debezium.source.column.type', column.typeName().toUpperCase());
    if (column.length() !== null) {
      schemaBuilder.parameter('__debezium.source.column.length', String(column.length()));
    }
    if (column.scale() !== null) {
      schemaBuilder.parameter('__debezium.source.column.scale', String(column.scale()));
    }
    const comment = column.comment();
    if (comment !== null && comment.length > 0) {
      schemaBuilder.parameter('__debezium.source.column.comment', comment);
    }
    schemaBuilder.parameter('__debezium.source.column.name', column.name());
  }
}

function compilePatterns(value: string): readonly RegExp[] {
  const patterns = splitRegexSelectors(value);
  if (patterns.length === 0) throw new ConnectDataError('Column mapping must include at least one selector pattern');
  return Object.freeze(patterns.map((pattern) => {
    try {
      return new RegExp(`^(?:${pattern})$`, 'i');
    } catch (error) {
      throw new ConnectDataError(`Invalid column selector pattern ${pattern}`, { cause: error });
    }
  }));
}

function matchAny(patterns: readonly RegExp[], value: string): boolean {
  return patterns.some((pattern) => {
    const match = pattern.exec(value);
    return match !== null && match.index === 0 && match[0].length === value.length;
  });
}

function splitRegexSelectors(value: string): string[] {
  const patterns: string[] = [];
  let start = 0;
  for (let index = 0; index < value.length; index++) {
    const character = value[index];
    if (character === '\\') {
      if (index + 1 >= value.length) {
        throw new ConnectDataError('Column mapping contains an unterminated escape sequence');
      }
      index++;
    } else if (character === ',') {
      addRegexSelector(patterns, value.slice(start, index));
      start = index + 1;
    }
  }
  addRegexSelector(patterns, value.slice(start));
  return patterns;
}

function addRegexSelector(patterns: string[], value: string): void {
  const pattern = value.trim().replace(/\\,/g, ',');
  if (pattern.length > 0) patterns.push(pattern);
}

function mappingFingerprint(column: RelationalColumn): string {
  const metadata = toRelationalColumnMetadata(column);
  const values = [
    metadata.jdbcType,
    metadata.nativeType,
    metadata.typeName,
    metadata.typeExpression,
    metadata.length,
    metadata.scale,
    metadata.optional,
    metadata.hasDefaultValue,
    metadata.defaultValue,
    metadata.charsetName,
    metadata.comment,
  ];
  try {
    return JSON.stringify(values, (_key, value: unknown) => {
      if (typeof value === 'bigint') return `${value}n`;
      if (value instanceof Uint8Array) return Array.from(value);
      if (value instanceof Date) return value.toISOString();
      return value;
    });
  } catch {
    return JSON.stringify(values.slice(0, 8)) + `\u0000${String(metadata.defaultValue)}` +
      `\u0000${metadata.charsetName ?? ''}\u0000${metadata.comment ?? ''}`;
  }
}

function validateMaskLength(length: number): number {
  if (!Number.isSafeInteger(length) || length < 0) {
    throw new ConnectDataError('Column mask length must be a non-negative integer');
  }
  return length;
}

function isTextType(jdbcType: number): boolean {
  return [1, 12, -1, -15, -9, -16, 2005, 2011, 70].includes(jdbcType);
}

function isHighSurrogate(codeUnit: number): boolean {
  return codeUnit >= 0xd800 && codeUnit <= 0xdbff;
}

function isLowSurrogate(codeUnit: number): boolean {
  return codeUnit >= 0xdc00 && codeUnit <= 0xdfff;
}

function javaSerializedString(value: string): Buffer {
  const encoded = javaModifiedUtf8(value);
  const header = Buffer.from([0xac, 0xed, 0x00, 0x05]);
  if (encoded.length <= 0xffff) {
    const descriptor = Buffer.alloc(3);
    descriptor[0] = 0x74;
    descriptor.writeUInt16BE(encoded.length, 1);
    return Buffer.concat([header, descriptor, encoded]);
  }
  const descriptor = Buffer.alloc(9);
  descriptor[0] = 0x7c;
  descriptor.writeBigUInt64BE(BigInt(encoded.length), 1);
  return Buffer.concat([header, descriptor, encoded]);
}

function javaModifiedUtf8(value: string): Buffer {
  const bytes: number[] = [];
  for (let index = 0; index < value.length; index++) {
    const codeUnit = value.charCodeAt(index);
    if (codeUnit >= 0x0001 && codeUnit <= 0x007f) {
      bytes.push(codeUnit);
    } else if (codeUnit <= 0x07ff) {
      bytes.push(0xc0 | (codeUnit >> 6), 0x80 | (codeUnit & 0x3f));
    } else {
      bytes.push(0xe0 | (codeUnit >> 12), 0x80 | ((codeUnit >> 6) & 0x3f), 0x80 | (codeUnit & 0x3f));
    }
  }
  return Buffer.from(bytes);
}
