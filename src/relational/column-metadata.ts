import type { Schema, SchemaBuilder } from '../connect/data.js';

export interface RelationalColumnMetadata {
  readonly name: string;
  readonly dataCollection: string;
  readonly jdbcType: number;
  readonly nativeType: number;
  readonly typeName: string;
  readonly typeExpression: string;
  readonly length: number | null;
  readonly scale: number | null;
  readonly optional: boolean;
  readonly hasDefaultValue: boolean;
  readonly defaultValue: unknown;
  readonly charsetName: string | null;
  readonly comment?: string | null;
}

/** Column metadata exposed to custom converters in the same shape as Debezium's relational SPI. */
export interface RelationalColumn {
  name(): string;
  dataCollection(): string;
  jdbcType(): number;
  nativeType(): number;
  typeName(): string;
  typeExpression(): string;
  length(): number | null;
  scale(): number | null;
  isOptional(): boolean;
  hasDefaultValue(): boolean;
  defaultValue(): unknown;
  charsetName(): string | null;
  comment(): string | null;
}

export interface CustomConverterRegistration {
  register(fieldSchema: SchemaBuilder | Schema, converter: CustomValueConverter): void;
}

export type CustomValueConverter = (input: unknown) => unknown;

export interface CustomConverter {
  configure(properties: Readonly<Record<string, string>>): void;
  converterFor(field: RelationalColumn, registration: CustomConverterRegistration): void;
}

export interface CustomConverterFactoryRegistryOptions {
  readonly moduleSpecifierResolver?: (specifier: string) => Promise<string>;
}

export type CustomConverterFactory = () => CustomConverter;

export function relationalColumn(metadata: RelationalColumnMetadata): RelationalColumn {
  return Object.freeze({
    name: () => metadata.name,
    dataCollection: () => metadata.dataCollection,
    jdbcType: () => metadata.jdbcType,
    nativeType: () => metadata.nativeType,
    typeName: () => metadata.typeName,
    typeExpression: () => metadata.typeExpression,
    length: () => metadata.length,
    scale: () => metadata.scale,
    isOptional: () => metadata.optional,
    hasDefaultValue: () => metadata.hasDefaultValue,
    defaultValue: () => metadata.defaultValue,
    charsetName: () => metadata.charsetName,
    comment: () => metadata.comment ?? null,
  });
}

export function toRelationalColumnMetadata(column: RelationalColumn): RelationalColumnMetadata {
  return Object.freeze({
    name: column.name(),
    dataCollection: column.dataCollection(),
    jdbcType: column.jdbcType(),
    nativeType: column.nativeType(),
    typeName: column.typeName(),
    typeExpression: column.typeExpression(),
    length: column.length(),
    scale: column.scale(),
    optional: column.isOptional(),
    hasDefaultValue: column.hasDefaultValue(),
    defaultValue: column.defaultValue(),
    charsetName: column.charsetName(),
    comment: column.comment(),
  });
}
