import { Schema, SchemaBuilder } from '../connect/data.js';
import { ColumnMappers } from './column-mappers.js';
import type { CustomConverterRegistry } from './custom-converters.js';
import { relationalColumn, type RelationalColumnMetadata } from './column-metadata.js';

export function buildRelationalFieldSchema(
  metadata: RelationalColumnMetadata,
  defaultSchema: Schema,
  customConverters: CustomConverterRegistry,
  columnMappers: ColumnMappers,
): Schema {
  const customSchema = customConverters.registerConverterFor(metadata);
  const builder = customSchema ?? SchemaBuilder.from(defaultSchema);
  const column = relationalColumn(metadata);
  columnMappers.alterFieldSchema(column, builder);
  if (metadata.optional) builder.optional();
  if (metadata.comment !== undefined && metadata.comment !== null && metadata.comment.length > 0) {
    builder.doc(metadata.comment);
  }
  return builder.build();
}

export function convertRelationalValue(
  metadata: RelationalColumnMetadata,
  rawValue: unknown,
  outputSchema: Schema,
  customConverters: CustomConverterRegistry,
  columnMappers: ColumnMappers,
  convertByDefault: (value: unknown, schema: Schema) => unknown,
): unknown {
  return resolveRelationalConversion(metadata, customConverters, columnMappers)(rawValue, outputSchema, convertByDefault);
}

export type RelationalConversion = (
  rawValue: unknown,
  outputSchema: Schema,
  convertByDefault: (value: unknown, schema: Schema) => unknown,
) => unknown;

/** Looks up a column's custom converter and mapping once, for callers that convert many rows. */
export function resolveRelationalConversion(
  metadata: RelationalColumnMetadata,
  customConverters: CustomConverterRegistry,
  columnMappers: ColumnMappers,
): RelationalConversion {
  const converter = customConverters.getValueConverter(metadata);
  const mapping = columnMappers.mappingConverterFor(relationalColumn(metadata));
  return (rawValue, outputSchema, convertByDefault) => {
    const input = rawValue === undefined ? null : rawValue;
    const value = converter === undefined
      ? input === null ? null : convertByDefault(input, outputSchema)
      : converter(input);
    return mapping === null ? value : mapping(value);
  };
}
