import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';

export type FieldSyntaxVersion = 'V1' | 'V2';

export interface FieldPath {
  readonly source: string;
  readonly segments: readonly string[];
}

export function parseFieldPath(value: unknown, name: string, syntaxVersion: FieldSyntaxVersion): FieldPath {
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  if (syntaxVersion === 'V1') return Object.freeze({ source: value, segments: Object.freeze([value]) });

  const segments: string[] = [];
  let current = '';
  let quoted = false;
  for (let index = 0; index < value.length; index++) {
    const character = value[index]!;
    if (quoted && character === '\\' && value[index + 1] === '`') {
      current += '`';
      index++;
    } else if (character === '`') {
      if (quoted) {
        quoted = false;
      } else if (current.length === 0) {
        quoted = true;
      } else {
        current += character;
      }
    } else if (character === '.' && !quoted) {
      segments.push(current);
      current = '';
    } else {
      current += character;
    }
  }
  if (quoted) throw new ConnectDataError(`Incomplete backtick pair in ${name}: ${value}`);
  segments.push(current);
  return Object.freeze({ source: value, segments: Object.freeze(segments) });
}

export function readFieldSyntaxVersion(config: Readonly<Record<string, unknown>>): FieldSyntaxVersion {
  const value = config['field.syntax.version'] ?? 'V1';
  if (typeof value !== 'string' || !['V1', 'V2'].includes(value.toUpperCase())) {
    throw new ConnectDataError('field.syntax.version must be V1 or V2');
  }
  return value.toUpperCase() as FieldSyntaxVersion;
}

export function readFieldList(value: unknown, name: string): readonly string[] {
  let fields: readonly unknown[];
  if (typeof value === 'string') fields = value.split(',').map((field) => field.trim());
  else if (Array.isArray(value)) fields = value;
  else throw new ConnectDataError(`${name} must be a comma-separated string or an array of strings`);
  if (fields.length === 0 || fields.some((field) => typeof field !== 'string' || field.length === 0)) {
    throw new ConnectDataError(`${name} must contain at least one non-empty field name`);
  }
  return Object.freeze(fields as string[]);
}

export function readReplaceNullWithDefault(config: Readonly<Record<string, unknown>>): boolean {
  const value = config['replace.null.with.default'] ?? true;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new ConnectDataError('replace.null.with.default must be true or false');
}

export function schemaFieldAtPath(schema: Schema, path: FieldPath): SchemaFieldDefinition | null {
  let current = schema;
  for (let index = 0; index < path.segments.length; index++) {
    if (current.type !== 'struct') return null;
    const field = current.field(path.segments[index]!);
    if (field === undefined) return null;
    if (index === path.segments.length - 1) return field;
    current = field.schema;
  }
  return null;
}

export function valueAtPath(value: unknown, path: FieldPath, replaceNullWithDefault: boolean): unknown {
  let current = value;
  for (let index = 0; index < path.segments.length; index++) {
    const segment = path.segments[index]!;
    if (current === null || current === undefined) return null;
    if (current instanceof Struct) {
      const field = current.schema.field(segment);
      if (field === undefined) return null;
      current = current.get(segment);
      if (current === null && (index < path.segments.length - 1 || replaceNullWithDefault) &&
        field.schema.hasDefaultValue && field.schema.defaultValue !== null) {
        current = field.schema.defaultValue;
      }
      continue;
    }
    if (current instanceof Map) {
      current = current.get(segment) ?? null;
      continue;
    }
    if (isRecord(current)) {
      current = Object.hasOwn(current, segment) ? current[segment] ?? null : null;
      continue;
    }
    throw new ConnectDataError(`Cannot access field ${segment} on a non-struct value`);
  }
  return current;
}

export function isSchemalessMap(value: unknown): value is Readonly<Record<string, unknown>> | ReadonlyMap<string, unknown> {
  return value instanceof Map || isRecord(value);
}

export function schemalessMapValue(value: Readonly<Record<string, unknown>> | ReadonlyMap<string, unknown>, path: FieldPath): unknown {
  let current: unknown = value;
  for (const segment of path.segments) {
    if (current instanceof Map) {
      current = current.get(segment) ?? null;
    } else if (isRecord(current)) {
      current = Object.hasOwn(current, segment) ? current[segment] ?? null : null;
    } else if (current === null || current === undefined) {
      return null;
    } else {
      throw new ConnectDataError(`Cannot access field ${segment} on a non-map value`);
    }
  }
  return current;
}

export function createNullPrototypeMap(entries: readonly (readonly [string, unknown])[]): Record<string, unknown> {
  const value: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const [key, member] of entries) value[key] = member;
  return value;
}

export function schemaFieldDefinitionsAtPaths(
  schema: Schema,
  paths: readonly FieldPath[],
): readonly SchemaFieldDefinition[] {
  return paths.map((path) => {
    const field = schemaFieldAtPath(schema, path);
    if (field === null) throw new ConnectDataError(`Field does not exist: ${path.source}`);
    return { name: path.source, schema: field.schema };
  });
}

export function readSchemaDefault(value: unknown, schema: Schema, enabled: boolean): unknown {
  if (value === null && enabled && schema.hasDefaultValue && schema.defaultValue !== null) {
    return schema.defaultValue;
  }
  return value;
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Uint8Array) && !(value instanceof Date) && !(value instanceof Struct);
}
