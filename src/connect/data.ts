import { ConnectDataError } from '../error-definitions.js';
export type SchemaType =
  | 'int8'
  | 'int16'
  | 'int32'
  | 'int64'
  | 'float32'
  | 'float64'
  | 'boolean'
  | 'string'
  | 'bytes'
  | 'array'
  | 'map'
  | 'struct';

export type PrimitiveSchemaType = Exclude<SchemaType, 'array' | 'map' | 'struct'>;

export interface SchemaOptions {
  readonly name?: string;
  readonly version?: number;
  readonly doc?: string;
  readonly optional?: boolean;
  readonly defaultValue?: unknown;
  readonly parameters?: Readonly<Record<string, string>>;
}

export interface SchemaFieldDefinition {
  readonly name: string;
  readonly schema: Schema;
}

export interface SchemaField extends SchemaFieldDefinition {
  readonly index: number;
}

export { ConnectDataError } from '../error-definitions.js';

export class ConnectNotFoundError extends ConnectDataError {}

export class ConnectConflictError extends ConnectDataError {}

export { RetriableConnectError } from '../error-definitions.js';

export class Schema {
  static readonly INT8_SCHEMA = new Schema('int8');
  static readonly INT16_SCHEMA = new Schema('int16');
  static readonly INT32_SCHEMA = new Schema('int32');
  static readonly INT64_SCHEMA = new Schema('int64');
  static readonly FLOAT32_SCHEMA = new Schema('float32');
  static readonly FLOAT64_SCHEMA = new Schema('float64');
  static readonly BOOLEAN_SCHEMA = new Schema('boolean');
  static readonly STRING_SCHEMA = new Schema('string');
  static readonly BYTES_SCHEMA = new Schema('bytes');

  readonly name: string | undefined;
  readonly version: number | undefined;
  readonly doc: string | undefined;
  readonly optional: boolean;
  readonly hasDefaultValue: boolean;
  readonly defaultValue: unknown;
  readonly parameters: Readonly<Record<string, string>>;
  readonly keySchema: Schema | undefined;
  readonly valueSchema: Schema | undefined;
  readonly fields: readonly SchemaField[];
  private readonly fieldByName: ReadonlyMap<string, SchemaField>;

  private constructor(
    readonly type: SchemaType,
    options: SchemaOptions = {},
    keySchema?: Schema,
    valueSchema?: Schema,
    fields: readonly SchemaFieldDefinition[] = [],
  ) {
    if (!['int8', 'int16', 'int32', 'int64', 'float32', 'float64', 'boolean', 'string', 'bytes', 'array', 'map', 'struct']
      .includes(type)) {
      throw new ConnectDataError(`Unknown schema type ${String(type)}`);
    }
    if (typeof options !== 'object' || options === null || Array.isArray(options)) {
      throw new ConnectDataError('Schema options must be an object');
    }
    if (options.parameters !== undefined &&
      (typeof options.parameters !== 'object' || options.parameters === null || Array.isArray(options.parameters) ||
        Object.values(options.parameters).some((value) => typeof value !== 'string'))) {
      throw new ConnectDataError('Schema parameters must be a string-valued object');
    }
    if (options.name !== undefined && options.name.length === 0) {
      throw new ConnectDataError('Schema name must be a non-empty string');
    }
    if (options.version !== undefined && !Number.isInteger(options.version)) {
      throw new ConnectDataError('Schema version must be an integer');
    }
    if (options.doc !== undefined && typeof options.doc !== 'string') {
      throw new ConnectDataError('Schema documentation must be a string');
    }
    if (options.optional !== undefined && typeof options.optional !== 'boolean') {
      throw new ConnectDataError('Schema optional must be a boolean');
    }

    this.name = options.name;
    this.version = options.version;
    this.doc = options.doc;
    this.optional = options.optional ?? false;
    this.hasDefaultValue = Object.hasOwn(options, 'defaultValue');
    this.defaultValue = options.defaultValue;
    this.parameters = Object.freeze({ ...(options.parameters ?? {}) });
    this.keySchema = keySchema;
    this.valueSchema = valueSchema;

    if (type === 'array' && valueSchema === undefined) {
      throw new ConnectDataError('Array schemas require a value schema');
    }
    if (type === 'map' && (keySchema === undefined || valueSchema === undefined)) {
      throw new ConnectDataError('Map schemas require key and value schemas');
    }
    if (type === 'struct' && (keySchema !== undefined || valueSchema !== undefined)) {
      throw new ConnectDataError('Struct schemas cannot have map or array schemas');
    }
    if (type !== 'array' && type !== 'map' && type !== 'struct' &&
      (keySchema !== undefined || valueSchema !== undefined || fields.length > 0)) {
      throw new ConnectDataError(`Primitive ${type} schemas cannot have child schemas`);
    }
    if (this.hasDefaultValue && this.defaultValue === undefined) {
      throw new ConnectDataError('A schema default value cannot be undefined');
    }

    if (!Array.isArray(fields)) throw new ConnectDataError('Struct fields must be an array');
    const fieldNames = new Set<string>();
    const frozenFields = fields.map((field, index): SchemaField => {
      if (typeof field !== 'object' || field === null || typeof field.name !== 'string' ||
        !(field.schema instanceof Schema)) {
        throw new ConnectDataError(`Invalid struct field at index ${index}`);
      }
      if (field.name.length === 0) throw new ConnectDataError('Schema field names must be non-empty strings');
      if (fieldNames.has(field.name)) throw new ConnectDataError(`Duplicate schema field ${field.name}`);
      fieldNames.add(field.name);
      return Object.freeze({ name: field.name, schema: field.schema, index });
    });
    if (type !== 'struct' && frozenFields.length > 0) {
      throw new ConnectDataError(`${type} schemas cannot contain fields`);
    }
    this.fields = Object.freeze(frozenFields);
    this.fieldByName = new Map(frozenFields.map((field) => [field.name, field]));
    if (this.hasDefaultValue) {
      if (this.type === 'struct' && this.defaultValue instanceof Struct &&
        sameSchemaShape(this, this.defaultValue.schema)) {
        this.defaultValue.validate('schema default');
      } else {
        this.validate(this.defaultValue, 'schema default');
      }
    }
    Object.freeze(this);
  }

  static primitive(type: PrimitiveSchemaType, options: SchemaOptions = {}): Schema {
    if (Object.keys(options).length === 0) {
      switch (type) {
        case 'int8': return Schema.INT8_SCHEMA;
        case 'int16': return Schema.INT16_SCHEMA;
        case 'int32': return Schema.INT32_SCHEMA;
        case 'int64': return Schema.INT64_SCHEMA;
        case 'float32': return Schema.FLOAT32_SCHEMA;
        case 'float64': return Schema.FLOAT64_SCHEMA;
        case 'boolean': return Schema.BOOLEAN_SCHEMA;
        case 'string': return Schema.STRING_SCHEMA;
        case 'bytes': return Schema.BYTES_SCHEMA;
      }
    }
    return new Schema(type, options);
  }

  static array(valueSchema: Schema, options: SchemaOptions = {}): Schema {
    return new Schema('array', options, undefined, valueSchema);
  }

  static map(keySchema: Schema, valueSchema: Schema, options: SchemaOptions = {}): Schema {
    return new Schema('map', options, keySchema, valueSchema);
  }

  static struct(fields: readonly SchemaFieldDefinition[], options: SchemaOptions = {}): Schema {
    return new Schema('struct', options, undefined, undefined, fields);
  }

  field(name: string): SchemaField | undefined {
    return this.fieldByName.get(name);
  }

  withOptional(optional = true): Schema {
    const options: SchemaOptions = {
      optional,
      parameters: this.parameters,
      ...(this.name === undefined ? {} : { name: this.name }),
      ...(this.version === undefined ? {} : { version: this.version }),
      ...(this.doc === undefined ? {} : { doc: this.doc }),
      ...(this.hasDefaultValue ? { defaultValue: this.defaultValue } : {}),
    };
    switch (this.type) {
      case 'array': return Schema.array(this.valueSchema!, options);
      case 'map': return Schema.map(this.keySchema!, this.valueSchema!, options);
      case 'struct': return Schema.struct(this.fields, options);
      default: return Schema.primitive(this.type, options);
    }
  }

  validate(value: unknown, path = 'value'): void {
    if (value === null) {
      if (this.optional) return;
      throw new ConnectDataError(`${path} is null but its schema is required`);
    }

    switch (this.type) {
      case 'int8':
        validateInteger(value, -128, 127, path);
        return;
      case 'int16':
        validateInteger(value, -32_768, 32_767, path);
        return;
      case 'int32':
        validateInteger(value, -2_147_483_648, 2_147_483_647, path);
        return;
      case 'int64':
        validateInt64(value, path);
        return;
      case 'float32':
      case 'float64':
        if (typeof value !== 'number') throw invalidValue(path, this.type, value);
        return;
      case 'boolean':
        if (typeof value !== 'boolean') throw invalidValue(path, this.type, value);
        return;
      case 'string':
        if (typeof value !== 'string') throw invalidValue(path, this.type, value);
        return;
      case 'bytes':
        if (!(value instanceof Uint8Array)) throw invalidValue(path, this.type, value);
        return;
      case 'array': {
        if (!Array.isArray(value)) throw invalidValue(path, this.type, value);
        const elementSchema = this.valueSchema!;
        for (let index = 0; index < value.length; index++) {
          elementSchema.validate(value[index], `${path}[${index}]`);
        }
        return;
      }
      case 'map':
        this.validateMap(value, path);
        return;
      case 'struct':
        if (!(value instanceof Struct)) throw invalidValue(path, this.type, value);
        if (!this.equals(value.schema)) throw new ConnectDataError(`${path} uses a different struct schema`);
        value.validate(path);
        return;
    }
  }

  equals(other: Schema): boolean {
    if (!(other instanceof Schema)) return false;
    if (this === other) return true;
    if (this.type !== other.type || this.name !== other.name || this.version !== other.version ||
      this.doc !== other.doc || this.optional !== other.optional ||
      this.hasDefaultValue !== other.hasDefaultValue ||
      (this.hasDefaultValue && !sameValue(this.defaultValue, other.defaultValue)) ||
      !sameParameters(this.parameters, other.parameters) ||
      !sameSchema(this.keySchema, other.keySchema) || !sameSchema(this.valueSchema, other.valueSchema) ||
      this.fields.length !== other.fields.length) return false;

    return this.fields.every((field, index) => {
      const otherField = other.fields[index];
      return otherField !== undefined && field.name === otherField.name && field.index === otherField.index &&
        field.schema.equals(otherField.schema);
    });
  }

  private validateMap(value: unknown, path: string): void {
    const keySchema = this.keySchema!;
    const valueSchema = this.valueSchema!;
    let entries: readonly (readonly [unknown, unknown])[];
    if (value instanceof Map) {
      entries = [...value.entries()];
    } else if (keySchema.type === 'string' && isRecord(value)) {
      entries = Object.entries(value);
    } else {
      throw invalidValue(path, this.type, value);
    }
    entries.forEach(([key, member], index) => {
      keySchema.validate(key, `${path}.key[${index}]`);
      valueSchema.validate(member, `${path}.value[${index}]`);
    });
  }
}

/** Builds immutable Connect schemas using the familiar Kafka Connect builder API. */
export class SchemaBuilder {
  private options: {
    name?: string;
    version?: number;
    doc?: string;
    optional?: boolean;
    defaultValue?: unknown;
    parameters: Record<string, string>;
  } = { parameters: {} };
  private readonly fields: SchemaFieldDefinition[] = [];

  private constructor(
    private readonly schemaType: SchemaType,
    private readonly keySchema?: Schema,
    private readonly valueSchema?: Schema,
  ) {}

  static int8(): SchemaBuilder { return new SchemaBuilder('int8'); }
  static int16(): SchemaBuilder { return new SchemaBuilder('int16'); }
  static int32(): SchemaBuilder { return new SchemaBuilder('int32'); }
  static int64(): SchemaBuilder { return new SchemaBuilder('int64'); }
  static float32(): SchemaBuilder { return new SchemaBuilder('float32'); }
  static float64(): SchemaBuilder { return new SchemaBuilder('float64'); }
  static bool(): SchemaBuilder { return new SchemaBuilder('boolean'); }
  static string(): SchemaBuilder { return new SchemaBuilder('string'); }
  static bytes(): SchemaBuilder { return new SchemaBuilder('bytes'); }

  static array(valueSchema: Schema | SchemaBuilder): SchemaBuilder {
    return new SchemaBuilder('array', undefined, asSchema(valueSchema));
  }

  static map(keySchema: Schema | SchemaBuilder, valueSchema: Schema | SchemaBuilder): SchemaBuilder {
    return new SchemaBuilder('map', asSchema(keySchema), asSchema(valueSchema));
  }

  static struct(): SchemaBuilder {
    return new SchemaBuilder('struct');
  }

  static from(schema: Schema): SchemaBuilder {
    const builder = schema.type === 'array'
      ? SchemaBuilder.array(schema.valueSchema!)
      : schema.type === 'map'
        ? SchemaBuilder.map(schema.keySchema!, schema.valueSchema!)
        : new SchemaBuilder(schema.type, undefined, undefined);
    builder.options = {
      ...(schema.name === undefined ? {} : { name: schema.name }),
      ...(schema.version === undefined ? {} : { version: schema.version }),
      ...(schema.doc === undefined ? {} : { doc: schema.doc }),
      optional: schema.optional,
      ...(schema.hasDefaultValue ? { defaultValue: schema.defaultValue } : {}),
      parameters: { ...schema.parameters },
    };
    builder.fields.push(...schema.fields.map(({ name, schema: fieldSchema }) => ({ name, schema: fieldSchema })));
    return builder;
  }

  name(value: string): this {
    this.options.name = value;
    return this;
  }

  version(value: number): this {
    this.options.version = value;
    return this;
  }

  doc(value: string): this {
    this.options.doc = value;
    return this;
  }

  optional(): this {
    this.options.optional = true;
    return this;
  }

  required(): this {
    this.options.optional = false;
    return this;
  }

  defaultValue(value: unknown): this {
    this.options.defaultValue = value;
    return this;
  }

  parameter(name: string, value: string): this {
    this.options.parameters[name] = value;
    return this;
  }

  parameters(values: Readonly<Record<string, string>>): this {
    Object.assign(this.options.parameters, values);
    return this;
  }

  field(name: string, schema: Schema | SchemaBuilder): this {
    if (this.schemaType !== 'struct') throw new ConnectDataError('Fields can only be added to struct schemas');
    this.fields.push({ name, schema: asSchema(schema) });
    return this;
  }

  build(): Schema {
    const options: SchemaOptions = {
      ...(this.options.name === undefined ? {} : { name: this.options.name }),
      ...(this.options.version === undefined ? {} : { version: this.options.version }),
      ...(this.options.doc === undefined ? {} : { doc: this.options.doc }),
      ...(this.options.optional === undefined ? {} : { optional: this.options.optional }),
      ...(Object.hasOwn(this.options, 'defaultValue') ? { defaultValue: this.options.defaultValue } : {}),
      ...(Object.keys(this.options.parameters).length === 0 ? {} : { parameters: this.options.parameters }),
    };
    switch (this.schemaType) {
      case 'array': return Schema.array(this.valueSchema!, options);
      case 'map': return Schema.map(this.keySchema!, this.valueSchema!, options);
      case 'struct': return Schema.struct(this.fields, options);
      default: return Schema.primitive(this.schemaType, options);
    }
  }
}

function asSchema(schema: Schema | SchemaBuilder): Schema {
  return schema instanceof Schema ? schema : schema.build();
}

export class Struct {
  private readonly values = new Map<string, unknown>();
  /** Set once no required field is missing. Fields cannot be removed, so it stays true. */
  private complete = false;

  constructor(readonly schema: Schema) {
    if (schema.type !== 'struct') throw new ConnectDataError('Struct requires a struct schema');
  }

  put<T>(name: string, value: T): this {
    const field = this.schema.field(name);
    if (field === undefined) throw new ConnectDataError(`Struct schema has no field ${name}`);
    if (value === undefined) throw new ConnectDataError(`Struct field ${name} cannot be undefined`);
    field.schema.validate(value, `field ${name}`);
    this.values.set(name, value);
    return this;
  }

  get<T = unknown>(name: string): T | null {
    const field = this.schema.field(name);
    if (field === undefined) throw new ConnectDataError(`Struct schema has no field ${name}`);
    return (this.values.has(name) ? this.values.get(name) : null) as T | null;
  }

  has(name: string): boolean {
    if (this.schema.field(name) === undefined) throw new ConnectDataError(`Struct schema has no field ${name}`);
    return this.values.has(name);
  }

  validate(path = 'struct'): this {
    if (!this.complete) {
      for (const field of this.schema.fields) {
        if (this.values.has(field.name) || field.schema.optional || field.schema.hasDefaultValue) continue;
        throw new ConnectDataError(`${path} is missing required field ${field.name}`);
      }
      this.complete = true;
    }
    // put() has checked every value. Only the contents of nested values can have changed since.
    for (const field of nestedFields(this.schema)) {
      if (this.values.has(field.name)) field.schema.validate(this.values.get(field.name), `${path}.${field.name}`);
    }
    return this;
  }

  entries(): readonly (readonly [string, unknown])[] {
    return this.schema.fields
      .filter((field) => this.values.has(field.name))
      .map((field) => [field.name, this.values.get(field.name)] as const);
  }
}

const nestedFieldsBySchema = new WeakMap<Schema, readonly SchemaField[]>();

function nestedFields(schema: Schema): readonly SchemaField[] {
  let fields = nestedFieldsBySchema.get(schema);
  if (fields === undefined) {
    fields = schema.fields.filter(({ schema: { type } }) => type === 'struct' || type === 'array' || type === 'map');
    nestedFieldsBySchema.set(schema, fields);
  }
  return fields;
}

const INT64_MIN = -(1n << 63n);
const INT64_MAX = (1n << 63n) - 1n;

function validateInteger(value: unknown, minimum: number, maximum: number, path: string): void {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < minimum || value > maximum) {
    throw new ConnectDataError(`${path} must be an integer between ${minimum} and ${maximum}`);
  }
}

function validateInt64(value: unknown, path: string): void {
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new ConnectDataError(`${path} must be a bigint or safe integer number`);
    return;
  }
  if (typeof value !== 'bigint' || value < INT64_MIN || value > INT64_MAX) {
    throw new ConnectDataError(`${path} must be a signed 64-bit integer`);
  }
}

function invalidValue(path: string, type: SchemaType, value: unknown): ConnectDataError {
  const actual = value === null ? 'null' : Array.isArray(value) ? 'array' : typeof value;
  return new ConnectDataError(`${path} must match ${type}, received ${actual}`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}

function sameSchema(left: Schema | undefined, right: Schema | undefined): boolean {
  return left === undefined ? right === undefined : right !== undefined && left.equals(right);
}

function sameSchemaShape(left: Schema, right: Schema): boolean {
  if (left.type !== right.type || left.name !== right.name || left.version !== right.version ||
    left.doc !== right.doc ||
    !sameParameters(left.parameters, right.parameters) || left.fields.length !== right.fields.length ||
    !sameSchemaShapeOptional(left.keySchema, right.keySchema) ||
    !sameSchemaShapeOptional(left.valueSchema, right.valueSchema)) return false;

  return left.fields.every((field, index) => {
    const other = right.fields[index];
    return other !== undefined && field.name === other.name && field.index === other.index &&
      sameSchemaShape(field.schema, other.schema);
  });
}

function sameSchemaShapeOptional(left: Schema | undefined, right: Schema | undefined): boolean {
  return left === undefined ? right === undefined : right !== undefined && sameSchemaShape(left, right);
}

function sameParameters(left: Readonly<Record<string, string>>, right: Readonly<Record<string, string>>): boolean {
  const leftEntries = Object.entries(left);
  const rightEntries = Object.entries(right);
  return leftEntries.length === rightEntries.length &&
    leftEntries.every(([name, value]) => right[name] === value);
}

function sameValue(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (left instanceof Struct && right instanceof Struct) {
    const leftEntries = left.entries();
    const rightEntries = right.entries();
    return sameSchemaShape(left.schema, right.schema) && leftEntries.length === rightEntries.length &&
      leftEntries.every(([name, value], index) => {
        const other = rightEntries[index];
        return other !== undefined && name === other[0] && sameValue(value, other[1]);
      });
  }
  if (left instanceof Map && right instanceof Map) {
    if (left.size !== right.size) return false;
    return [...left.entries()].every(([key, value]) => {
      for (const [otherKey, otherValue] of right) {
        if (sameValue(key, otherKey)) return sameValue(value, otherValue);
      }
      return false;
    });
  }
  if (left instanceof Uint8Array && right instanceof Uint8Array) {
    return left.length === right.length && left.every((byte, index) => byte === right[index]);
  }
  if (Array.isArray(left) && Array.isArray(right)) {
    return left.length === right.length && left.every((value, index) => sameValue(value, right[index]));
  }
  if (left instanceof Date && right instanceof Date) return left.getTime() === right.getTime();
  if (isRecord(left) && isRecord(right)) {
    const leftKeys = Object.keys(left);
    const rightKeys = Object.keys(right);
    return leftKeys.length === rightKeys.length &&
      leftKeys.every((key) => Object.hasOwn(right, key) && sameValue(left[key], right[key]));
  }
  return false;
}

export function isConnectConflictError(error: unknown): error is ConnectConflictError {
  return error instanceof ConnectConflictError;
}

export function isConnectNotFoundError(error: unknown): error is ConnectNotFoundError {
  return error instanceof ConnectNotFoundError;
}
