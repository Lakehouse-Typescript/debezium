import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition, type SchemaOptions } from '../connect/data.js';
import { Envelope, EnvelopeFieldName, Operation } from '../connect/envelope.js';
import type { ConnectRecord, RecordHeader } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export type DeleteTombstoneHandling =
  | 'drop'
  | 'tombstone'
  | 'rewrite'
  | 'rewrite-with-tombstone'
  | 'delete-to-tombstone';

interface FieldReference {
  readonly host: string | null;
  readonly path: readonly string[];
  readonly outputName: string;
}

interface ResolvedField {
  readonly schema: Schema;
  readonly value: unknown;
}

const TRANSACTION_FIELDS = new Set(['id', 'total_order', 'data_collection_order']);
const ENVELOPE_FIELDS = new Set(['op', 'ts_ms', 'ts_us', 'ts_ns']);
const DELETE_FIELD = '__deleted';

export class ExtractNewRecordState<R extends ConnectRecord<R>> implements Transformation<R> {
  private deleteMode: DeleteTombstoneHandling = 'tombstone';
  private routeByField: string | null = null;
  private addFields: readonly FieldReference[] = [];
  private addHeaders: readonly FieldReference[] = [];
  private addFieldsPrefix = '__';
  private addHeadersPrefix = '__';
  private replaceNullWithDefault = true;
  private dropFieldsHeaderName = '';
  private dropFieldsFromKey = false;
  private dropFieldsKeepSchemaCompatible = true;

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.deleteMode = readDeleteMode(config['delete.tombstone.handling.mode']);
    const routeByField = readString(config['route.by.field'], '', 'route.by.field');
    this.routeByField = routeByField.length === 0 ? null : routeByField;
    this.addFieldsPrefix = readString(config['add.fields.prefix'], '__', 'add.fields.prefix');
    this.addHeadersPrefix = readString(config['add.headers.prefix'], '__', 'add.headers.prefix');
    this.addFields = parseFieldReferences(config['add.fields'], this.addFieldsPrefix);
    this.addHeaders = parseFieldReferences(config['add.headers'], this.addHeadersPrefix);
    this.replaceNullWithDefault = readBoolean(config['replace.null.with.default'], true, 'replace.null.with.default');
    this.dropFieldsHeaderName = readString(config['drop.fields.header.name'], '', 'drop.fields.header.name');
    this.dropFieldsFromKey = readBoolean(config['drop.fields.from.key'], false, 'drop.fields.from.key');
    this.dropFieldsKeepSchemaCompatible = readBoolean(
      config['drop.fields.keep.schema.compatible'],
      true,
      'drop.fields.keep.schema.compatible',
    );
  }

  apply(record: R): R | null {
    const envelope = this.validEnvelope(record);
    let headers = record.headers;
    if ((envelope !== null || record.value === null) && this.addHeaders.length > 0) {
      headers = this.makeHeaders(headers, envelope);
    }

    if (record.value === null) {
      if (this.deleteMode !== 'rewrite-with-tombstone') return null;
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
    if (envelope === null) return record;

    const before = envelope.get(EnvelopeFieldName.BEFORE);
    const after = envelope.get(EnvelopeFieldName.AFTER);
    if (before === null && after === null) return null;

    const beforeSchema = record.valueSchema!.field(EnvelopeFieldName.BEFORE)?.schema ?? null;
    const afterSchema = record.valueSchema!.field(EnvelopeFieldName.AFTER)?.schema ?? null;
    const isDelete = after === null;
    let value: unknown;
    let valueSchema: Schema | null;

    if (isDelete) {
      switch (this.deleteMode) {
        case 'drop':
          return null;
        case 'tombstone':
          value = null;
          valueSchema = afterSchema;
          break;
        case 'delete-to-tombstone':
          value = null;
          valueSchema = null;
          break;
        case 'rewrite':
        case 'rewrite-with-tombstone':
          value = before;
          valueSchema = beforeSchema;
          if (value instanceof Struct) {
            const updated = addDeletedField(value, true, this.replaceNullWithDefault);
            value = updated.value;
            valueSchema = updated.schema;
          }
          break;
      }
    } else {
      value = after;
      valueSchema = afterSchema;
      if ((this.deleteMode === 'rewrite' || this.deleteMode === 'rewrite-with-tombstone') && value instanceof Struct) {
        const updated = addDeletedField(value, false, this.replaceNullWithDefault);
        value = updated.value;
        valueSchema = updated.schema;
      }
    }

    let topic = record.topic;
    const routeValue = isDelete ? before : value;
    if (this.routeByField !== null) {
      if (!(routeValue instanceof Struct)) {
        throw new ConnectDataError(`route.by.field ${this.routeByField} requires a struct record`);
      }
      const routeField = routeValue.schema.field(this.routeByField);
      if (routeField === undefined) throw new ConnectDataError(`route.by.field ${this.routeByField} is missing from the record`);
      const route = routeValue.get<unknown>(this.routeByField);
      if (route !== null && typeof route !== 'string') {
        throw new ConnectDataError(`route.by.field ${this.routeByField} must contain a string`);
      }
      if (typeof route === 'string' && route.length > 0) topic = route;
    }

    if (value instanceof Struct && !isDelete && this.addFields.length > 0) {
      const updated = addMetadataFields(value, envelope, this.addFields, this.replaceNullWithDefault);
      value = updated.value;
      valueSchema = updated.schema;
    } else if (value instanceof Struct && isDelete && this.addFields.length > 0 &&
      (this.deleteMode === 'rewrite' || this.deleteMode === 'rewrite-with-tombstone')) {
      const updated = addMetadataFields(value, envelope, this.addFields, this.replaceNullWithDefault);
      value = updated.value;
      valueSchema = updated.schema;
    }

    if (value instanceof Struct && value.schema.optional) {
      // The row is no longer a nullable envelope field. Avro converters would write an optional schema as a union with null.
      valueSchema = requiredSchema(value.schema);
      value = copyStruct(value, valueSchema, false);
    }

    let result = record.newRecord(
      topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      valueSchema,
      value,
      record.timestamp,
      headers,
    );
    result = this.dropFields(result);
    return result;
  }

  close(): void {}

  private validEnvelope(record: R): Struct | null {
    return record.value instanceof Struct && Envelope.isEnvelopeSchema(record.valueSchema)
      ? record.value
      : null;
  }

  private makeHeaders(headers: readonly RecordHeader[], envelope: Struct | null): readonly RecordHeader[] {
    const added: RecordHeader[] = [];
    for (const reference of this.addHeaders) {
      if (envelope === null) {
        if (reference.host === null && reference.path.length === 1 && reference.path[0] === 'op') {
          added.push({ key: reference.outputName, schema: Schema.STRING_SCHEMA, value: Operation.DELETE });
        }
        continue;
      }
      const resolved = resolveReference(envelope, reference);
      if (resolved === null) continue;
      added.push({
        key: reference.outputName,
        schema: resolved.schema.withOptional(),
        value: resolved.value,
      });
    }
    return added.length === 0 ? headers : Object.freeze([...headers, ...added]);
  }

  private dropFields(record: R): R {
    if (this.dropFieldsHeaderName.length === 0) return record;
    const header = record.headers.find((candidate) => candidate.key === this.dropFieldsHeaderName);
    if (header?.value === null || header?.value === undefined) return record;
    if (!Array.isArray(header.value) || header.value.some((field) => typeof field !== 'string')) {
      throw new ConnectDataError(`Header ${this.dropFieldsHeaderName} must contain an array of field names`);
    }
    const fieldNames = new Set(header.value as string[]);
    if (fieldNames.size === 0) return record;

    let keySchema = record.keySchema;
    let key = record.key;
    if (this.dropFieldsFromKey && key instanceof Struct && keySchema?.type === 'struct') {
      const updated = omitFields(key, fieldNames, this.dropFieldsKeepSchemaCompatible);
      keySchema = updated.schema;
      key = updated.value;
    }
    let valueSchema = record.valueSchema;
    let value = record.value;
    if (value instanceof Struct && valueSchema?.type === 'struct') {
      const updated = omitFields(value, fieldNames, this.dropFieldsKeepSchemaCompatible);
      valueSchema = updated.schema;
      value = updated.value;
    }
    if (key === record.key && value === record.value) return record;
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      keySchema,
      key,
      valueSchema,
      value,
      record.timestamp,
      record.headers,
    );
  }
}

function readDeleteMode(value: unknown): DeleteTombstoneHandling {
  const raw = readString(value, 'tombstone', 'delete.tombstone.handling.mode').toLowerCase();
  if (['drop', 'tombstone', 'rewrite', 'rewrite-with-tombstone', 'delete-to-tombstone'].includes(raw)) {
    return raw as DeleteTombstoneHandling;
  }
  throw new ConnectDataError(
    'delete.tombstone.handling.mode must be drop, tombstone, rewrite, rewrite-with-tombstone, or delete-to-tombstone',
  );
}

function parseFieldReferences(value: unknown, prefix: string): readonly FieldReference[] {
  const fields = readStringList(value);
  return Object.freeze(fields.map((raw) => {
    const colon = raw.indexOf(':');
    if (colon !== raw.lastIndexOf(':')) throw new ConnectDataError(`Invalid metadata field mapping ${raw}`);
    const pathText = colon < 0 ? raw : raw.slice(0, colon);
    const alias = colon < 0 ? undefined : raw.slice(colon + 1);
    if (pathText.length === 0 || alias === '') throw new ConnectDataError(`Invalid metadata field mapping ${raw}`);
    const segments = pathText.split('.');
    if (segments.some((segment) => segment.length === 0)) throw new ConnectDataError(`Invalid metadata field path ${raw}`);
    let host: string | null;
    let path: string[];
    if (segments.length > 1) {
      host = segments[0]!;
      path = segments.slice(1);
    } else {
      const field = segments[0]!;
      host = ENVELOPE_FIELDS.has(field) ? null : TRANSACTION_FIELDS.has(field) ? 'transaction' : 'source';
      path = [field];
    }
    const outputName = prefix + (alias ?? (segments.length > 1 ? [host, ...path].join('_') : path[0]!));
    return Object.freeze({ host, path: Object.freeze(path), outputName });
  }));
}

function resolveReference(envelope: Struct, reference: FieldReference): ResolvedField | null {
  if (reference.host !== null) {
    const hostField = envelope.schema.field(reference.host);
    if (hostField !== undefined) {
      const resolved = resolveSchemaPath(hostField.schema, envelope.get(reference.host), reference.path);
      if (resolved !== null) return resolved;
    }
  }
  return resolveSchemaPath(envelope.schema, envelope, reference.path);
}

function resolveSchemaPath(schema: Schema, value: unknown, path: readonly string[]): ResolvedField | null {
  let fieldSchema: Schema | null = null;
  for (const pathPart of path) {
    const field = schema.field(pathPart);
    if (field === undefined) return null;
    fieldSchema = field.schema;
    value = value instanceof Struct ? value.get(pathPart) : null;
    schema = field.schema;
  }
  return fieldSchema === null ? null : { schema: fieldSchema, value };
}

function addDeletedField(value: Struct, deleted: boolean, replaceNullWithDefault: boolean): { readonly schema: Schema; readonly value: Struct } {
  const currentField = value.schema.field(DELETE_FIELD);
  if (currentField !== undefined && currentField.schema.type !== 'string') {
    throw new ConnectDataError(`${DELETE_FIELD} must use a string schema`);
  }
  const fieldSchema = currentField?.schema ?? Schema.STRING_SCHEMA.withOptional();
  const schema = extendStructSchema(value.schema, currentField === undefined
    ? [{ name: DELETE_FIELD, schema: fieldSchema }]
    : []);
  const updated = copyStruct(value, schema, replaceNullWithDefault);
  updated.put(DELETE_FIELD, deleted ? 'true' : 'false');
  return { schema, value: updated };
}

function addMetadataFields(
  value: Struct,
  envelope: Struct,
  references: readonly FieldReference[],
  replaceNullWithDefault: boolean,
): { readonly schema: Schema; readonly value: Struct } {
  const additions: { readonly reference: FieldReference; readonly field: SchemaFieldDefinition; readonly value: unknown }[] = [];
  for (const reference of references) {
    if (value.schema.field(reference.outputName) !== undefined) continue;
    const resolved = resolveReference(envelope, reference);
    if (resolved === null) continue;
    let fieldValue = resolved.value;
    if (fieldValue === null && replaceNullWithDefault && resolved.schema.hasDefaultValue &&
      resolved.schema.defaultValue !== null) {
      fieldValue = resolved.schema.defaultValue;
    }
    additions.push({
      reference,
      field: { name: reference.outputName, schema: resolved.schema.withOptional() },
      value: fieldValue,
    });
  }
  if (additions.length === 0) return { schema: value.schema, value };
  const schema = extendStructSchema(value.schema, additions.map((addition) => addition.field));
  const updated = copyStruct(value, schema, false);
  for (const addition of additions) updated.put(addition.reference.outputName, addition.value);
  return { schema, value: updated };
}

function omitFields(
  value: Struct,
  requestedFields: ReadonlySet<string>,
  keepSchemaCompatible: boolean,
): { readonly schema: Schema; readonly value: Struct } {
  const omitted = new Set(value.schema.fields
    .filter((field) => requestedFields.has(field.name) && (!keepSchemaCompatible || field.schema.optional))
    .map((field) => field.name));
  if (omitted.size === 0) return { schema: value.schema, value };
  const schema = extendStructSchema(
    value.schema,
    [],
    value.schema.fields.filter((field) => !omitted.has(field.name)),
  );
  const updated = new Struct(schema);
  for (const field of schema.fields) {
    if (value.has(field.name)) updated.put(field.name, value.get(field.name));
  }
  return { schema, value: updated };
}

function extendStructSchema(
  base: Schema,
  addedFields: readonly SchemaFieldDefinition[],
  retainedFields: readonly SchemaFieldDefinition[] = base.fields,
): Schema {
  const names = new Set(retainedFields.map((field) => field.name));
  const fields = [...retainedFields];
  for (const field of addedFields) {
    if (names.has(field.name)) continue;
    fields.push(field);
    names.add(field.name);
  }
  return Schema.struct(fields, { ...schemaOptions(base), optional: false });
}

const requiredSchemas = new WeakMap<Schema, Schema>();

function requiredSchema(schema: Schema): Schema {
  let required = requiredSchemas.get(schema);
  if (required === undefined) {
    required = schema.withOptional(false);
    requiredSchemas.set(schema, required);
  }
  return required;
}

function schemaOptions(schema: Schema): SchemaOptions {
  return {
    optional: schema.optional,
    parameters: schema.parameters,
    ...(schema.name === undefined ? {} : { name: schema.name }),
    ...(schema.version === undefined ? {} : { version: schema.version }),
    ...(schema.doc === undefined ? {} : { doc: schema.doc }),
  };
}

function copyStruct(value: Struct, schema: Schema, replaceNullWithDefault: boolean): Struct {
  const result = new Struct(schema);
  for (const field of value.schema.fields) {
    const rawValue = value.get(field.name);
    const fieldValue = rawValue === null && replaceNullWithDefault && field.schema.hasDefaultValue &&
      field.schema.defaultValue !== null ? field.schema.defaultValue : rawValue;
    if (fieldValue !== null || value.has(field.name)) result.put(field.name, fieldValue);
  }
  return result;
}

function readString(value: unknown, fallback: string, name: string): string {
  if (value === undefined) return fallback;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be a string`);
  return value;
}

function readStringList(value: unknown): string[] {
  if (value === undefined || value === null || value === '') return [];
  const fields = Array.isArray(value) ? value : typeof value === 'string' ? value.split(',') : null;
  if (fields === null || fields.some((field) => typeof field !== 'string')) {
    throw new ConnectDataError('Transformation field lists must be comma-separated strings or string arrays');
  }
  return fields.map((field) => field.trim()).filter((field) => field.length > 0);
}

function readBoolean(value: unknown, fallback: boolean, name: string): boolean {
  if (value === undefined) return fallback;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new ConnectDataError(`${name} must be true or false`);
}
