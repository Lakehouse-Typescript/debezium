import { ConnectDataError, Schema, Struct, type SchemaFieldDefinition } from '../connect/data.js';
import { Envelope, type OperationCode } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import {
  convertNeo4jProperty,
  optionalSchema,
  requiredSchema,
  type ConvertedNeo4jValue,
} from './neo4j-type-mapper.js';

type Naming = 'as_is' | 'snake_case';
type MissingBehavior = 'fail' | 'warn' | 'ignore';
type RelationshipMode = 'join_table' | 'foreign_key';
type Owner = 'start' | 'end';

interface LabelMapping {
  readonly label: string;
  readonly table?: string;
  readonly keyProperties: readonly string[];
  readonly propertiesInclude: ReadonlySet<string>;
  readonly propertiesExclude: ReadonlySet<string>;
}

interface RelationshipMapping {
  readonly entity: string;
  readonly type: string;
  readonly qualifier: string | null;
  readonly mode: RelationshipMode;
  readonly table?: string;
  readonly startColumn?: string;
  readonly endColumn?: string;
  readonly properties: readonly string[];
  readonly owner: Owner;
  readonly fkColumn?: string;
}

interface ConverterConfig {
  readonly tableNaming: Naming;
  readonly columnNaming: Naming;
  readonly fieldMissingBehavior: MissingBehavior;
  readonly tombstonesEnabled: boolean;
  readonly labelMappings: ReadonlyMap<string, LabelMapping>;
  readonly relationshipMappings: ReadonlyMap<string, RelationshipMapping>;
}

interface PropertyEndpoint {
  readonly struct: Struct;
  readonly labels: readonly string[];
}

interface Neo4jEvent {
  readonly root: Struct;
  readonly event: Struct;
  readonly metadata: Struct | null;
  readonly eventType: 'NODE' | 'RELATIONSHIP';
}

interface ConvertedColumn extends ConvertedNeo4jValue {}

interface EmittedRecord {
  readonly table: string;
  readonly keySchema: Schema;
  readonly key: Struct;
  readonly valueSchema: Schema;
  readonly value: Struct;
}

class SkipNeo4jRecord extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SkipNeo4jRecord';
  }
}

const SOURCE_SCHEMA = Schema.struct([
  { name: 'connector', schema: Schema.STRING_SCHEMA },
  { name: 'ts_ms', schema: Schema.primitive('int64', { optional: true }) },
  { name: 'txId', schema: Schema.primitive('int64', { optional: true }) },
  { name: 'table', schema: Schema.STRING_SCHEMA },
], { name: 'io.debezium.connector.neo4j.Source' });

const LABEL_KEYS = new Set(['table', 'key.properties', 'properties.include', 'properties.exclude']);
const RELATIONSHIP_KEYS = new Set([
  'mode', 'table', 'start.column', 'end.column', 'properties', 'owner', 'fk.column',
]);

/** Converts Neo4j EXTENDED CDC events into Debezium relational envelopes. */
export class Neo4jDebeziumConverter<R extends ConnectRecord<R>> implements Transformation<R> {
  private config: ConverterConfig;

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.config = parseConfig(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    this.config = parseConfig(config);
  }

  apply(record: R): R | null {
    if (record.value === null) return this.config.tombstonesEnabled ? record : null;
    const event = parseNeo4jEvent(record.value);
    if (event === null) return record;

    try {
      const emitted = buildDebeziumRecord(event, this.config);
      if (emitted === null) return null;
      return record.newRecord(
        emitted.table,
        record.kafkaPartition,
        emitted.keySchema,
        emitted.key,
        emitted.valueSchema,
        emitted.value,
        record.timestamp,
        record.headers,
      );
    } catch (error) {
      if (!(error instanceof SkipNeo4jRecord)) throw error;
      if (this.config.fieldMissingBehavior === 'warn') process.emitWarning(error.message);
      return null;
    }
  }

  close(): void {}
}

function parseConfig(raw: Readonly<Record<string, unknown>>): ConverterConfig {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw new ConnectDataError('Neo4jDebeziumConverter configuration must be an object');
  }
  const tableNaming = readEnum(raw['table.naming'], 'as_is', ['as_is', 'snake_case'], 'table.naming');
  const columnNaming = readEnum(raw['column.naming'], 'as_is', ['as_is', 'snake_case'], 'column.naming');
  readEnum(raw['relationship.fk.naming'], 'label_key', ['label_key'], 'relationship.fk.naming');
  const fieldMissingBehavior = readEnum(
    raw['field.missing.behavior'], 'warn', ['fail', 'warn', 'ignore'], 'field.missing.behavior',
  );
  const tombstonesEnabled = readBoolean(raw['tombstones.enabled'], true, 'tombstones.enabled');
  const labelMappings = parseLabelMappings(raw);
  const relationshipMappings = parseRelationshipMappings(raw);
  return Object.freeze({
    tableNaming, columnNaming, fieldMissingBehavior, tombstonesEnabled,
    labelMappings, relationshipMappings,
  });
}

function parseLabelMappings(raw: Readonly<Record<string, unknown>>): ReadonlyMap<string, LabelMapping> {
  const grouped = groupProperties(raw, 'label.');
  const mappings = new Map<string, LabelMapping>();
  for (const [label, properties] of grouped) {
    validateKeys(properties, LABEL_KEYS, `label.${label}`);
    const include = readList(properties.get('properties.include'));
    const exclude = readList(properties.get('properties.exclude'));
    if (include.length > 0 && exclude.length > 0) {
      throw new ConnectDataError(`label.${label}.properties.include and label.${label}.properties.exclude are mutually exclusive`);
    }
    const table = properties.get('table');
    mappings.set(label, Object.freeze({
      label,
      ...(table === undefined ? {} : { table }),
      keyProperties: Object.freeze(readList(properties.get('key.properties'))),
      propertiesInclude: new Set(include),
      propertiesExclude: new Set(exclude),
    }));
  }
  return mappings;
}

function parseRelationshipMappings(raw: Readonly<Record<string, unknown>>): ReadonlyMap<string, RelationshipMapping> {
  const grouped = groupProperties(raw, 'relationship.');
  const mappings = new Map<string, RelationshipMapping>();
  for (const [entity, properties] of grouped) {
    validateKeys(properties, RELATIONSHIP_KEYS, `relationship.${entity}`);
    const at = entity.indexOf('@');
    const type = at < 0 ? entity : entity.slice(0, at);
    const qualifier = at < 0 ? null : entity.slice(at + 1);
    const mode = readEnum(properties.get('mode'), 'join_table', ['join_table', 'foreign_key'], `relationship.${entity}.mode`);
    const owner = readEnum(properties.get('owner'), 'start', ['start', 'end'], `relationship.${entity}.owner`);
    if (mode === 'join_table' && (properties.has('fk.column') || properties.has('owner'))) {
      const invalid = properties.has('fk.column') ? 'fk.column' : 'owner';
      throw new ConnectDataError(`relationship.${entity}.${invalid} is valid only when mode=foreign_key`);
    }
    if (mode === 'foreign_key' && (properties.has('start.column') || properties.has('end.column'))) {
      const invalid = properties.has('start.column') ? 'start.column' : 'end.column';
      throw new ConnectDataError(`relationship.${entity}.${invalid} is valid only when mode=join_table`);
    }
    const optionalString = (name: string): string | undefined => properties.get(name);
    mappings.set(entity, Object.freeze({
      entity,
      type,
      qualifier,
      mode,
      ...(optionalString('table') === undefined ? {} : { table: optionalString('table')! }),
      ...(optionalString('start.column') === undefined ? {} : { startColumn: optionalString('start.column')! }),
      ...(optionalString('end.column') === undefined ? {} : { endColumn: optionalString('end.column')! }),
      properties: Object.freeze(readList(properties.get('properties'))),
      owner,
      ...(optionalString('fk.column') === undefined ? {} : { fkColumn: optionalString('fk.column')! }),
    }));
  }
  return mappings;
}

function groupProperties(
  raw: Readonly<Record<string, unknown>>,
  prefix: string,
): Map<string, Map<string, string>> {
  const grouped = new Map<string, Map<string, string>>();
  for (const [key, value] of Object.entries(raw)) {
    if (!key.startsWith(prefix)) continue;
    const withoutPrefix = key.slice(prefix.length);
    if (prefix === 'relationship.' && withoutPrefix === 'fk.naming') continue;
    const separator = withoutPrefix.indexOf('.');
    if (separator < 0) continue;
    const entity = withoutPrefix.slice(0, separator);
    const subKey = withoutPrefix.slice(separator + 1);
    let properties = grouped.get(entity);
    if (properties === undefined) {
      properties = new Map();
      grouped.set(entity, properties);
    }
    properties.set(subKey, String(value));
  }
  return grouped;
}

function validateKeys(properties: ReadonlyMap<string, string>, allowed: ReadonlySet<string>, prefix: string): void {
  for (const key of properties.keys()) {
    if (!allowed.has(key)) throw new ConnectDataError(`Unknown configuration property ${prefix}.${key}`);
  }
}

function parseNeo4jEvent(value: unknown): Neo4jEvent | null {
  if (!(value instanceof Struct)) return null;
  const eventValue = optionalField(value, 'event');
  if (!(eventValue instanceof Struct)) return null;
  const eventType = readStringField(eventValue, 'eventType');
  if (eventType !== 'NODE' && eventType !== 'RELATIONSHIP') return null;
  const metadataValue = optionalField(value, 'metadata');
  return {
    root: value,
    event: eventValue,
    metadata: metadataValue instanceof Struct ? metadataValue : null,
    eventType,
  };
}

function buildDebeziumRecord(event: Neo4jEvent, config: ConverterConfig): EmittedRecord | null {
  const operation = operationFromWire(readStringField(event.event, 'operation'));
  if (operation === null) throw missing(config, 'Neo4j CDC event has an unrecognized or absent operation', 'skipping record');
  return event.eventType === 'NODE'
    ? buildNodeRecord(event, operation, config)
    : buildRelationshipRecord(event, operation, config);
}

function buildNodeRecord(event: Neo4jEvent, operation: OperationCode, config: ConverterConfig): EmittedRecord {
  const labels = readStringList(event.event, 'labels');
  let mapping: LabelMapping | undefined;
  let mappedLabel: string | undefined;
  for (const label of labels) {
    const candidate = config.labelMappings.get(label);
    if (candidate === undefined) continue;
    if (mapping !== undefined) {
      throw missing(config, `Node has more than one mapped label ('${mappedLabel}' and '${label}'); the owning label is ambiguous`, 'skipping record');
    }
    mapping = candidate;
    mappedLabel = label;
  }

  const owningLabel = resolveOwningLabel(labels, mapping, config);
  const keyNames = resolveKeyNames(event, owningLabel, mapping, config);
  if (operation === 'u' && keyValueChanged(event, keyNames)) {
    throw missing(config,
      `Update for label '${owningLabel}' changes a primary-key value, which a stateless one-record SMT cannot represent as the delete+create pair the JDBC sink expects`,
      'skipping record');
  }

  const imageName = operation === 'd' ? 'before' : 'after';
  const image = stateProperties(event, imageName);
  if (image.size === 0) {
    throw missing(config, `Node event for label '${owningLabel}' (op=${operation}) has no ${imageName} image`, 'skipping record');
  }
  const table = mapping?.table ?? applyNaming(owningLabel, config.tableNaming);
  const rowColumns = nodeRowColumns(image, keyNames, mapping, config.columnNaming);
  const keyColumns = keySchemaColumns(image, keyNames, config.columnNaming, config);
  return emitRecord(table, operation, keyColumns, rowColumns, event);
}

function resolveOwningLabel(labels: readonly string[], mapping: LabelMapping | undefined, config: ConverterConfig): string {
  if (mapping !== undefined) return mapping.label;
  if (labels.length === 0) throw missing(config, 'Node event has no labels; cannot resolve a target table', 'skipping record');
  if (labels.length > 1) {
    throw missing(config, `Multi-label node ${formatList(labels)} has no label.<Label> mapping, so the owning label is unknown`, 'skipping record');
  }
  return labels[0]!;
}

function resolveKeyNames(
  event: Neo4jEvent,
  label: string,
  mapping: LabelMapping | undefined,
  config: ConverterConfig,
): string[] {
  if (mapping !== undefined && mapping.keyProperties.length > 0) return [...mapping.keyProperties];
  const keys = keysFor(event.event, label);
  if (keys === null || keys.size === 0) {
    throw missing(config,
      `Label '${label}' has no 'keys' entry (no Neo4j key/uniqueness constraint), so no portable primary key can be derived`,
      'skipping record');
  }
  return [...keys.keys()];
}

function keyValueChanged(event: Neo4jEvent, keyNames: readonly string[]): boolean {
  const before = stateProperties(event, 'before');
  const after = stateProperties(event, 'after');
  if (before.size === 0 || after.size === 0) return false;
  for (const name of keyNames) {
    const beforeValue = before.get(name);
    const afterValue = after.get(name);
    if (beforeValue === undefined || afterValue === undefined) continue;
    if (!deepEqual(convertNeo4jProperty(beforeValue).value, convertNeo4jProperty(afterValue).value)) return true;
  }
  return false;
}

function nodeRowColumns(
  image: ReadonlyMap<string, Struct>,
  keyNames: readonly string[],
  mapping: LabelMapping | undefined,
  naming: Naming,
): Map<string, ConvertedColumn> {
  const columns = new Map<string, ConvertedColumn>();
  for (const name of [...image.keys()].sort()) {
    const isKey = keyNames.includes(name);
    if (!isKey && mapping !== undefined && mapping.propertiesInclude.size > 0 &&
      !mapping.propertiesInclude.has(name)) continue;
    if (!isKey && mapping?.propertiesExclude.has(name)) continue;
    columns.set(applyNaming(name, naming), convertNeo4jProperty(image.get(name)!));
  }
  return columns;
}

function keySchemaColumns(
  image: ReadonlyMap<string, Struct>,
  keyNames: readonly string[],
  naming: Naming,
  config: ConverterConfig,
): Map<string, ConvertedColumn> {
  const columns = new Map<string, ConvertedColumn>();
  for (const name of keyNames) {
    const value = image.get(name);
    if (value === undefined) {
      throw missing(config, `Primary-key property '${name}' is absent from the change event image`, 'skipping record');
    }
    const converted = convertNeo4jProperty(value);
    columns.set(applyNaming(name, naming), { schema: requiredSchema(converted.schema), value: converted.value });
  }
  return columns;
}

function buildRelationshipRecord(
  event: Neo4jEvent,
  operation: OperationCode,
  config: ConverterConfig,
): EmittedRecord {
  const type = readStringField(event.event, 'type');
  const startStruct = optionalField(event.event, 'start');
  const endStruct = optionalField(event.event, 'end');
  if (type === null || !(startStruct instanceof Struct) || !(endStruct instanceof Struct)) {
    throw missing(config, 'Relationship event is missing its type or an endpoint', 'skipping record');
  }
  const start: PropertyEndpoint = { struct: startStruct, labels: readStringList(startStruct, 'labels') };
  const end: PropertyEndpoint = { struct: endStruct, labels: readStringList(endStruct, 'labels') };
  const mapping = relationshipMappingFor(config, type, start.labels, end.labels);
  if (mapping?.mode === 'foreign_key') return buildForeignKeyRelationship(event, operation, mapping, start, end, config);
  return buildJoinTableRelationship(event, operation, type, mapping, start, end, config);
}

function buildJoinTableRelationship(
  event: Neo4jEvent,
  operation: OperationCode,
  type: string,
  mapping: RelationshipMapping | undefined,
  start: PropertyEndpoint,
  end: PropertyEndpoint,
  config: ConverterConfig,
): EmittedRecord {
  const table = mapping?.table ?? applyNaming(type, config.tableNaming);
  const startColumns = endpointColumns(start, mapping?.startColumn, config);
  const endColumns = endpointColumns(end, mapping?.endColumn, config);
  const keyColumns = new Map<string, ConvertedColumn>([...startColumns, ...endColumns]);
  const rowColumns = new Map(keyColumns);
  if (operation !== 'd') {
    for (const [name, column] of relationshipProperties(event, mapping?.properties ?? [], config.columnNaming)) {
      rowColumns.set(name, column);
    }
  }
  return emitRecord(table, operation, keyColumns, rowColumns, event);
}

function buildForeignKeyRelationship(
  event: Neo4jEvent,
  operation: OperationCode,
  mapping: RelationshipMapping,
  start: PropertyEndpoint,
  end: PropertyEndpoint,
  config: ConverterConfig,
): EmittedRecord {
  const owner = mapping.owner === 'start' ? start : end;
  const other = mapping.owner === 'start' ? end : start;
  const ownerLabel = labelWithKey(owner);
  const otherLabel = labelWithKey(other);
  if (ownerLabel === null || otherLabel === null) {
    throw missing(config, 'Foreign-key relationship endpoint has no key columns', 'skipping record');
  }
  const ownerKey = keysFor(owner.struct, ownerLabel);
  const otherKey = keysFor(other.struct, otherLabel);
  if (ownerKey === null || ownerKey.size === 0 || otherKey === null || otherKey.size === 0) {
    throw missing(config, `Foreign-key relationship is missing endpoint keys for '${ownerLabel}' or '${otherLabel}'`, 'skipping record');
  }

  const table = mapping.table ?? applyNaming(ownerLabel, config.tableNaming);
  const keyColumns = new Map<string, ConvertedColumn>();
  for (const [name, value] of ownerKey) {
    const converted = convertNeo4jProperty(value);
    keyColumns.set(applyNaming(name, config.columnNaming), {
      schema: requiredSchema(converted.schema), value: converted.value,
    });
  }
  const rowColumns = new Map(keyColumns);
  const single = otherKey.size === 1;
  for (const [name, value] of otherKey) {
    const column = single && mapping.fkColumn !== undefined
      ? mapping.fkColumn
      : applyNaming(`${otherLabel}_${name}`, config.columnNaming);
    const converted = convertNeo4jProperty(value);
    rowColumns.set(column, {
      schema: optionalSchema(converted.schema),
      value: operation === 'd' ? null : converted.value,
    });
  }
  return emitRecord(table, 'u', keyColumns, rowColumns, event);
}

function endpointColumns(
  endpoint: PropertyEndpoint,
  columnOverride: string | undefined,
  config: ConverterConfig,
): Map<string, ConvertedColumn> {
  const label = labelWithKey(endpoint);
  if (label === null) throw missing(config, 'Relationship endpoint has no labels', 'skipping record');
  const keys = keysFor(endpoint.struct, label);
  if (keys === null || keys.size === 0) {
    throw missing(config, `Relationship endpoint label '${label}' has no key columns`, 'skipping record');
  }
  const columns = new Map<string, ConvertedColumn>();
  const single = keys.size === 1;
  for (const [name, value] of keys) {
    const column = single && columnOverride !== undefined
      ? columnOverride
      : applyNaming(`${label}_${name}`, config.columnNaming);
    const converted = convertNeo4jProperty(value);
    columns.set(column, { schema: requiredSchema(converted.schema), value: converted.value });
  }
  return columns;
}

function relationshipProperties(
  event: Neo4jEvent,
  selected: readonly string[],
  naming: Naming,
): Map<string, ConvertedColumn> {
  const properties = stateProperties(event, 'after');
  const columns = new Map<string, ConvertedColumn>();
  for (const name of [...properties.keys()].sort()) {
    if (selected.length > 0 && !selected.includes(name)) continue;
    columns.set(applyNaming(name, naming), convertNeo4jProperty(properties.get(name)!));
  }
  return columns;
}

function labelWithKey(endpoint: PropertyEndpoint): string | null {
  for (const label of endpoint.labels) {
    const keys = keysFor(endpoint.struct, label);
    if (keys !== null && keys.size > 0) return label;
  }
  return endpoint.labels[0] ?? null;
}

function relationshipMappingFor(
  config: ConverterConfig,
  type: string,
  startLabels: readonly string[],
  endLabels: readonly string[],
): RelationshipMapping | undefined {
  for (const startLabel of startLabels) {
    for (const endLabel of endLabels) {
      const qualified = config.relationshipMappings.get(`${type}@${startLabel}-${endLabel}`);
      if (qualified !== undefined) return qualified;
    }
  }
  return config.relationshipMappings.get(type);
}

function emitRecord(
  table: string,
  operation: OperationCode,
  keyColumns: ReadonlyMap<string, ConvertedColumn>,
  rowColumns: ReadonlyMap<string, ConvertedColumn>,
  event: Neo4jEvent,
): EmittedRecord {
  const key = structFromColumns(`${table}.Key`, keyColumns);
  const row = structFromColumns(`${table}.Value`, rowColumns, true);
  const source = buildSource(table, event);
  const envelope = Envelope.defineSchema()
    .withName(`${table}${Envelope.SCHEMA_NAME_SUFFIX}`)
    .withRecord(row.schema)
    .withSource(SOURCE_SCHEMA)
    .build();
  const timestamp = Date.now();
  let value: Struct;
  switch (operation) {
    case 'c': value = envelope.create(row, source, timestamp); break;
    case 'u': value = envelope.update(null, row, source, timestamp); break;
    case 'd': value = envelope.delete(row, source, timestamp); break;
    default: throw new ConnectDataError(`Unsupported Neo4j operation ${operation}`);
  }
  return { table, keySchema: key.schema, key, valueSchema: envelope.schema, value };
}

function structFromColumns(name: string, columns: ReadonlyMap<string, ConvertedColumn>, optional = false): Struct {
  const definitions: SchemaFieldDefinition[] = [...columns].map(([fieldName, column]) => ({
    name: fieldName,
    schema: column.schema,
  }));
  const schema = Schema.struct(definitions, { name, ...(optional ? { optional: true } : {}) });
  const value = new Struct(schema);
  for (const [fieldName, column] of columns) {
    if (column.value !== null && column.value !== undefined) value.put(fieldName, column.value);
  }
  return value;
}

function buildSource(table: string, event: Neo4jEvent): Struct {
  const source = new Struct(SOURCE_SCHEMA).put('connector', 'neo4j').put('table', table);
  const transactionTime = eventTransactionTime(event);
  if (transactionTime !== null) source.put('ts_ms', transactionTime);
  const txId = optionalField(event.root, 'txId');
  if (txId !== null && txId !== undefined) source.put('txId', normalizeInt64(txId));
  return source;
}

function eventTransactionTime(event: Neo4jEvent): bigint | null {
  const transactionTime = optionalField(event.metadata ?? undefined, 'txCommitTime');
  if (!(transactionTime instanceof Struct)) return null;
  const raw = readStringField(transactionTime, 'TZDT');
  if (raw === null) return null;
  const millis = Date.parse(raw);
  return Number.isFinite(millis) ? BigInt(millis) : null;
}

function parseOperation(value: string | null): OperationCode | null {
  switch (value) {
    case 'CREATE': return 'c';
    case 'UPDATE': return 'u';
    case 'DELETE': return 'd';
    default: return null;
  }
}

function operationFromWire(value: string | null): OperationCode | null {
  return parseOperation(value);
}

function stateProperties(event: Neo4jEvent, imageName: 'before' | 'after'): Map<string, Struct> {
  const state = optionalField(event.event, 'state');
  if (!(state instanceof Struct)) return new Map();
  const image = optionalField(state, imageName);
  if (!(image instanceof Struct)) return new Map();
  const properties = optionalField(image, 'properties');
  if (properties instanceof Map) {
    const result = new Map<string, Struct>();
    for (const [key, value] of properties) {
      if (value instanceof Struct) result.set(String(key), value);
    }
    return result;
  }
  if (isRecord(properties)) {
    const result = new Map<string, Struct>();
    for (const [key, value] of Object.entries(properties)) {
      if (value instanceof Struct) result.set(key, value);
    }
    return result;
  }
  return new Map();
}

function keysFor(container: Struct, label: string): Map<string, Struct> | null {
  const keys = optionalField(container, 'keys');
  if (!(keys instanceof Struct) || keys.schema.field(label) === undefined) return null;
  const groups = keys.get<unknown>(label);
  if (!Array.isArray(groups) || !(groups[0] instanceof Struct)) return null;
  const group = groups[0];
  const columns = new Map<string, Struct>();
  for (const field of group.schema.fields) {
    const value = group.get<unknown>(field.name);
    if (value instanceof Struct) columns.set(field.name, value);
  }
  return columns;
}

function optionalField(value: Struct | undefined, field: string): unknown {
  if (value === undefined || value.schema.field(field) === undefined) return null;
  return value.get(field);
}

function readStringField(value: Struct, field: string): string | null {
  const member = optionalField(value, field);
  if (member === null) return null;
  return typeof member === 'string' ? member : String(member);
}

function readStringList(value: Struct, field: string): string[] {
  const member = optionalField(value, field);
  if (!Array.isArray(member)) return [];
  return member.filter((item): item is string => typeof item === 'string');
}

function missing(config: ConverterConfig, problem: string, action: string): Error {
  if (config.fieldMissingBehavior === 'fail') {
    throw new ConnectDataError(`${problem}; failing record (field.missing.behavior=fail)`);
  }
  return new SkipNeo4jRecord(`${problem}; ${action}`);
}

function readEnum<const T extends string>(
  value: unknown,
  defaultValue: T,
  options: readonly T[],
  name: string,
): T {
  if (value === undefined || value === null) return defaultValue;
  if (typeof value !== 'string') throw new ConnectDataError(`${name} must be ${options.join(' or ')}`);
  const normalized = value.trim().toLowerCase();
  if (!options.includes(normalized as T)) throw new ConnectDataError(`${name} must be ${options.join(' or ')}`);
  return normalized as T;
}

function readBoolean(value: unknown, defaultValue: boolean, name: string): boolean {
  if (value === undefined || value === null) return defaultValue;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    if (value.trim().toLowerCase() === 'true') return true;
    if (value.trim().toLowerCase() === 'false') return false;
  }
  throw new ConnectDataError(`${name} must be true or false`);
}

function readList(value: string | undefined): string[] {
  if (value === undefined || value.trim().length === 0) return [];
  return value.split(',').map((part) => part.trim()).filter((part) => part.length > 0);
}

function applyNaming(value: string, naming: Naming): string {
  return naming === 'as_is'
    ? value
    : value.replace(/(?<=[a-z])(?=[A-Z])|(?<=[a-zA-Z])(?=[0-9])|(?<=[0-9])(?=[a-zA-Z])|\./g, '_').toLowerCase();
}

function normalizeInt64(value: unknown): bigint | number {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  throw new ConnectDataError('Neo4j transaction id must be a bigint or safe integer');
}

function formatList(values: readonly string[]): string {
  return `[${values.join(', ')}]`;
}

function deepEqual(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (left instanceof Uint8Array && right instanceof Uint8Array) {
    return left.length === right.length && left.every((byte, index) => byte === right[index]);
  }
  if (Array.isArray(left) && Array.isArray(right)) {
    return left.length === right.length && left.every((value, index) => deepEqual(value, right[index]));
  }
  if (left instanceof Map && right instanceof Map) {
    return left.size === right.size && [...left].every(([key, value]) => right.has(key) && deepEqual(value, right.get(key)));
  }
  if (isRecord(left) && isRecord(right)) {
    const leftEntries = Object.entries(left);
    const rightEntries = Object.entries(right);
    return leftEntries.length === rightEntries.length && leftEntries.every(([key, value]) =>
      Object.hasOwn(right, key) && deepEqual(value, right[key]));
  }
  return false;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) &&
    !(value instanceof Uint8Array) && !(value instanceof Struct) && !(value instanceof Map) && !(value instanceof Date);
}
