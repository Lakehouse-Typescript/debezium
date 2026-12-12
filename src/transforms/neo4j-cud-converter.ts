import { ConnectDataError, Schema, Struct, type SchemaField } from '../connect/data.js';
import { Envelope, EnvelopeFieldName, operationForCode } from '../connect/envelope.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

type CudOperation = 'merge' | 'match' | 'delete';
type MissingBehavior = 'fail' | 'warn' | 'ignore';
type NodeMode = 'node' | 'relationship';
type OutputMode = 'array' | 'single';
type Direction = 'outgoing' | 'incoming';

interface RelationshipMapping {
  readonly fkColumn: string;
  readonly type: string;
  readonly direction: Direction;
  readonly targetLabel: string;
  readonly targetId: string;
  readonly targetNodeOp: 'match' | 'merge';
  readonly properties: readonly string[];
}

interface TableMapping {
  readonly tableName: string;
  readonly nodeMode: NodeMode;
  readonly nodeLabels: readonly string[];
  readonly nodeIdProperties: readonly string[];
  readonly propertiesInclude: ReadonlySet<string>;
  readonly propertiesExclude: ReadonlySet<string>;
  readonly deleteDetach: boolean;
  readonly relationships: readonly RelationshipMapping[];
  readonly fkColumns: ReadonlySet<string>;
}

interface Endpoint {
  readonly labels: readonly string[];
  readonly ids: Readonly<Record<string, unknown>>;
  readonly op: 'match' | 'merge';
}

interface NodeEvent {
  readonly type: 'node';
  readonly op: CudOperation;
  readonly labels: readonly string[];
  readonly ids: Readonly<Record<string, unknown>>;
  readonly properties?: Readonly<Record<string, unknown>>;
  readonly detach?: boolean;
}

interface RelationshipEvent {
  readonly type: 'relationship';
  readonly op: CudOperation;
  readonly rel_type: string;
  readonly from: Endpoint;
  readonly to: Endpoint;
  readonly properties?: Readonly<Record<string, unknown>>;
}

type CudEvent = NodeEvent | RelationshipEvent;

const NODE_KEYS = new Set([
  'node.mode', 'node.labels', 'node.id.properties', 'node.properties.include',
  'node.properties.exclude', 'node.delete.detach',
]);
const RELATIONSHIP_KEYS = new Set([
  'type', 'direction', 'target.label', 'target.id', 'target.node.op', 'properties',
]);
/** Converts Debezium envelope records to the Neo4j Kafka sink CUD event format. */
export class Neo4jCudConverter<R extends ConnectRecord<R>> implements Transformation<R> {
  private outputMode: OutputMode = 'array';
  private tombstonesEnabled = true;
  private missingBehavior: MissingBehavior = 'warn';
  private mappings: ReadonlyMap<string, TableMapping> = new Map();

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    if (typeof config !== 'object' || config === null || Array.isArray(config)) {
      throw new ConnectDataError('Neo4jCudConverter configuration must be an object');
    }
    const outputMode = readEnum(config['output.mode'], 'array', ['array', 'single'], 'output.mode');
    const tombstonesEnabled = readBoolean(config['tombstones.enabled'], true, 'tombstones.enabled');
    const missingBehavior = readEnum(
      config['field.missing.behavior'], 'warn', ['fail', 'warn', 'ignore'], 'field.missing.behavior',
    );
    const mappings = parseTableMappings(config);
    if (mappings.size === 0) {
      throw new ConnectDataError('At least one per-table mapping is required, for example table.<name>.node.id.properties');
    }
    this.outputMode = outputMode;
    this.tombstonesEnabled = tombstonesEnabled;
    this.missingBehavior = missingBehavior;
    this.mappings = mappings;
  }

  apply(record: R): R | null {
    if (record.value === null) return this.tombstonesEnabled ? record : null;
    if (!Envelope.isEnvelopeSchema(record.valueSchema)) return record;
    if (!(record.value instanceof Struct)) return record;

    const table = readSourceTable(record.value);
    const mapping = table === null ? undefined : this.mappings.get(table);
    if (mapping === undefined) return record;

    const operation = operationForCode(record.value.get(EnvelopeFieldName.OPERATION));
    if (operation === null) {
      throw new ConnectDataError(`Unrecognized operation '${String(record.value.get(EnvelopeFieldName.OPERATION))}' for mapped table '${table}'; the Neo4j CUD converter does not know how to handle it`);
    }
    if (operation === 't' || operation === 'm') {
      process.emitWarning(`Dropping non-DML operation '${operation}' for mapped table '${table}'; Neo4j CUD format cannot represent it`);
      return null;
    }

    const cudOperation: CudOperation = operation === 'd' ? 'delete' : 'merge';
    const data = record.value.get<unknown>(operation === 'd' ? EnvelopeFieldName.BEFORE : EnvelopeFieldName.AFTER);
    if (!(data instanceof Struct)) {
      this.onMissingField(
        `Change event for table '${table}' (op=${operation}) has no '${operation === 'd' ? 'before' : 'after'}' image; cannot build a CUD event`,
        'dropping record',
      );
      return null;
    }

    const events = buildEvents(data, cudOperation, mapping, this.outputMode, (message, action) => {
      this.onMissingField(message, action);
    });
    if (events.length === 0) return null;
    const serialized = this.outputMode === 'array'
      ? events.map(serializeEvent)
      : serializeEvent(events[0]!);
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      Schema.STRING_SCHEMA,
      stringifyJson(serialized),
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}

  private onMissingField(problem: string, action: string): void {
    if (this.missingBehavior === 'fail') {
      throw new ConnectDataError(`${problem}; failing record (field.missing.behavior=fail)`);
    }
    if (this.missingBehavior === 'warn') {
      process.emitWarning(`${problem}; ${action} (field.missing.behavior=warn)`);
    }
  }
}

function parseTableMappings(config: Readonly<Record<string, unknown>>): ReadonlyMap<string, TableMapping> {
  const grouped = new Map<string, Map<string, string>>();
  for (const [key, value] of Object.entries(config)) {
    if (!key.startsWith('table.')) continue;
    const withoutPrefix = key.slice('table.'.length);
    const separator = withoutPrefix.indexOf('.');
    if (separator < 1) continue;
    const tableName = withoutPrefix.slice(0, separator);
    const subKey = withoutPrefix.slice(separator + 1);
    let properties = grouped.get(tableName);
    if (properties === undefined) {
      properties = new Map();
      grouped.set(tableName, properties);
    }
    properties.set(subKey, String(value));
  }

  const mappings = new Map<string, TableMapping>();
  for (const [tableName, properties] of grouped) {
    mappings.set(tableName, buildTableMapping(tableName, properties));
  }
  return mappings;
}

function buildTableMapping(tableName: string, raw: ReadonlyMap<string, string>): TableMapping {
  for (const key of raw.keys()) {
    if (NODE_KEYS.has(key)) continue;
    if (key.startsWith('relationship.')) {
      const withoutPrefix = key.slice('relationship.'.length);
      const separator = withoutPrefix.indexOf('.');
      if (separator > 0 && RELATIONSHIP_KEYS.has(withoutPrefix.slice(separator + 1))) continue;
    }
    throw new ConnectDataError(`Unknown configuration property for table '${tableName}': table.${tableName}.${key}`);
  }

  const nodeMode = readEnum(raw.get('node.mode'), 'node', ['node', 'relationship'], `table.${tableName}.node.mode`);
  const nodeLabels = readList(raw.get('node.labels'));
  const nodeIdProperties = readList(raw.get('node.id.properties'));
  const propertiesInclude = new Set(readList(raw.get('node.properties.include')));
  const propertiesExclude = new Set(readList(raw.get('node.properties.exclude')));
  if (propertiesInclude.size > 0 && propertiesExclude.size > 0) {
    throw new ConnectDataError(`table.${tableName}.node.properties.include and .node.properties.exclude are mutually exclusive`);
  }
  const deleteDetach = readBoolean(raw.get('node.delete.detach'), true, `table.${tableName}.node.delete.detach`);
  const relationships = parseRelationships(nodeMode, raw, tableName);
  if (nodeMode === 'node' && nodeIdProperties.length === 0) {
    throw new ConnectDataError(`table.${tableName}.node.id.properties is required when node.mode=node`);
  }
  if (nodeMode === 'node' && nodeLabels.length === 0) {
    throw new ConnectDataError(`table.${tableName}.node.labels is required when node.mode=node`);
  }
  if (nodeMode === 'relationship') {
    if (relationships.length !== 2) {
      throw new ConnectDataError(`table.${tableName}.relationship.* requires exactly two mappings when node.mode=relationship`);
    }
    if (relationships.filter((mapping) => mapping.direction === 'outgoing').length !== 1 ||
      relationships.filter((mapping) => mapping.direction === 'incoming').length !== 1) {
      throw new ConnectDataError(`table.${tableName}.relationship.<fk>.direction requires one outgoing and one incoming mapping`);
    }
  }

  return Object.freeze({
    tableName,
    nodeMode,
    nodeLabels: Object.freeze(nodeLabels),
    nodeIdProperties: Object.freeze(nodeIdProperties),
    propertiesInclude,
    propertiesExclude,
    deleteDetach,
    relationships: Object.freeze(relationships),
    fkColumns: new Set(relationships.map((mapping) => mapping.fkColumn)),
  });
}

function parseRelationships(
  nodeMode: NodeMode,
  table: ReadonlyMap<string, string>,
  tableName: string,
): RelationshipMapping[] {
  const grouped = new Map<string, Map<string, string>>();
  for (const [key, value] of table) {
    if (!key.startsWith('relationship.')) continue;
    const withoutPrefix = key.slice('relationship.'.length);
    const separator = withoutPrefix.indexOf('.');
    if (separator < 1) continue;
    const fkColumn = withoutPrefix.slice(0, separator);
    const subKey = withoutPrefix.slice(separator + 1);
    let properties = grouped.get(fkColumn);
    if (properties === undefined) {
      properties = new Map();
      grouped.set(fkColumn, properties);
    }
    properties.set(subKey, value);
  }

  return [...grouped].map(([fkColumn, properties]) => {
    const prefix = `table.${tableName}.relationship.${fkColumn}`;
    const type = requiredNonBlank(properties.get('type'), `${prefix}.type`);
    const targetLabel = requiredNonBlank(properties.get('target.label'), `${prefix}.target.label`);
    const directionValue = properties.get('direction')?.trim().toLowerCase();
    if (directionValue === undefined || directionValue.length === 0) {
      if (nodeMode === 'relationship') {
        throw new ConnectDataError(`${prefix}.direction is required when node.mode=relationship`);
      }
    }
    if (directionValue !== undefined && directionValue !== '' && directionValue !== 'outgoing' && directionValue !== 'incoming') {
      throw new ConnectDataError(`${prefix}.direction must be outgoing or incoming`);
    }
    const targetNodeOp = readEnum(
      properties.get('target.node.op'), 'match', ['match', 'merge'], `${prefix}.target.node.op`,
    );
    return Object.freeze({
      fkColumn,
      type,
      direction: directionValue === 'incoming' ? 'incoming' : 'outgoing',
      targetLabel,
      targetId: properties.get('target.id') ?? fkColumn,
      targetNodeOp,
      properties: Object.freeze(readList(properties.get('properties'))),
    });
  });
}

function buildEvents(
  data: Struct,
  operation: CudOperation,
  mapping: TableMapping,
  outputMode: OutputMode,
  onMissingField: (problem: string, action: string) => void,
): CudEvent[] {
  return mapping.nodeMode === 'node'
    ? buildNodeEvents(data, operation, mapping, onMissingField)
    : buildRelationshipEvents(data, operation, mapping, outputMode, onMissingField);
}

function buildNodeEvents(
  data: Struct,
  operation: CudOperation,
  mapping: TableMapping,
  onMissingField: (problem: string, action: string) => void,
): CudEvent[] {
  const ids = extractIdProperties(data, mapping.nodeIdProperties);
  if (!keyUsable(ids, mapping, operation, onMissingField)) return [];

  const node: NodeEvent = operation === 'delete'
    ? { type: 'node', op: operation, labels: mapping.nodeLabels, ids, detach: mapping.deleteDetach }
    : {
      type: 'node', op: operation, labels: mapping.nodeLabels, ids,
      properties: extractProperties(data, mapping),
    };
  const events: CudEvent[] = [node];
  if (operation === 'delete') return events;

  for (const relationship of mapping.relationships) {
    const value = columnValue(data, relationship.fkColumn);
    if (!value.present) {
      if (!hasColumn(data, relationship.fkColumn)) {
        onMissingField(
          `Foreign key column '${relationship.fkColumn}' for relationship '${relationship.type}' on table '${mapping.tableName}' is absent from the record schema`,
          'skipping this relationship',
        );
      }
      continue;
    }
    const from: Endpoint = { labels: mapping.nodeLabels, ids, op: 'merge' };
    const to: Endpoint = { labels: [relationship.targetLabel], ids: { [relationship.targetId]: value.value }, op: relationship.targetNodeOp };
    const edge: RelationshipEvent = {
      type: 'relationship', op: operation, rel_type: relationship.type,
      from: relationship.direction === 'incoming' ? to : from,
      to: relationship.direction === 'incoming' ? from : to,
      properties: extractRelationshipProperties(data, relationship.properties),
    };
    events.push(edge);
  }
  return events;
}

function buildRelationshipEvents(
  data: Struct,
  operation: CudOperation,
  mapping: TableMapping,
  outputMode: OutputMode,
  onMissingField: (problem: string, action: string) => void,
): CudEvent[] {
  const fromMapping = mapping.relationships.find((item) => item.direction === 'outgoing')!;
  const toMapping = mapping.relationships.find((item) => item.direction === 'incoming')!;
  const fromFk = columnValue(data, fromMapping.fkColumn);
  const toFk = columnValue(data, toMapping.fkColumn);
  if (!fromFk.present || !toFk.present) {
    const missingColumn = !fromFk.present && !hasColumn(data, fromMapping.fkColumn)
      ? fromMapping.fkColumn
      : !toFk.present && !hasColumn(data, toMapping.fkColumn) ? toMapping.fkColumn : null;
    if (missingColumn !== null) {
      onMissingField(
        `Table '${mapping.tableName}' is mapped as a relationship, but its foreign key column '${missingColumn}' is absent from the record schema; cannot build the relationship endpoint`,
        'skipping record',
      );
    }
    return [];
  }

  const events: CudEvent[] = [];
  if (outputMode === 'array' && operation !== 'delete') {
    events.push(mergeEndpointNode(fromMapping, fromFk.value), mergeEndpointNode(toMapping, toFk.value));
  }
  const endpointOp = outputMode === 'array' ? 'match' : 'merge';
  const from: Endpoint = {
    labels: [fromMapping.targetLabel], ids: { [fromMapping.targetId]: fromFk.value }, op: endpointOp,
  };
  const to: Endpoint = {
    labels: [toMapping.targetLabel], ids: { [toMapping.targetId]: toFk.value }, op: endpointOp,
  };
  events.push({
    type: 'relationship', op: operation, rel_type: fromMapping.type, from, to,
    ...(operation === 'delete' ? {} : { properties: extractNonForeignKeyProperties(data, mapping.fkColumns, fromMapping.properties) }),
  });
  return events;
}

function mergeEndpointNode(mapping: RelationshipMapping, id: unknown): NodeEvent {
  return {
    type: 'node', op: 'merge', labels: [mapping.targetLabel],
    ids: { [mapping.targetId]: id }, properties: {},
  };
}

function keyUsable(
  ids: Readonly<Record<string, unknown>>,
  mapping: TableMapping,
  operation: CudOperation,
  onMissingField: (problem: string, action: string) => void,
): boolean {
  const expected = mapping.nodeIdProperties.length;
  const actual = Object.keys(ids).length;
  if (actual === expected) return true;
  if (actual === 0) {
    onMissingField(
      `Record for table '${mapping.tableName}' (op=${operation}) has none of the configured id properties ${formatList(mapping.nodeIdProperties)}`,
      'skipping record, because an unkeyed MERGE would collapse all rows into one node',
    );
    return false;
  }
  const problem = `Record for table '${mapping.tableName}' (op=${operation}) is missing some configured id properties; resolved key ${formatList(Object.keys(ids))} of ${formatList(mapping.nodeIdProperties)}`;
  if (operation === 'delete') {
    onMissingField(problem, 'emitting a partial-key delete, which may match more nodes than intended');
    return true;
  }
  onMissingField(problem, 'skipping record, because a partial-key MERGE would collapse distinct entities into one node');
  return false;
}

function extractIdProperties(data: Struct, names: readonly string[]): Record<string, unknown> {
  const ids: Record<string, unknown> = {};
  for (const name of names) {
    const value = columnValue(data, name);
    if (value.present) ids[name] = value.value;
  }
  return ids;
}

function extractProperties(data: Struct, mapping: TableMapping): Record<string, unknown> {
  const properties: Record<string, unknown> = {};
  for (const field of data.schema.fields) {
    if (mapping.nodeIdProperties.includes(field.name) || mapping.fkColumns.has(field.name) ||
      mapping.propertiesExclude.has(field.name) ||
      (mapping.propertiesInclude.size > 0 && !mapping.propertiesInclude.has(field.name))) continue;
    const value = columnValueFromField(data, field);
    if (value.present) properties[field.name] = value.value;
  }
  return properties;
}

function extractRelationshipProperties(data: Struct, names: readonly string[]): Record<string, unknown> {
  const properties: Record<string, unknown> = {};
  for (const name of names) {
    const value = columnValue(data, name);
    if (value.present) properties[name] = value.value;
  }
  return properties;
}

function extractNonForeignKeyProperties(
  data: Struct,
  fkColumns: ReadonlySet<string>,
  selected: readonly string[],
): Record<string, unknown> {
  const properties: Record<string, unknown> = {};
  for (const field of data.schema.fields) {
    if (fkColumns.has(field.name) || (selected.length > 0 && !selected.includes(field.name))) continue;
    const value = columnValueFromField(data, field);
    if (value.present) properties[field.name] = value.value;
  }
  return properties;
}

function columnValue(data: Struct, fieldName: string): { readonly present: boolean; readonly value?: unknown } {
  const field = data.schema.field(fieldName);
  return field === undefined ? { present: false } : columnValueFromField(data, field);
}

function columnValueFromField(data: Struct, field: SchemaField): { readonly present: boolean; readonly value?: unknown } {
  const value = data.get(field.name);
  return value === null ? { present: false } : { present: true, value: normalizeTemporal(value, field.schema) };
}

function hasColumn(data: Struct, name: string): boolean {
  return data.schema.field(name) !== undefined;
}

function normalizeTemporal(value: unknown, schema: Schema): unknown {
  const name = schema.name;
  if (name === undefined || value === null) return value;
  switch (name) {
    case 'io.debezium.time.Date':
      return localDateFromEpochDays(toBigInt(value));
    case 'org.apache.kafka.connect.data.Date':
      return value instanceof Date ? value.toISOString().slice(0, 10) : localDateFromEpochDays(toBigInt(value));
    case 'io.debezium.time.Time':
    case 'org.apache.kafka.connect.data.Time':
      return isoTime(toBigInt(value) * 1_000_000n);
    case 'io.debezium.time.MicroTime':
      return isoTime(toBigInt(value) * 1_000n);
    case 'io.debezium.time.NanoTime':
      return isoTime(toBigInt(value));
    case 'io.debezium.time.Timestamp':
    case 'org.apache.kafka.connect.data.Timestamp':
      return isoTimestamp(toBigInt(value) * 1_000_000n);
    case 'io.debezium.time.MicroTimestamp':
      return isoTimestamp(toBigInt(value) * 1_000n);
    case 'io.debezium.time.NanoTimestamp':
      return isoTimestamp(toBigInt(value));
    default:
      return value;
  }
}

function toBigInt(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (value instanceof Date && Number.isSafeInteger(value.getTime())) return BigInt(value.getTime());
  throw new ConnectDataError('Temporal Connect values must be an integer, bigint, or valid Date');
}

function localDateFromEpochDays(days: bigint): string {
  const millis = days * 86_400_000n;
  const date = new Date(Number(millis));
  if (!Number.isFinite(date.getTime())) throw new ConnectDataError('Temporal date value is outside the supported range');
  return date.toISOString().slice(0, 10);
}

function isoTime(nanoseconds: bigint): string {
  const negative = nanoseconds < 0n;
  let remaining = negative ? -nanoseconds : nanoseconds;
  const hours = remaining / 3_600_000_000_000n;
  remaining %= 3_600_000_000_000n;
  const minutes = remaining / 60_000_000_000n;
  remaining %= 60_000_000_000n;
  const seconds = remaining / 1_000_000_000n;
  const fraction = remaining % 1_000_000_000n;
  const suffix = fraction === 0n ? '' : `.${fraction.toString().padStart(9, '0').replace(/0+$/, '')}`;
  return `${negative ? '-' : ''}${hours.toString().padStart(2, '0')}:${minutes.toString().padStart(2, '0')}:${seconds.toString().padStart(2, '0')}${suffix}`;
}

function isoTimestamp(nanoseconds: bigint): string {
  const perSecond = 1_000_000_000n;
  let seconds = nanoseconds / perSecond;
  let remainder = nanoseconds % perSecond;
  if (remainder < 0n) {
    seconds -= 1n;
    remainder += perSecond;
  }
  const millis = seconds * 1_000n;
  const date = new Date(Number(millis));
  if (!Number.isFinite(date.getTime())) throw new ConnectDataError('Temporal timestamp is outside the supported range');
  const base = date.toISOString().slice(0, 19);
  const fractional = remainder === 0n ? '' : `.${remainder.toString().padStart(9, '0').replace(/0+$/, '')}`;
  return `${base}${fractional}Z`;
}

function readSourceTable(envelope: Struct): string | null {
  const source = envelope.get<unknown>(EnvelopeFieldName.SOURCE);
  if (!(source instanceof Struct) || source.schema.field('table') === undefined) return null;
  const table = source.get<unknown>('table');
  return typeof table === 'string' ? table : null;
}

function readList(value: string | undefined): string[] {
  if (value === undefined || value.trim().length === 0) return [];
  return value.split(',').map((item) => item.trim()).filter((item) => item.length > 0);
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

function requiredNonBlank(value: string | undefined, name: string): string {
  if (value === undefined || value.trim().length === 0) throw new ConnectDataError(`${name} is required`);
  return value;
}

function formatList(values: readonly string[]): string {
  return `[${values.join(', ')}]`;
}

function stringifyJson(value: unknown): string {
  const encoded = encodeJson(value);
  if (encoded === undefined) throw new ConnectDataError('CUD event could not be serialized as JSON');
  return encoded;
}

function serializeEvent(event: CudEvent): Record<string, unknown> {
  if (event.type === 'node') {
    return {
      type: event.type,
      op: event.op,
      labels: event.labels,
      ids: serializeProperties(event.ids),
      ...(event.properties === undefined ? {} : { properties: serializeProperties(event.properties) }),
      ...(event.detach === undefined ? {} : { detach: event.detach }),
    };
  }
  return {
    type: event.type,
    op: event.op,
    rel_type: event.rel_type,
    from: serializeEndpoint(event.from),
    to: serializeEndpoint(event.to),
    ...(event.properties === undefined ? {} : { properties: serializeProperties(event.properties) }),
  };
}

function serializeEndpoint(endpoint: Endpoint): Record<string, unknown> {
  return { labels: endpoint.labels, ids: serializeProperties(endpoint.ids), op: endpoint.op };
}

function serializeProperties(properties: Readonly<Record<string, unknown>>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(properties)
    .filter(([, value]) => value !== null && value !== undefined)
    .map(([key, value]) => [key, toCudValue(value)]));
}

function encodeJson(value: unknown): string | undefined {
  if (value === null) return 'null';
  if (typeof value === 'string' || typeof value === 'boolean') return JSON.stringify(value);
  if (typeof value === 'bigint') return value.toString();
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return 'null';
    return JSON.stringify(value);
  }
  if (value instanceof Uint8Array) return JSON.stringify(Buffer.from(value).toString('base64'));
  if (value instanceof Date) return JSON.stringify(value.toISOString());
  if (value instanceof Struct) return JSON.stringify(toCudValue(value));
  if (value instanceof Map) {
    const entries = [...value.entries()];
    if (entries.every(([key]) => typeof key === 'string')) {
      return encodeJson(Object.fromEntries(entries));
    }
    return encodeJson(entries);
  }
  if (Array.isArray(value)) {
    return `[${value.map((member) => encodeJson(member) ?? 'null').join(',')}]`;
  }
  if (typeof value === 'object') {
    const entries = Object.entries(value).filter(([, member]) => member !== undefined);
    return `{${entries.map(([key, member]) => `${JSON.stringify(key)}:${encodeJson(member) ?? 'null'}`).join(',')}}`;
  }
  return undefined;
}

function toCudValue(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Struct) {
    if (value.schema.name === 'io.debezium.data.VariableScaleDecimal') {
      return variableScaleDecimalToString(value);
    }
    const members: Record<string, unknown> = {};
    for (const field of value.schema.fields) {
      const member = value.get(field.name);
      if (member !== null) members[field.name] = toCudValue(member);
    }
    return stringifyJson(members);
  }
  if (value instanceof Map) {
    const members = [...value.entries()].map(([key, member]) => [toCudValue(key), toCudValue(member)]);
    return stringifyJson(members.every(([key]) => typeof key === 'string')
      ? Object.fromEntries(members as [string, unknown][])
      : members);
  }
  if (Array.isArray(value)) return value.map(toCudValue);
  if (typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, member]) => [key, toCudValue(member)]));
  }
  return value;
}

function variableScaleDecimalToString(value: Struct): string {
  const scaleValue = value.schema.field('scale') === undefined ? null : value.get('scale');
  const unscaledValue = value.schema.field('value') === undefined ? null : value.get('value');
  if (typeof scaleValue !== 'number' || !(unscaledValue instanceof Uint8Array)) {
    throw new ConnectDataError('VariableScaleDecimal requires integer scale and byte-array value fields');
  }
  const unscaled = bytesToBigInt(unscaledValue);
  const negative = unscaled < 0n;
  const digits = (negative ? -unscaled : unscaled).toString();
  if (scaleValue <= 0) return `${negative ? '-' : ''}${digits}${'0'.repeat(-scaleValue)}`;
  const padded = digits.padStart(scaleValue + 1, '0');
  return `${negative ? '-' : ''}${padded.slice(0, -scaleValue)}.${padded.slice(-scaleValue)}`;
}

function bytesToBigInt(bytes: Uint8Array): bigint {
  if (bytes.length === 0) return 0n;
  let value = 0n;
  for (const byte of bytes) value = (value << 8n) | BigInt(byte);
  if ((bytes[0]! & 0x80) !== 0) value -= 1n << BigInt(bytes.length * 8);
  return value;
}
