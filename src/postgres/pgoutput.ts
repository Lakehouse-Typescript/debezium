import { optionalDependency } from '../core/optional-dependency.js';
import type { PgoutputPlugin, Pgoutput } from 'pg-logical-replication';
import type { Client } from 'pg';
import { parse as parsePostgresArray } from 'postgres-array';
import {
  DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER,
  configurePgClientSession,
  type BinaryHandlingMode,
  type DecimalHandlingMode,
  type HstoreHandlingMode,
  type IntervalHandlingMode,
  type NormalizedPostgresConnectorOptions,
  type PgoutputOrigin,
  type PgoutputDataFormat,
} from './config.js';
import { normalizeLsn, quoteIdentifier, quoteReplicationLiteral } from './protocol.js';
import { temporalPrecision } from './type-modifiers.js';
import {
  postgresGeometryBinaryValue,
  postgresGeometryTextValue,
  postgresPostgisGeometryBinaryValue,
  postgresPostgisGeometryTextValue,
} from './geometry.js';
import { postgresLtreeBinaryValue } from './ltree.js';
import { postgresTsvectorBinaryValue } from './tsvector.js';
import { postgresTsqueryBinaryValue } from './tsquery.js';
import {
  postgresPgvectorBinaryValue,
  postgresPgvectorTextValue,
  type PgVectorKind,
} from './vector.js';
import type { PreciseDecimal } from '../core/types.js';

const optionalPgLogicalReplication = optionalDependency<typeof import('pg-logical-replication')>('pg-logical-replication');
const optionalPg = optionalDependency<typeof import('pg')>('pg');

const POSTGRES_EPOCH_UNIX_US = 946_684_800_000_000n;
const POSTGRES_EPOCH_DAYS = 10_957;
const INT64_MIN = -(1n << 63n);
const INT64_MAX = (1n << 63n) - 1n;
const POSTGRES_DATE_NEGATIVE_INFINITY = -2_147_472_691;
const POSTGRES_DATE_POSITIVE_INFINITY = 2_146_033_979;
// Debezium reports infinite timestamps as the pgjdbc sentinels in milliseconds and as the int64 limits in microseconds.
const POSTGRES_TIMESTAMP_NEGATIVE_INFINITY_MS = -9_223_372_036_832_400_000n;
const POSTGRES_TIMESTAMP_POSITIVE_INFINITY_MS = 9_223_372_036_825_200_000n;
const DECODERBUFS_TIMESTAMP_MIN_US = -211_813_488_000_000_000n;
const DECODERBUFS_TIMESTAMP_MAX_US = 9_223_371_331_200_000_000n;
const DECODERBUFS_DATE_POSITIVE_INFINITY = -2_147_472_692;
const DECODERBUFS_DATE_NEGATIVE_INFINITY = -2_147_472_691;
const MICROSECONDS_PER_DAY = 86_400_000_000n;
const MICROSECONDS_PER_MONTH = 2_629_800_000_000n;
const RANGE_SUBTYPE_TYPE_OIDS = new Map<number, number>([
  [3904, 23],
  [3906, 1700],
  [3908, 1114],
  [3910, 1184],
  [3912, 1082],
  [3926, 20],
]);
const MULTIRANGE_RANGE_TYPE_OIDS = new Map<number, number>([
  [4451, 3904],
  [4532, 3906],
  [4533, 3908],
  [4534, 3910],
  [4535, 3912],
  [4536, 3926],
]);
const unchangedToastColumns = new WeakMap<Record<string, unknown>, ReadonlySet<string>>();
const textParsersByRelation = new WeakMap<
  Pgoutput.MessageRelation,
  ReadonlyMap<string, (value: string) => unknown>
>();
const rawTextValue = (value: string): string => value;
const ARRAY_ELEMENT_TYPE_OIDS = new Map<number, number>([
  [22, 21],
  [30, 26],
  [199, 114],
  [143, 142],
  [271, 5069],
  [2949, 2970],
  [3643, 3614],
  [3645, 3615],
  [2201, 1790],
  [651, 650],
  [629, 628],
  [775, 774],
  [719, 718],
  [791, 790],
  [3905, 3904],
  [3907, 3906],
  [3909, 3908],
  [3911, 3910],
  [3913, 3912],
  [3927, 3926],
  [6150, 4451],
  [6151, 4532],
  [6152, 4533],
  [6153, 4534],
  [6155, 4535],
  [6157, 4536],
  [1000, 16],
  [1001, 17],
  [1002, 18],
  [1003, 19],
  [1005, 21],
  [1006, 22],
  [1007, 23],
  [1008, 24],
  [1009, 25],
  [1010, 27],
  [1011, 28],
  [1012, 29],
  [1013, 30],
  [1014, 1042],
  [1015, 1043],
  [1016, 20],
  [1017, 600],
  [1018, 601],
  [1019, 602],
  [1020, 603],
  [1021, 700],
  [1022, 701],
  [1027, 604],
  [1028, 26],
  [1034, 1033],
  [1040, 829],
  [1041, 869],
  [1115, 1114],
  [1182, 1082],
  [1183, 1083],
  [1185, 1184],
  [1187, 1186],
  [1231, 1700],
  [1270, 1266],
  [1561, 1560],
  [1563, 1562],
  [2951, 2950],
  [3221, 3220],
  [3807, 3802],
  [4073, 4072],
  [5039, 5038],
]);

export const POSTGRES_ARRAY_TYPE_OIDS = [...ARRAY_ELEMENT_TYPE_OIDS.keys()];

export interface PostgresTypeMappings {
  readonly arrayElementTypeOids: ReadonlyMap<number, number>;
  readonly typeNames?: ReadonlyMap<number, string>;
  readonly domainBaseTypeOids: ReadonlyMap<number, number>;
  readonly domainTypeModifiers: ReadonlyMap<number, number>;
  readonly typeDelimiters: ReadonlyMap<number, string>;
  readonly hstoreTypeOids: ReadonlySet<number>;
  readonly citextTypeOids: ReadonlySet<number>;
  readonly ltreeTypeOids: ReadonlySet<number>;
  readonly pgVectorTypeOids: ReadonlyMap<number, PgVectorKind>;
  readonly postgisTypeOids: ReadonlyMap<number, 'geometry' | 'geography'>;
  readonly rangeSubtypeTypeOids: ReadonlyMap<number, number>;
  readonly multirangeRangeTypeOids: ReadonlyMap<number, number>;
  readonly enumTypeOids?: ReadonlySet<number>;
  readonly enumLabels?: ReadonlyMap<number, readonly string[]>;
  readonly lcMonetary?: string;
  readonly moneyScale?: number;
}

export interface ParsedPostgresStreamParams {
  readonly options: readonly (readonly [string, string])[];
  readonly invalid: readonly string[];
}

export function parsePostgresStreamParams(value: string): ParsedPostgresStreamParams {
  const options = new Map<string, string>();
  const invalid: string[] = [];
  const entries = value.split(';');
  while (entries.at(-1) === '') entries.pop();
  for (const entry of entries) {
    const parts = entry.split('=');
    if (parts.length !== 2) {
      invalid.push(entry);
      continue;
    }
    options.set(parts[0]!, parts[1]!);
  }
  return { options: [...options.entries()], invalid };
}

export const EMPTY_POSTGRES_TYPE_MAPPINGS: PostgresTypeMappings = {
  arrayElementTypeOids: new Map(),
  domainBaseTypeOids: new Map(),
  domainTypeModifiers: new Map(),
  typeDelimiters: new Map(),
  hstoreTypeOids: new Set(),
  citextTypeOids: new Set(),
  ltreeTypeOids: new Set(),
  pgVectorTypeOids: new Map(),
  postgisTypeOids: new Map(),
  rangeSubtypeTypeOids: new Map(),
  multirangeRangeTypeOids: new Map(),
  enumTypeOids: new Set(),
};

export function createDebeziumPgoutputPlugin(
  options: Pgoutput.Options,
  unavailableValuePlaceholder?: string,
  onParseError?: (error: unknown) => void,
  hstoreHandlingMode?: HstoreHandlingMode,
  binaryHandlingMode?: BinaryHandlingMode,
  intervalHandlingMode?: IntervalHandlingMode,
  decimalHandlingMode?: DecimalHandlingMode,
  moneyFractionDigits?: number,
  pgoutputDataFormat?: PgoutputDataFormat,
  pgoutputOrigin?: PgoutputOrigin,
  includeMessagesOption?: boolean,
  slotStreamParams?: string,
): PgoutputPlugin & { reparseBinaryValues(message: Pgoutput.Message, mappings: PostgresTypeMappings): void } {
  class DebeziumPgoutputPlugin extends optionalPgLogicalReplication.PgoutputPlugin {
    private readonly unavailableValuePlaceholder: string | Buffer;
    private readonly onParseError: ((error: unknown) => void) | undefined;
    private readonly hstoreHandlingMode: HstoreHandlingMode;
    private readonly binaryHandlingMode: BinaryHandlingMode;
    private readonly intervalHandlingMode: IntervalHandlingMode;
    private readonly decimalHandlingMode: DecimalHandlingMode;
    private readonly moneyFractionDigits: number;
    private readonly pgoutputDataFormat: PgoutputDataFormat;
    private readonly pgoutputOrigin: PgoutputOrigin;
    private readonly includeMessagesOption: boolean;
    private readonly slotStreamParams: string;

    constructor(
      options: Pgoutput.Options,
      unavailableValuePlaceholder: string = DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER,
      onParseError?: (error: unknown) => void,
      hstoreHandlingMode: HstoreHandlingMode = 'json',
      binaryHandlingMode: BinaryHandlingMode = 'bytes',
      intervalHandlingMode: IntervalHandlingMode = 'numeric',
      decimalHandlingMode: DecimalHandlingMode = 'precise',
      moneyFractionDigits: number = 2,
      pgoutputDataFormat: PgoutputDataFormat = 'text',
      pgoutputOrigin: PgoutputOrigin = 'any',
      includeMessagesOption: boolean = true,
      slotStreamParams: string = '',
    ) {
      super({
        ...options,
        publicationNames: options.publicationNames.map(quoteIdentifier),
      });
      this.onParseError = onParseError;
      this.hstoreHandlingMode = hstoreHandlingMode;
      this.binaryHandlingMode = binaryHandlingMode;
      this.intervalHandlingMode = intervalHandlingMode;
      this.decimalHandlingMode = decimalHandlingMode;
      this.moneyFractionDigits = moneyFractionDigits;
      this.pgoutputDataFormat = pgoutputDataFormat;
      this.pgoutputOrigin = pgoutputOrigin;
      this.includeMessagesOption = includeMessagesOption;
      this.slotStreamParams = slotStreamParams;
      this.unavailableValuePlaceholder = unavailableValuePlaceholder.startsWith('hex:')
        ? Buffer.from(unavailableValuePlaceholder.slice(4), 'hex')
        : unavailableValuePlaceholder;
    }

    override async start(client: Client, slotName: string, lastLsn: string): Promise<any> {
      await configurePgClientSession(client);
      const options = [
        `proto_version '${this.options.protoVersion}'`,
        `publication_names ${quoteReplicationLiteral(this.options.publicationNames.join(','))}`,
        ...(this.includeMessagesOption ? [`messages '${this.options.messages ?? false}'`] : []),
        ...(this.pgoutputDataFormat === 'binary' ? ["binary 'true'"] : []),
        ...(this.pgoutputOrigin === 'none' ? ["origin 'none'"] : []),
        ...parsePostgresStreamParams(this.slotStreamParams).options.map(
          ([name, value]) => `${quoteIdentifier(name)} ${quoteReplicationLiteral(value)}`,
        ),
      ];
      const sql = `START_REPLICATION SLOT ${quoteIdentifier(slotName)} LOGICAL ${lastLsn} (${options.join(', ')})`;
      return await client.query(sql);
    }

    override parse(buffer: Buffer): Pgoutput.Message {
      try {
        return this.parseMessage(buffer);
      } catch (error) {
        if (this.onParseError === undefined) throw error;
        this.onParseError(error);
        return { tag: 'type', typeOid: 0, typeSchema: '', typeName: '' };
      }
    }

    reparseBinaryValues(message: Pgoutput.Message, mappings: PostgresTypeMappings): void {
      if (this.pgoutputDataFormat !== 'binary') return;
      convertBinaryValues(
        message,
        mappings,
        this.hstoreHandlingMode,
        this.binaryHandlingMode,
        this.intervalHandlingMode,
        this.decimalHandlingMode,
        this.moneyFractionDigits,
      );
    }

    private parseMessage(buffer: Buffer): Pgoutput.Message {
      const message = super.parse(buffer);
      if (message.tag === 'relation') {
        for (const column of message.columns) column.parser = rawTextValue;
      } else {
        if (message.tag === 'begin') message.xid >>>= 0;
        if (message.tag === 'update') {
          fillUnavailableToastValues(message, this.unavailableValuePlaceholder);
        }
      }
      return message;
    }
  }
  return new DebeziumPgoutputPlugin(
    options, unavailableValuePlaceholder, onParseError, hstoreHandlingMode, binaryHandlingMode,
    intervalHandlingMode, decimalHandlingMode, moneyFractionDigits, pgoutputDataFormat, pgoutputOrigin,
    includeMessagesOption, slotStreamParams,
  );
}

function fillUnavailableToastValues(
  message: Pgoutput.MessageUpdate,
  placeholder: string | Buffer,
): void {
  for (const tuple of [message.old, message.new]) {
    if (tuple === null) continue;
    const unchangedColumns = new Set<string>();
    for (const column of message.relation.columns) {
      if (Object.hasOwn(tuple, column.name) && tuple[column.name] === undefined) {
        // The old row or key, when PostgreSQL sends one, still has the value that did not change.
        const previous: unknown = tuple === message.new
          ? message.old?.[column.name] ?? message.key?.[column.name]
          : undefined;
        if (previous !== undefined && previous !== null) {
          tuple[column.name] = previous;
          continue;
        }
        tuple[column.name] = placeholder;
        unchangedColumns.add(column.name);
      }
    }
    if (unchangedColumns.size > 0) unchangedToastColumns.set(tuple, unchangedColumns);
  }
}

export function isUnchangedToastColumn(row: Record<string, unknown>, column: string): boolean {
  return unchangedToastColumns.get(row)?.has(column) ?? false;
}

/** Carries the unchanged-TOAST marks over to a copy of the row, such as one with filtered columns. */
export function copyUnchangedToastColumns(source: Record<string, unknown>, target: Record<string, unknown>): void {
  const columns = unchangedToastColumns.get(source);
  if (columns !== undefined) unchangedToastColumns.set(target, columns);
}

export function markUnchangedToastColumns(
  row: Record<string, unknown>,
  columns: readonly string[],
): void {
  if (columns.length > 0) unchangedToastColumns.set(row, new Set(columns));
  else unchangedToastColumns.delete(row);
}

export function parseDecoderbufsTemporalValue(
  typeOid: number,
  typeMod: number,
  source: number | bigint,
): unknown {
  const value = typeof source === 'bigint' ? source : BigInt(Math.trunc(source));
  switch (typeOid) {
    case 1082: {
      const days = Number(value);
      if (days === DECODERBUFS_DATE_POSITIVE_INFINITY) return POSTGRES_DATE_POSITIVE_INFINITY;
      if (days === DECODERBUFS_DATE_NEGATIVE_INFINITY) return POSTGRES_DATE_NEGATIVE_INFINITY;
      return days;
    }
    case 1083:
      return timeValue(value, temporalPrecision(typeMod));
    case 1114:
      if (value >= DECODERBUFS_TIMESTAMP_MAX_US) return timestampInfinityValue(true, temporalPrecision(typeMod));
      if (value < DECODERBUFS_TIMESTAMP_MIN_US) return timestampInfinityValue(false, temporalPrecision(typeMod));
      return timestampValue(value, temporalPrecision(typeMod));
    case 1184:
      if (value >= DECODERBUFS_TIMESTAMP_MAX_US) {
        return timestampInfinityValue(true, temporalPrecision(typeMod));
      }
      if (value < DECODERBUFS_TIMESTAMP_MIN_US) {
        return timestampInfinityValue(false, temporalPrecision(typeMod));
      }
      return timestampWithTimeZoneMicroseconds(value, temporalPrecision(typeMod));
    case 1266:
      return value === MICROSECONDS_PER_DAY
        ? '24:00:00Z'
        : formatTimeWithTimeZoneMicroseconds(value, temporalPrecision(typeMod));
    default:
      return undefined;
  }
}

export function parseDecoderbufsMoneyValue(
  source: bigint,
  mappings: PostgresTypeMappings,
  decimalHandlingMode: DecimalHandlingMode,
  moneyFractionDigits: number,
): unknown {
  const scale = mappings.moneyScale ?? 2;
  return moneyValue(scaledIntegerText(source, scale), { ...mappings, moneyScale: scale }, decimalHandlingMode, moneyFractionDigits);
}

export function parsePostgresTextValue(
  typeOid: number,
  typeMod: number,
  value: string,
  fallback: (value: string) => unknown,
  mappings: PostgresTypeMappings = EMPTY_POSTGRES_TYPE_MAPPINGS,
  hstoreHandlingMode: HstoreHandlingMode = 'json',
  binaryHandlingMode: BinaryHandlingMode = 'bytes',
  intervalHandlingMode: IntervalHandlingMode = 'numeric',
  decimalHandlingMode: DecimalHandlingMode = 'precise',
  moneyFractionDigits: number = 2,
): unknown {
  const parser = textParser(
    typeOid,
    typeMod,
    fallback,
    mappings,
    hstoreHandlingMode,
    binaryHandlingMode,
    intervalHandlingMode,
    decimalHandlingMode,
    moneyFractionDigits,
  );
  return parser === null ? fallback(value) : parser(value);
}

/** Resolves the text parser of a column once, so reading many rows does not repeat the type lookup. */
export function createPostgresTextParser(
  typeOid: number,
  typeMod: number,
  mappings: PostgresTypeMappings,
  options: Pick<
    NormalizedPostgresConnectorOptions,
    'hstoreHandlingMode' | 'binaryHandlingMode' | 'intervalHandlingMode' | 'decimalHandlingMode' | 'moneyFractionDigits'
  >,
): (value: string) => unknown {
  const fallback = optionalPg.types.getTypeParser(typeOid, 'text');
  return textParser(
    typeOid,
    typeMod,
    fallback,
    mappings,
    options.hstoreHandlingMode,
    options.binaryHandlingMode,
    options.intervalHandlingMode,
    options.decimalHandlingMode,
    options.moneyFractionDigits,
  ) ?? fallback;
}

export function configureRelationTextParsers(
  relation: Pgoutput.MessageRelation,
  mappings: PostgresTypeMappings,
  hstoreHandlingMode: HstoreHandlingMode = 'json',
  binaryHandlingMode: BinaryHandlingMode = 'bytes',
  intervalHandlingMode: IntervalHandlingMode = 'numeric',
  decimalHandlingMode: DecimalHandlingMode = 'precise',
  moneyFractionDigits: number = 2,
): void {
  const parsers = new Map<string, (value: string) => unknown>();
  for (const column of relation.columns) {
    const fallback = optionalPg.types.getTypeParser(column.typeOid, 'text');
    parsers.set(column.name, textParser(
      column.typeOid,
      column.typeMod,
      fallback,
      mappings,
      hstoreHandlingMode,
      binaryHandlingMode,
      intervalHandlingMode,
      decimalHandlingMode,
      moneyFractionDigits,
    ) ?? fallback);
  }
  textParsersByRelation.set(relation, parsers);
}

export function parsePostgresTextValues(
  message: Pgoutput.Message,
): void {
  switch (message.tag) {
    case 'insert':
      parseTupleTextValues(message.relation, message.new);
      return;
    case 'update':
      for (const tuple of [message.key, message.old, message.new]) {
        parseTupleTextValues(message.relation, tuple);
      }
      return;
    case 'delete':
      for (const tuple of [message.key, message.old]) {
        parseTupleTextValues(message.relation, tuple);
      }
      return;
    default:
      return;
  }
}

function parseTupleTextValues(
  relation: Pgoutput.MessageRelation,
  tuple: Record<string, unknown> | null,
): void {
  if (tuple === null) return;
  const unchangedColumns = unchangedToastColumns.get(tuple);
  const parsers = textParsersByRelation.get(relation);
  for (const column of relation.columns) {
    const value = tuple[column.name];
    if (typeof value === 'string' && !unchangedColumns?.has(column.name)) {
      const parser = parsers?.get(column.name) ?? optionalPg.types.getTypeParser(column.typeOid, 'text');
      tuple[column.name] = parser(value);
    }
  }
}

function textParser(
  typeOid: number,
  typeMod: number,
  fallback: (value: string) => unknown,
  mappings: PostgresTypeMappings = EMPTY_POSTGRES_TYPE_MAPPINGS,
  hstoreHandlingMode: HstoreHandlingMode = 'json',
  binaryHandlingMode: BinaryHandlingMode = 'bytes',
  intervalHandlingMode: IntervalHandlingMode = 'numeric',
  decimalHandlingMode: DecimalHandlingMode = 'precise',
  moneyFractionDigits: number = 2,
): ((value: string) => unknown) | null {
  const domainBaseTypeOid = mappings.domainBaseTypeOids.get(typeOid);
  if (domainBaseTypeOid !== undefined) {
    const domainTypeMod = mappings.domainTypeModifiers.get(typeOid);
    const baseFallback = optionalPg.types.getTypeParser(domainBaseTypeOid, 'text');
    return textParser(
      domainBaseTypeOid,
      domainTypeMod !== undefined && domainTypeMod >= 0 ? domainTypeMod : typeMod,
      baseFallback,
      mappings,
      hstoreHandlingMode,
      binaryHandlingMode,
      intervalHandlingMode,
      decimalHandlingMode,
      moneyFractionDigits,
    ) ?? baseFallback;
  }

  if (mappings.hstoreTypeOids.has(typeOid)) {
    if (hstoreHandlingMode === 'raw') return null;
    return (value) => {
      const parsed = parseHstoreTextValue(value);
      return hstoreHandlingMode === 'json' ? JSON.stringify(parsed) : parsed;
    };
  }
  if (mappings.ltreeTypeOids.has(typeOid)) return (value) => value;
  const vectorKind = mappings.pgVectorTypeOids.get(typeOid);
  if (vectorKind !== undefined) {
    return (value) => postgresPgvectorTextValue(vectorKind, value) ?? value;
  }
  if (mappings.postgisTypeOids.has(typeOid)) {
    return (value) => postgresPostgisGeometryTextValue(value) ?? value;
  }
  if (typeOid === 22 || typeOid === 30) {
    return (value) => postgresVectorTextValue(typeOid, value) ?? value;
  }

  const elementTypeOid = mappings.arrayElementTypeOids.get(typeOid) ?? ARRAY_ELEMENT_TYPE_OIDS.get(typeOid);
  if (elementTypeOid !== undefined) {
    const elementFallback = optionalPg.types.getTypeParser(elementTypeOid, 'text');
    const delimiter = mappings.typeDelimiters.get(elementTypeOid) ?? ',';
    return (value) => parsePostgresArrayValue(
      value,
      delimiter,
      (element) => parsePostgresTextValue(
        elementTypeOid,
        typeMod,
        element,
        elementFallback,
        mappings,
        hstoreHandlingMode,
        binaryHandlingMode,
        intervalHandlingMode,
        decimalHandlingMode,
        moneyFractionDigits,
      ),
    );
  }

  switch (typeOid) {
    case 17:
      return (value) => representPostgresBinaryValue(
        typeOid,
        fallback(value),
        mappings,
        binaryHandlingMode,
      );
    case 27:
      return (value) => postgresTidTextValue(value) ?? value;
    case 28:
    case 29:
      return (value) => postgresUnsignedIntegerTextValue(value, 0xffff_ffffn) ?? value;
    case 20:
      return (value) => {
        try {
          return BigInt(value);
        } catch {
          return value;
        }
      };
    case 5069:
      return (value) => postgresUnsignedBigintTextValue(value) ?? value;
    case 3220:
      return normalizePostgresLsn;
    case 1700:
      return (value) => decimalValue(value, decimalHandlingMode, numericScale(typeMod));
    case 790:
      return (value) => moneyTextValue(value, mappings, decimalHandlingMode, moneyFractionDigits);
    case 1082:
      return dateToEpochDays;
    case 1083:
      return (value) => {
        try {
          return timeValue(parseTimeMicroseconds(value), temporalPrecision(typeMod));
        } catch {
          return value;
        }
      };
    case 1186:
      return (value) => intervalHandlingMode === 'string'
        ? intervalTextStringValue(value, fallback)
        : intervalTextValue(value, fallback);
    case 1114:
      return (value) => {
        if (value === 'infinity') return timestampInfinityValue(true, temporalPrecision(typeMod));
        if (value === '-infinity') return timestampInfinityValue(false, temporalPrecision(typeMod));
        try {
          return timestampValue(parseTimestampMicroseconds(value), temporalPrecision(typeMod));
        } catch {
          return value;
        }
      };
    case 1266:
      return (value) => timeWithTimeZoneTextValue(value, temporalPrecision(typeMod)) ?? value;
    case 700:
    case 701:
      return (value) => value === 'NaN' || value === 'Infinity' || value === '-Infinity'
        ? Number(value)
        : fallback(value);
    case 1184:
      return (value) => value === 'infinity' || value === '-infinity'
        ? value
        : timestampWithTimeZoneTextValue(value, temporalPrecision(typeMod)) ?? value;
    case 1560:
    case 1562:
      return (value) => bitTextValue(typeOid, typeMod, value);
    case 600:
    case 601:
    case 602:
    case 603:
    case 604:
    case 628:
    case 718:
      return (value) => postgresGeometryTextValue(typeOid, value) ?? value;
    case 114:
    case 194:
    case 3614:
    case 3615:
    case 3802:
      return (value) => value;
    default:
      return null;
  }
}

export function representPostgresBinaryValue(
  typeOid: number,
  value: unknown,
  mappings: PostgresTypeMappings,
  binaryHandlingMode: BinaryHandlingMode,
): unknown {
  if (binaryHandlingMode === 'bytes') return value;
  const domainBaseTypeOid = mappings.domainBaseTypeOids.get(typeOid);
  if (domainBaseTypeOid !== undefined) {
    return representPostgresBinaryValue(domainBaseTypeOid, value, mappings, binaryHandlingMode);
  }
  const elementTypeOid = mappings.arrayElementTypeOids.get(typeOid) ?? ARRAY_ELEMENT_TYPE_OIDS.get(typeOid);
  if (elementTypeOid !== undefined && Array.isArray(value)) {
    const representElements = (elements: readonly unknown[]): unknown[] => elements.map((element) =>
      Array.isArray(element) ? representElements(element) :
        representPostgresBinaryValue(elementTypeOid, element, mappings, binaryHandlingMode));
    return representElements(value);
  }
  if (typeOid !== 17 || !(value instanceof Uint8Array)) return value;
  const bytes = Buffer.from(value);
  switch (binaryHandlingMode) {
    case 'base64':
      return bytes.toString('base64');
    case 'base64-url-safe':
      return bytes.toString('base64url');
    case 'hex':
      return bytes.toString('hex');
  }
}

function parseHstoreTextValue(source: string): Record<string, string | null> {
  const result = Object.create(null) as Record<string, string | null>;
  let position = skipHstoreWhitespace(source, 0);
  while (position < source.length) {
    const key = parseHstoreToken(source, position, false);
    position = key.position;
    position = skipHstoreWhitespace(source, position);
    if (source.slice(position, position + 2) !== '=>') throw new Error('Invalid PostgreSQL hstore value');
    position += 2;
    position = skipHstoreWhitespace(source, position);
    const value = parseHstoreToken(source, position, true);
    position = value.position;
    result[key.value] = !value.quoted && value.value.toLowerCase() === 'null' ? null : value.value;
    position = skipHstoreWhitespace(source, position);
    if (position === source.length) break;
    if (source[position] !== ',') throw new Error('Invalid PostgreSQL hstore value');
    position++;
    position = skipHstoreWhitespace(source, position);
    if (position === source.length) throw new Error('Invalid PostgreSQL hstore value');
  }
  return result;
}

function postgresBinaryHstoreValue(value: Buffer, mode: HstoreHandlingMode): unknown | null {
  if (value.length < 4) return null;
  const pairCount = value.readInt32BE(0);
  if (pairCount < 0 || pairCount > Math.floor((value.length - 4) / 8)) return null;

  const entries: { readonly key: string; readonly value: string | null }[] = [];
  const result = Object.create(null) as Record<string, string | null>;
  let position = 4;
  for (let index = 0; index < pairCount; index++) {
    if (position + 4 > value.length) return null;
    const keyLength = value.readInt32BE(position);
    position += 4;
    if (keyLength < 0 || position + keyLength + 4 > value.length) return null;
    const key = value.toString('utf8', position, position + keyLength);
    position += keyLength;

    const valueLength = value.readInt32BE(position);
    position += 4;
    let entryValue: string | null;
    if (valueLength === -1) {
      entryValue = null;
    } else {
      if (valueLength < 0 || position + valueLength > value.length) return null;
      entryValue = value.toString('utf8', position, position + valueLength);
      position += valueLength;
    }
    entries.push({ key, value: entryValue });
    result[key] = entryValue;
  }
  if (position !== value.length) return null;
  if (mode === 'map') return result;
  if (mode === 'json') return JSON.stringify(result);
  return entries.map(({ key, value: entryValue }) =>
    hstoreQuotedToken(key) + '=>' + (entryValue === null ? 'NULL' : hstoreQuotedToken(entryValue))).join(', ');
}

function hstoreQuotedToken(value: string): string {
  let escaped = '';
  for (const character of value) {
    if (character === '"' || character === '\\') escaped += '\\';
    escaped += character;
  }
  return '"' + escaped + '"';
}

interface HstoreToken {
  readonly value: string;
  readonly position: number;
  readonly quoted: boolean;
}

function parseHstoreToken(source: string, start: number, ignoreEquals: boolean): HstoreToken {
  if (source[start] === '"') {
    const characters: string[] = [];
    let position = start + 1;
    while (position < source.length) {
      const character = source[position++];
      if (character === '"') return { value: characters.join(''), position, quoted: true };
      if (character === '\\') {
        if (position >= source.length) throw new Error('Invalid PostgreSQL hstore value');
        characters.push(source[position++]!);
      } else {
        characters.push(character!);
      }
    }
    throw new Error('Invalid PostgreSQL hstore value');
  }

  const characters: string[] = [];
  let position = start;
  while (position < source.length) {
    const character = source[position]!;
    if (/\s/.test(character) || character === ',' || (!ignoreEquals && character === '=')) break;
    if (character === '\\') {
      position++;
      if (position >= source.length) throw new Error('Invalid PostgreSQL hstore value');
      characters.push(source[position++]!);
    } else {
      characters.push(character);
      position++;
    }
  }
  if (characters.length === 0) throw new Error('Invalid PostgreSQL hstore value');
  return { value: characters.join(''), position, quoted: false };
}

function skipHstoreWhitespace(
  source: string,
  start: number,
): number {
  let position = start;
  while (position < source.length && /\s/.test(source[position]!)) position++;
  return position;
}

function parsePostgresArrayValue(
  source: string,
  delimiter: string,
  transform: (value: string) => unknown,
): unknown[] {
  return delimiter === ','
    ? parsePostgresArray(source, transform)
    : new DelimitedPostgresArrayParser(source, delimiter, transform).parse();
}

function postgresVectorTextValue(typeOid: 22 | 30, source: string): number[] | null {
  const value = source.trim();
  if (value.length === 0) return [];
  const values: number[] = [];
  for (const element of value.split(/\s+/)) {
    if (typeOid === 22) {
      if (!/^[+-]?\d+$/.test(element)) return null;
      const parsed = Number(element);
      if (!Number.isInteger(parsed) || parsed < -0x8000 || parsed > 0x7fff) return null;
      values.push(parsed);
    } else {
      if (!/^\d+$/.test(element)) return null;
      const parsed = Number(element);
      if (!Number.isSafeInteger(parsed) || parsed > 0xffff_ffff) return null;
      values.push(parsed);
    }
  }
  return values;
}

class DelimitedPostgresArrayParser {
  private position = 0;

  constructor(
    private readonly source: string,
    private readonly delimiter: string,
    private readonly transform: (value: string) => unknown,
  ) {}

  parse(): unknown[] {
    this.consumeDimensions();
    const values = this.parseArray();
    if (this.position !== this.source.length) throw new Error('Invalid PostgreSQL array value');
    return values;
  }

  private parseArray(): unknown[] {
    if (this.source[this.position] !== '{') throw new Error('Invalid PostgreSQL array value');
    this.position++;
    const values: unknown[] = [];
    if (this.source[this.position] === '}') {
      this.position++;
      return values;
    }

    while (this.position < this.source.length) {
      values.push(this.source[this.position] === '{' ? this.parseArray() : this.parseElement());
      const separator = this.source[this.position++];
      if (separator === '}') return values;
      if (separator !== this.delimiter) throw new Error('Invalid PostgreSQL array value');
    }
    throw new Error('Invalid PostgreSQL array value');
  }

  private parseElement(): unknown {
    if (this.source[this.position] === '"') return this.parseQuotedElement();
    const characters: string[] = [];
    while (this.position < this.source.length) {
      const character = this.source[this.position++];
      if (character === this.delimiter || character === '}') {
        this.position--;
        break;
      }
      if (character === '\\') {
        if (this.position >= this.source.length) throw new Error('Invalid PostgreSQL array value');
        characters.push(this.source[this.position++]!);
      } else {
        if (character === '{' || character === '"') throw new Error('Invalid PostgreSQL array value');
        characters.push(character!);
      }
    }
    if (characters.length === 0) throw new Error('Invalid PostgreSQL array value');
    const value = characters.join('');
    return value === 'NULL' ? null : this.transform(value);
  }

  private parseQuotedElement(): unknown {
    this.position++;
    const characters: string[] = [];
    while (this.position < this.source.length) {
      const character = this.source[this.position++]!;
      if (character === '"') return this.transform(characters.join(''));
      if (character === '\\') {
        if (this.position >= this.source.length) throw new Error('Invalid PostgreSQL array value');
        characters.push(this.source[this.position++]!);
      } else {
        characters.push(character);
      }
    }
    throw new Error('Invalid PostgreSQL array value');
  }

  private consumeDimensions(): void {
    if (this.source[0] !== '[') return;
    const assignment = this.source.indexOf('=');
    if (assignment < 0) throw new Error('Invalid PostgreSQL array dimensions');
    this.position = assignment + 1;
  }
}

function convertBinaryValues(
  message: Pgoutput.Message,
  mappings: PostgresTypeMappings,
  hstoreHandlingMode: HstoreHandlingMode,
  binaryHandlingMode: BinaryHandlingMode,
  intervalHandlingMode: IntervalHandlingMode,
  decimalHandlingMode: DecimalHandlingMode,
  moneyFractionDigits: number,
): void {
  switch (message.tag) {
    case 'insert':
      convertBinaryTuple(
        message.relation,
        message.new,
        mappings,
        hstoreHandlingMode,
        binaryHandlingMode,
        intervalHandlingMode,
        decimalHandlingMode,
        moneyFractionDigits,
      );
      return;
    case 'update':
      convertBinaryTuple(
        message.relation,
        message.key,
        mappings,
        hstoreHandlingMode,
        binaryHandlingMode,
        intervalHandlingMode,
        decimalHandlingMode,
        moneyFractionDigits,
      );
      convertBinaryTuple(
        message.relation,
        message.old,
        mappings,
        hstoreHandlingMode,
        binaryHandlingMode,
        intervalHandlingMode,
        decimalHandlingMode,
        moneyFractionDigits,
      );
      convertBinaryTuple(
        message.relation,
        message.new,
        mappings,
        hstoreHandlingMode,
        binaryHandlingMode,
        intervalHandlingMode,
        decimalHandlingMode,
        moneyFractionDigits,
      );
      return;
    case 'delete':
      convertBinaryTuple(
        message.relation,
        message.key,
        mappings,
        hstoreHandlingMode,
        binaryHandlingMode,
        intervalHandlingMode,
        decimalHandlingMode,
        moneyFractionDigits,
      );
      convertBinaryTuple(
        message.relation,
        message.old,
        mappings,
        hstoreHandlingMode,
        binaryHandlingMode,
        intervalHandlingMode,
        decimalHandlingMode,
        moneyFractionDigits,
      );
      return;
    default:
      return;
  }
}

function convertBinaryTuple(
  relation: Pgoutput.MessageRelation,
  tuple: Record<string, unknown> | null,
  mappings: PostgresTypeMappings,
  hstoreHandlingMode: HstoreHandlingMode,
  binaryHandlingMode: BinaryHandlingMode,
  intervalHandlingMode: IntervalHandlingMode,
  decimalHandlingMode: DecimalHandlingMode,
  moneyFractionDigits: number,
): void {
  if (tuple === null) return;
  for (const column of relation.columns) {
    if (isUnchangedToastColumn(tuple, column.name)) continue;
    const value = tuple[column.name];
    if (!Buffer.isBuffer(value)) continue;
    tuple[column.name] = representPostgresBinaryValue(
      column.typeOid,
      binaryValue(
        column.typeOid,
        column.typeMod,
        value,
        mappings,
        hstoreHandlingMode,
        intervalHandlingMode,
        decimalHandlingMode,
        moneyFractionDigits,
      ),
      mappings,
      binaryHandlingMode,
    );
  }
}

function binaryValue(
  typeOid: number,
  typeMod: number,
  value: Buffer,
  mappings: PostgresTypeMappings,
  hstoreHandlingMode: HstoreHandlingMode,
  intervalHandlingMode: IntervalHandlingMode,
  decimalHandlingMode: DecimalHandlingMode,
  moneyFractionDigits: number,
): unknown {
  const domainBaseTypeOid = mappings.domainBaseTypeOids.get(typeOid);
  if (domainBaseTypeOid !== undefined) {
    const domainTypeMod = mappings.domainTypeModifiers.get(typeOid);
    return binaryValue(
      domainBaseTypeOid,
      domainTypeMod !== undefined && domainTypeMod >= 0 ? domainTypeMod : typeMod,
      value,
      mappings,
      hstoreHandlingMode,
      intervalHandlingMode,
      decimalHandlingMode,
      moneyFractionDigits,
    );
  }

  const arrayElementTypeOid = mappings.arrayElementTypeOids.get(typeOid) ?? ARRAY_ELEMENT_TYPE_OIDS.get(typeOid);
  if (arrayElementTypeOid !== undefined) {
    return binaryArrayValue(
      value,
      typeMod,
      mappings,
      hstoreHandlingMode,
      intervalHandlingMode,
      decimalHandlingMode,
      moneyFractionDigits,
    ) ?? value;
  }
  if (mappings.hstoreTypeOids.has(typeOid)) return postgresBinaryHstoreValue(value, hstoreHandlingMode) ?? value;
  if (mappings.citextTypeOids.has(typeOid)) return value.toString('utf8');
  if (mappings.ltreeTypeOids.has(typeOid)) return postgresLtreeBinaryValue(value) ?? value;
  const vectorKind = mappings.pgVectorTypeOids.get(typeOid);
  if (vectorKind !== undefined) return postgresPgvectorBinaryValue(vectorKind, value) ?? value;
  if (mappings.postgisTypeOids.has(typeOid)) return postgresPostgisGeometryBinaryValue(value) ?? value;
  if (mappings.enumTypeOids?.has(typeOid) === true) return value.toString('utf8');
  if (mappings.rangeSubtypeTypeOids.has(typeOid) || RANGE_SUBTYPE_TYPE_OIDS.has(typeOid)) {
    return postgresRangeValue(typeOid, value, mappings) ?? value;
  }
  if (mappings.multirangeRangeTypeOids.has(typeOid) || MULTIRANGE_RANGE_TYPE_OIDS.has(typeOid)) {
    return postgresMultirangeValue(typeOid, value, mappings) ?? value;
  }

  switch (typeOid) {
    case 16:
      return value.length === 1 ? value[0] !== 0 : value;
    case 18:
    case 19:
    case 25:
    case 142:
    case 1790:
    case 194:
    case 1042:
    case 1043:
      return value.toString('utf8');
    case 20:
      return value.length === 8 ? value.readBigInt64BE() : value;
    case 790: {
      if (value.length !== 8 || mappings.moneyScale === undefined) return value;
      const text = scaledIntegerText(value.readBigInt64BE(), mappings.moneyScale);
      return moneyValue(text, mappings, decimalHandlingMode, moneyFractionDigits);
    }
    case 1700: {
      const text = postgresNumericBinaryText(value);
      return text === null ? value : decimalValue(text, decimalHandlingMode, numericScale(typeMod));
    }
    case 21:
      return value.length === 2 ? value.readInt16BE() : value;
    case 23:
      return value.length === 4 ? value.readInt32BE() : value;
    case 26:
      return value.length === 4 ? value.readUInt32BE() : value;
    case 27:
      return value.length === 6
        ? `(${value.readUInt32BE(0)},${value.readUInt16BE(4)})`
        : value;
    case 28:
    case 29:
      return value.length === 4 ? value.readUInt32BE() : value;
    case 5069:
      return value.length === 8 ? value.readBigUInt64BE() : value;
    case 650:
    case 774:
    case 829:
    case 869:
      return postgresNetworkValue(typeOid, value) ?? value;
    case 3220:
      if (value.length !== 8) return value;
      return normalizePostgresLsn(
        `${value.readUInt32BE(0).toString(16)}/${value.readUInt32BE(4).toString(16)}`,
      );
    case 700:
      return value.length === 4 ? value.readFloatBE() : value;
    case 701:
      return value.length === 8 ? value.readDoubleBE() : value;
    case 1082:
      if (value.length !== 4) return value;
      if (value.readInt32BE() === -2_147_483_648) return POSTGRES_DATE_NEGATIVE_INFINITY;
      if (value.readInt32BE() === 2_147_483_647) return POSTGRES_DATE_POSITIVE_INFINITY;
      return value.readInt32BE() + POSTGRES_EPOCH_DAYS;
    case 1083:
      return value.length === 8
        ? timeValue(value.readBigInt64BE(), temporalPrecision(typeMod))
        : value;
    case 1186:
      if (value.length !== 16) return value;
      if (intervalHandlingMode === 'string') return binaryIntervalString(value);
      return clampInt64(BigInt(value.readInt32BE(12)) * MICROSECONDS_PER_MONTH +
        BigInt(value.readInt32BE(8)) * MICROSECONDS_PER_DAY + value.readBigInt64BE(0));
    case 1114: {
      if (value.length !== 8) return value;
      const postgresUs = value.readBigInt64BE();
      if (postgresUs === INT64_MIN) return timestampInfinityValue(false, temporalPrecision(typeMod));
      if (postgresUs === INT64_MAX) return timestampInfinityValue(true, temporalPrecision(typeMod));
      return timestampValue(
        POSTGRES_EPOCH_UNIX_US + postgresUs,
        temporalPrecision(typeMod),
      );
    }
    case 1266:
      return value.length === 12
        ? formatTimeWithTimeZoneMicroseconds(
          value.readBigInt64BE() + BigInt(value.readInt32BE(8)) * 1_000_000n,
          temporalPrecision(typeMod),
        )
        : value;
    case 1560:
    case 1562:
      return bitBinaryValue(typeOid, typeMod, value);
    case 600:
    case 601:
    case 602:
    case 603:
    case 604:
    case 628:
    case 718:
      return postgresGeometryBinaryValue(typeOid, value) ?? value;
    case 114:
      return value.toString('utf8');
    case 2950: {
      if (value.length !== 16) return value;
      const hex = value.toString('hex');
      return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
    }
    case 1184: {
      if (value.length !== 8) return value;
      const postgresUs = value.readBigInt64BE();
      if (postgresUs === INT64_MIN) return '-infinity';
      if (postgresUs === INT64_MAX) return 'infinity';
      return timestampWithTimeZoneMicroseconds(
        POSTGRES_EPOCH_UNIX_US + postgresUs,
        temporalPrecision(typeMod),
      ) ?? value;
    }
    case 3802:
      return value.length > 0 && value[0] === 1
        ? value.subarray(1).toString('utf8')
        : value.toString('utf8');
    case 4072:
      return value.length > 1 && value[0] === 1
        ? value.subarray(1).toString('utf8')
        : value;
    case 5038:
      return postgresSnapshotValue(value) ?? value;
    case 2970:
      return postgresTxidSnapshotValue(value) ?? value;
    case 3614:
      return postgresTsvectorBinaryValue(value) ?? value;
    case 3615:
      return postgresTsqueryBinaryValue(value) ?? value;
    default:
      return value;
  }
}

function postgresNetworkValue(typeOid: number, value: Buffer): string | null {
  if (typeOid === 829) return postgresMacAddress(value, 6);
  if (typeOid === 774) return postgresMacAddress(value, 8);
  if (typeOid !== 650 && typeOid !== 869) return null;
  if (value.length < 4) return null;

  const family = value[0];
  const bits = value[1];
  const isCidr = value[2];
  const addressLength = value[3];
  const expectedAddressLength = family === 2 ? 4 : family === 3 ? 16 : 0;
  if (
    expectedAddressLength === 0 ||
    bits === undefined ||
    bits > expectedAddressLength * 8 ||
    (isCidr !== 0 && isCidr !== 1) ||
    addressLength !== expectedAddressLength ||
    value.length !== 4 + expectedAddressLength
  ) return null;

  const address = value.subarray(4);
  let result = family === 2
    ? [...address].join('.')
    : postgresIpv6Address(address);
  const maximumBits = expectedAddressLength * 8;
  if (bits !== maximumBits) result += `/${bits}`;
  else if (typeOid === 650) result += `/${bits}`;
  return result;
}

function postgresMacAddress(value: Buffer, expectedLength: number): string | null {
  if (value.length !== expectedLength) return null;
  return [...value].map((byte) => byte.toString(16).padStart(2, '0')).join(':');
}

function postgresIpv6Address(address: Buffer): string {
  const words = Array.from({ length: 8 }, (_, index) =>
    ((address[index * 2] ?? 0) << 8) | (address[index * 2 + 1] ?? 0));
  let bestBase = -1;
  let bestLength = 0;
  let currentBase = -1;
  let currentLength = 0;
  for (let index = 0; index < words.length; index++) {
    if (words[index] === 0) {
      if (currentBase === -1) {
        currentBase = index;
        currentLength = 1;
      } else {
        currentLength++;
      }
    } else if (currentBase !== -1) {
      if (bestBase === -1 || currentLength > bestLength) {
        bestBase = currentBase;
        bestLength = currentLength;
      }
      currentBase = -1;
    }
  }
  if (currentBase !== -1 && (bestBase === -1 || currentLength > bestLength)) {
    bestBase = currentBase;
    bestLength = currentLength;
  }
  if (bestLength < 2) bestBase = -1;

  const isEmbeddedIpv4 = (bestBase === 0 && (
    bestLength === 6 ||
    (bestLength === 7 && words[7] !== 1) ||
    (bestLength === 5 && words[5] === 0xffff)
  ));
  const parts: string[] = [];
  let result = '';
  for (let index = 0; index < words.length; index++) {
    if (bestBase !== -1 && index >= bestBase && index < bestBase + bestLength) {
      if (index === bestBase) result += ':';
      continue;
    }
    if (index !== 0) result += ':';
    if (index === 6 && isEmbeddedIpv4) {
      result += [...address.subarray(12, 16)].join('.');
      break;
    }
    parts.push((words[index] ?? 0).toString(16));
    result += parts[parts.length - 1];
  }
  if (bestBase !== -1 && bestBase + bestLength === words.length) result += ':';
  return result;
}

function postgresRangeValue(typeOid: number, value: Buffer, mappings: PostgresTypeMappings): string | null {
  const subtypeTypeOid = mappings.rangeSubtypeTypeOids.get(typeOid) ?? RANGE_SUBTYPE_TYPE_OIDS.get(typeOid);
  const flags = value[0];
  if (subtypeTypeOid === undefined || flags === undefined) return null;
  if ((flags & 0x01) !== 0) return flags === 0x01 && value.length === 1 ? 'empty' : null;
  if ((flags & 0xe0) !== 0) return null;

  let position = 1;
  let lowerBound: string | null = null;
  let upperBound: string | null = null;
  if ((flags & 0x08) === 0) {
    const parsed = postgresRangeBound(subtypeTypeOid, value, position, mappings);
    if (parsed === null) return null;
    lowerBound = parsed.value;
    position = parsed.nextPosition;
  }
  if ((flags & 0x10) === 0) {
    const parsed = postgresRangeBound(subtypeTypeOid, value, position, mappings);
    if (parsed === null) return null;
    upperBound = parsed.value;
    position = parsed.nextPosition;
  }
  if (position !== value.length) return null;

  return `${(flags & 0x02) !== 0 ? '[' : '('}${lowerBound === null ? '' : postgresRangeEscapeBound(lowerBound)},` +
    `${upperBound === null ? '' : postgresRangeEscapeBound(upperBound)}${(flags & 0x04) !== 0 ? ']' : ')'}`;
}

function postgresMultirangeValue(
  typeOid: number,
  value: Buffer,
  mappings: PostgresTypeMappings,
): string | null {
  const rangeTypeOid = mappings.multirangeRangeTypeOids.get(typeOid) ?? MULTIRANGE_RANGE_TYPE_OIDS.get(typeOid);
  if (rangeTypeOid === undefined || value.length < 4) return null;
  const rangeCount = value.readInt32BE(0);
  if (rangeCount < 0 || rangeCount > Math.floor((value.length - 4) / 5)) return null;

  const ranges: string[] = [];
  let position = 4;
  for (let index = 0; index < rangeCount; index++) {
    if (position + 4 > value.length) return null;
    const length = value.readInt32BE(position);
    position += 4;
    if (length < 1 || position + length > value.length) return null;
    const range = postgresRangeValue(rangeTypeOid, value.subarray(position, position + length), mappings);
    if (range === null) return null;
    ranges.push(range);
    position += length;
  }
  return position === value.length ? `{${ranges.join(',')}}` : null;
}

function postgresSnapshotValue(value: Buffer): string | null {
  if (value.length < 20) return null;
  const inProgressCount = value.readInt32BE(0);
  if (inProgressCount < 0 || value.length !== 20 + inProgressCount * 8) return null;

  const xmin = value.readBigUInt64BE(4);
  const xmax = value.readBigUInt64BE(12);
  if (xmax < xmin) return null;

  const inProgress: string[] = [];
  let previous = xmin;
  for (let index = 0; index < inProgressCount; index++) {
    const transactionId = value.readBigUInt64BE(20 + index * 8);
    if (transactionId < previous || transactionId > xmax) return null;
    previous = transactionId;
    inProgress.push(transactionId.toString());
  }

  return `${xmin}:${xmax}:${inProgress.join(',')}`;
}

function postgresTxidSnapshotValue(value: Buffer): string | null {
  if (value.length < 20) return null;
  const inProgressCount = value.readInt32BE(0);
  if (inProgressCount < 0 || value.length !== 20 + inProgressCount * 8) return null;

  const xmin = value.readBigInt64BE(4);
  const xmax = value.readBigInt64BE(12);
  if (xmin <= 0n || xmax < xmin) return null;

  const inProgress: string[] = [];
  let previous = 0n;
  for (let index = 0; index < inProgressCount; index++) {
    const transactionId = value.readBigInt64BE(20 + index * 8);
    if (transactionId < previous || transactionId < xmin || transactionId >= xmax) return null;
    if (transactionId !== previous) inProgress.push(transactionId.toString());
    previous = transactionId;
  }

  return `${xmin}:${xmax}:${inProgress.join(',')}`;
}

function postgresUnsignedIntegerTextValue(value: string, maximum: bigint): number | null {
  if (!/^\d+$/.test(value) || value.length > maximum.toString().length) return null;
  const parsed = BigInt(value);
  return parsed <= maximum ? Number(parsed) : null;
}

function postgresUnsignedBigintTextValue(value: string): bigint | null {
  if (!/^\d+$/.test(value) || value.length > 20) return null;
  const parsed = BigInt(value);
  return parsed <= 0xffff_ffff_ffff_ffffn ? parsed : null;
}

function postgresTidTextValue(value: string): string | null {
  const match = /^\((\d+),(\d+)\)$/.exec(value);
  if (match === null) return null;
  if (match[1]!.length > 10 || match[2]!.length > 5) return null;
  const block = BigInt(match[1]!);
  const offset = BigInt(match[2]!);
  if (block > 0xffff_ffffn || offset > 0xffffn) return null;
  return `(${block},${offset})`;
}

function postgresRangeBound(
  subtypeTypeOid: number,
  value: Buffer,
  position: number,
  mappings: PostgresTypeMappings,
): { readonly value: string; readonly nextPosition: number } | null {
  if (position + 4 > value.length) return null;
  const length = value.readInt32BE(position);
  position += 4;
  if (length < 0 || position + length > value.length) return null;
  const bound = value.subarray(position, position + length);
  while (mappings.domainBaseTypeOids.has(subtypeTypeOid)) {
    subtypeTypeOid = mappings.domainBaseTypeOids.get(subtypeTypeOid)!;
  }
  let text: string | null;
  if (mappings.citextTypeOids.has(subtypeTypeOid)) {
    text = bound.toString('utf8');
  } else if (mappings.ltreeTypeOids.has(subtypeTypeOid)) {
    text = postgresLtreeBinaryValue(bound);
  } else switch (subtypeTypeOid) {
    case 16:
      text = bound.length === 1 ? (bound[0] === 0 ? 'false' : 'true') : null;
      break;
    case 18:
    case 19:
    case 25:
    case 114:
    case 142:
    case 1790:
    case 1042:
    case 1043:
      text = bound.toString('utf8').replace(/\0+$/u, '');
      break;
    case 3802:
      text = bound.length > 0 && bound[0] === 1 ? bound.subarray(1).toString('utf8') : null;
      break;
    case 17:
      text = `\\x${bound.toString('hex')}`;
      break;
    case 20:
      text = bound.length === 8 ? bound.readBigInt64BE().toString() : null;
      break;
    case 21:
      text = bound.length === 2 ? String(bound.readInt16BE()) : null;
      break;
    case 23:
      text = bound.length === 4 ? String(bound.readInt32BE()) : null;
      break;
    case 26:
    case 28:
    case 29:
      text = bound.length === 4 ? String(bound.readUInt32BE()) : null;
      break;
    case 5069:
      text = bound.length === 8 ? bound.readBigUInt64BE().toString() : null;
      break;
    case 700:
      text = bound.length === 4 ? String(finiteFloat(bound.readFloatBE())) : null;
      break;
    case 701:
      text = bound.length === 8 ? String(finiteFloat(bound.readDoubleBE())) : null;
      break;
    case 790:
      text = bound.length === 8 && mappings.moneyScale !== undefined
        ? scaledIntegerText(bound.readBigInt64BE(), mappings.moneyScale)
        : null;
      break;
    case 1082: {
      if (bound.length !== 4) return null;
      const date = bound.readInt32BE();
      text = date === -2_147_483_648 ? '-infinity' :
        date === 2_147_483_647 ? 'infinity' : postgresDateText(BigInt(date) + BigInt(POSTGRES_EPOCH_DAYS));
      break;
    }
    case 1083:
      text = bound.length === 8 ? postgresTimeText(bound.readBigInt64BE()) : null;
      break;
    case 1186:
      text = bound.length === 16 ? binaryIntervalString(bound) : null;
      break;
    case 1114:
    case 1184: {
      if (bound.length !== 8) return null;
      const postgresMicroseconds = bound.readBigInt64BE();
      text = postgresMicroseconds === INT64_MIN ? '-infinity' :
        postgresMicroseconds === INT64_MAX ? 'infinity' :
          postgresTimestampText(POSTGRES_EPOCH_UNIX_US + postgresMicroseconds, subtypeTypeOid === 1184);
      break;
    }
    case 1266:
      text = bound.length === 12
        ? formatTimeWithTimeZoneMicroseconds(
          bound.readBigInt64BE() + BigInt(bound.readInt32BE(8)) * 1_000_000n,
          6,
        )
        : null;
      break;
    case 1560:
    case 1562:
      text = postgresBitRangeText(bound);
      break;
    case 3220:
      text = bound.length === 8
        ? normalizePostgresLsn(`${bound.readUInt32BE(0).toString(16)}/${bound.readUInt32BE(4).toString(16)}`)
        : null;
      break;
    case 1700:
      text = postgresNumericBinaryText(bound);
      break;
    case 650:
    case 774:
    case 829:
    case 869:
      text = postgresNetworkValue(subtypeTypeOid, bound);
      break;
    case 2950: {
      if (bound.length !== 16) return null;
      const hex = bound.toString('hex');
      text = `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
      break;
    }
    default:
      if (mappings.enumTypeOids?.has(subtypeTypeOid) === true) {
        text = bound.toString('utf8');
      } else {
        return null;
      }
  }
  return text === null ? null : { value: text, nextPosition: position + length };
}

function postgresCalendarDateParts(unixEpochDays: bigint): { readonly date: string; readonly era: string } {
  const { year, month, day } = civilDateFromEpochDays(unixEpochDays);
  const displayYear = year <= 0n ? 1n - year : year;
  const yearText = displayYear <= 9_999n
    ? displayYear.toString().padStart(4, '0')
    : `+${displayYear}`;
  return {
    date: `${yearText}-${month.toString().padStart(2, '0')}-${day.toString().padStart(2, '0')}`,
    era: year <= 0n ? ' BC' : '',
  };
}

function postgresDateText(unixEpochDays: bigint): string {
  const { date, era } = postgresCalendarDateParts(unixEpochDays);
  return `${date}${era}`;
}

function postgresTimestampText(unixEpochMicroseconds: bigint, withTimeZone: boolean): string {
  const unixEpochDays = floorDivide(unixEpochMicroseconds, MICROSECONDS_PER_DAY);
  const timeMicroseconds = unixEpochMicroseconds - unixEpochDays * MICROSECONDS_PER_DAY;
  const { date, era } = postgresCalendarDateParts(unixEpochDays);
  const hours = (timeMicroseconds / 3_600_000_000n).toString().padStart(2, '0');
  const minutes = (timeMicroseconds / 60_000_000n % 60n).toString().padStart(2, '0');
  const seconds = (timeMicroseconds / 1_000_000n % 60n).toString().padStart(2, '0');
  const fraction = (timeMicroseconds % 1_000_000n).toString().padStart(6, '0').replace(/0+$/u, '');
  const time = `${hours}:${minutes}:${seconds}${fraction === '' ? '' : `.${fraction}`}`;
  return `${date} ${time}${withTimeZone ? '+00' : ''}${era}`;
}

function postgresTimeText(microseconds: bigint): string | null {
  if (microseconds < 0n || microseconds > MICROSECONDS_PER_DAY) return null;
  const hours = microseconds / 3_600_000_000n;
  const minutes = microseconds / 60_000_000n % 60n;
  const seconds = microseconds / 1_000_000n % 60n;
  const fraction = (microseconds % 1_000_000n).toString().padStart(6, '0').replace(/0+$/u, '');
  const clock = [hours, minutes, seconds].map((part) => part.toString().padStart(2, '0')).join(':');
  return `${clock}${fraction === '' ? '' : `.${fraction}`}`;
}

function postgresBitRangeText(value: Buffer): string | null {
  if (value.length < 4) return null;
  const bitLength = value.readUInt32BE(0);
  const payload = value.subarray(4);
  if (payload.length !== Math.ceil(bitLength / 8)) return null;
  let text = '';
  for (let index = 0; index < bitLength; index++) {
    const byte = payload[Math.floor(index / 8)];
    text += byte !== undefined && (byte & (1 << (7 - index % 8))) !== 0 ? '1' : '0';
  }
  return text;
}

function postgresRangeEscapeBound(value: string): string {
  const needsQuotes = value.length === 0 || [...value].some((character) =>
    character === '"' || character === '\\' || character === '(' || character === ')' ||
    character === '[' || character === ']' || character === ',' || /\s/u.test(character));
  const escaped = [...value].map((character) =>
    character === '"' || character === '\\' ? `${character}${character}` : character).join('');
  return needsQuotes ? `"${escaped}"` : escaped;
}

function normalizePostgresLsn(value: string): string {
  try {
    return normalizeLsn(value);
  } catch {
    return value;
  }
}

function decimalValue(value: string, mode: DecimalHandlingMode, targetScale?: number): unknown {
  if (mode === 'string' || value === 'NaN' || value === 'Infinity' || value === '-Infinity') return value;
  if (mode === 'double') {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : value;
  }
  return preciseDecimal(value, targetScale) ?? value;
}

function numericScale(typeMod: number): number | undefined {
  if (typeMod < 4) return undefined;
  const scale = (typeMod - 4) & 0x7ff;
  return (scale & 0x400) === 0 ? scale : scale - 0x800;
}

function preciseDecimal(value: string, targetScale?: number): PreciseDecimal | null {
  const match = /^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(value);
  if (match === null) return null;
  const integer = match[2] ?? '';
  const fraction = match[3] ?? '';
  const exponent = Number(match[4] ?? 0);
  if (!Number.isSafeInteger(exponent)) return null;
  let scale = fraction.length - exponent;
  if (scale > 16_383 || scale < -131_072) return null;
  let digits = `${integer}${fraction}`.replace(/^0+/, '') || '0';
  if (scale < 0) {
    digits += '0'.repeat(-scale);
    scale = 0;
  }
  let magnitude = BigInt(digits);
  if (targetScale !== undefined) {
    if (!Number.isInteger(targetScale) || targetScale < -16_383 || targetScale > 16_383) return null;
    if (scale < targetScale) {
      magnitude *= 10n ** BigInt(targetScale - scale);
    } else if (scale > targetScale) {
      const divisor = 10n ** BigInt(scale - targetScale);
      magnitude = (magnitude + divisor / 2n) / divisor;
    }
    scale = targetScale;
  }
  const unscaled = match[1] === '-' && magnitude !== 0n ? -magnitude : magnitude;
  return { scale, value: integerToTwosComplement(unscaled) };
}

function moneyTextValue(
  value: string,
  mappings: PostgresTypeMappings,
  mode: DecimalHandlingMode,
  moneyFractionDigits: number,
): unknown {
  if (mappings.lcMonetary === undefined || mappings.moneyScale === undefined) return value;
  const decimal = localizedMoneyDecimal(value, mappings.lcMonetary, mappings.moneyScale);
  if (decimal === null) return value;
  return moneyValue(decimal, mappings, mode, moneyFractionDigits);
}

function moneyValue(
  value: string,
  mappings: PostgresTypeMappings,
  mode: DecimalHandlingMode,
  moneyFractionDigits: number,
): unknown {
  if (mappings.moneyScale === undefined) return value;
  return decimalValue(value, mode, mode === 'precise' ? moneyFractionDigits : undefined);
}

function localizedMoneyDecimal(value: string, locale: string, sourceScale: number): string | null {
  const tag = moneyLocaleTag(locale);
  let decimalSeparator: string;
  let groupSeparators: string[];
  try {
    const parts = new Intl.NumberFormat(tag, {
      style: 'currency',
      currency: 'USD',
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    }).formatToParts(-1_234_567.89);
    decimalSeparator = parts.find((part) => part.type === 'decimal')?.value ?? '.';
    groupSeparators = [...new Set(parts.filter((part) => part.type === 'group').map((part) => part.value))];
  } catch {
    return null;
  }
  const source = value.normalize('NFC');
  let normalized = '';
  let sawDecimal = false;
  let negative = source.includes('-') || source.includes('−') || source.includes('(');
  for (let position = 0; position < source.length;) {
    if (!sawDecimal && source.startsWith(decimalSeparator, position)) {
      normalized += '.';
      sawDecimal = true;
      position += decimalSeparator.length;
      continue;
    }
    const group = groupSeparators.find((separator) => source.startsWith(separator, position));
    if (group !== undefined) {
      position += group.length;
      continue;
    }
    const character = source[position]!;
    if (character >= '0' && character <= '9') {
      normalized += character;
    } else if (character === '+' || character === '-') {
      if (character === '-') negative = true;
    } else if (character !== '−' && character !== '(' && character !== ')' && !/\s/.test(character) &&
      !/[\p{Sc}\p{L}]/u.test(character)) {
      return null;
    }
    position++;
  }

  const [integer = '', fraction] = normalized.split('.');
  if (integer.length === 0 && fraction === undefined) return null;
  if (fraction !== undefined && fraction.length > sourceScale) return null;
  const normalizedInteger = integer.replace(/^0+/, '') || '0';
  return `${negative && (normalizedInteger !== '0' || (fraction ?? '').replace(/0/g, '').length > 0) ? '-' : ''}` +
    `${normalizedInteger}${fraction === undefined ? '' : `.${fraction}`}`;
}

function moneyLocaleTag(locale: string): string {
  if (/^(?:C|POSIX)(?:[.@].*)?$/i.test(locale)) return 'en-US';
  return locale.replace(/@.*$/, '').replace(/\..*$/, '').replaceAll('_', '-');
}

function scaledIntegerText(value: bigint, scale: number): string {
  const negative = value < 0n;
  let digits = (negative ? -value : value).toString();
  if (scale === 0) return `${negative && value !== 0n ? '-' : ''}${digits}`;
  digits = digits.padStart(scale + 1, '0');
  return `${negative && value !== 0n ? '-' : ''}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

function integerToTwosComplement(value: bigint): Buffer {
  let length = 1;
  while (value < -(1n << BigInt(length * 8 - 1)) || value > (1n << BigInt(length * 8 - 1)) - 1n) {
    length++;
  }
  const hex = BigInt.asUintN(length * 8, value).toString(16).padStart(length * 2, '0');
  return Buffer.from(hex, 'hex');
}

function postgresNumericBinaryText(value: Buffer): string | null {
  if (value.length < 8) return null;
  const digitCount = value.readInt16BE(0);
  const weight = value.readInt16BE(2);
  const sign = value.readUInt16BE(4);
  const scale = value.readUInt16BE(6);
  if (digitCount < 0 || value.length !== 8 + digitCount * 2 || scale > 16_383) return null;
  if (sign === 0xc000) return 'NaN';
  if (sign === 0xd000) return 'Infinity';
  if (sign === 0xf000) return '-Infinity';
  if (sign !== 0x0000 && sign !== 0x4000) return null;

  const digits: number[] = [];
  for (let index = 0; index < digitCount; index++) {
    const digit = value.readUInt16BE(8 + index * 2);
    if (digit > 9999) return null;
    digits.push(digit);
  }

  let integer = '';
  for (let index = 0; index <= weight; index++) {
    const digit = digits[index] ?? 0;
    integer += index === 0 ? String(digit) : String(digit).padStart(4, '0');
  }
  integer = integer.replace(/^0+(?=\d)/, '') || '0';

  let fraction = '';
  const fractionGroups = Math.ceil(scale / 4);
  for (let index = 0; index < fractionGroups; index++) {
    const digitIndex = weight + 1 + index;
    const digit = digitIndex >= 0 ? digits[digitIndex] ?? 0 : 0;
    fraction += String(digit).padStart(4, '0');
  }
  fraction = fraction.slice(0, scale);
  const isZero = digits.every((digit) => digit === 0);
  return `${sign === 0x4000 && !isZero ? '-' : ''}${integer}${scale === 0 ? '' : `.${fraction}`}`;
}

function binaryArrayValue(
  value: Buffer,
  typeMod: number,
  mappings: PostgresTypeMappings,
  hstoreHandlingMode: HstoreHandlingMode,
  intervalHandlingMode: IntervalHandlingMode,
  decimalHandlingMode: DecimalHandlingMode,
  moneyFractionDigits: number,
): unknown[] | null {
  if (value.length < 12) return null;
  const dimensionCount = value.readInt32BE(0);
  const hasNulls = value.readInt32BE(4);
  const elementTypeOid = value.readUInt32BE(8);
  if (dimensionCount < 0 || dimensionCount > 6 || (hasNulls !== 0 && hasNulls !== 1)) return null;
  if (dimensionCount === 0) return value.length === 12 ? [] : null;

  let position = 12;
  let elementCount = 1;
  const dimensions: number[] = [];
  for (let index = 0; index < dimensionCount; index++) {
    if (position + 8 > value.length) return null;
    const length = value.readInt32BE(position);
    position += 8;
    if (length < 0) return null;
    elementCount *= length;
    if (!Number.isSafeInteger(elementCount) || elementCount > Math.floor((value.length - position) / 4)) return null;
    dimensions.push(length);
  }

  const elements: unknown[] = [];
  for (let index = 0; index < elementCount; index++) {
    if (position + 4 > value.length) return null;
    const length = value.readInt32BE(position);
    position += 4;
    if (length === -1) {
      if (hasNulls === 0) return null;
      elements.push(null);
      continue;
    }
    if (length < 0 || position + length > value.length) return null;
    elements.push(binaryValue(
      elementTypeOid,
      typeMod,
      value.subarray(position, position + length),
      mappings,
      hstoreHandlingMode,
      intervalHandlingMode,
      decimalHandlingMode,
      moneyFractionDigits,
    ));
    position += length;
  }
  if (position !== value.length) return null;

  let elementIndex = 0;
  const nested = (depth: number): unknown[] => {
    const values: unknown[] = [];
    for (let index = 0; index < (dimensions[depth] ?? 0); index++) {
      values.push(depth + 1 === dimensions.length ? elements[elementIndex++] : nested(depth + 1));
    }
    return values;
  };
  return nested(0);
}

function bitTextValue(typeOid: number, typeMod: number, value: string): unknown {
  if (!/^[01]*$/.test(value)) return value;
  if (typeOid === 1560 && (typeMod === 1 || (typeMod < 0 && value.length === 1))) {
    return value === '1';
  }
  return bitStringToBytes(value);
}

function bitBinaryValue(typeOid: number, typeMod: number, value: Buffer): unknown {
  if (value.length < 4) return value;
  const bitLength = value.readUInt32BE(0);
  const payload = value.subarray(4);
  if (payload.length !== Math.ceil(bitLength / 8)) return value;
  if (typeOid === 1560 && (typeMod === 1 || (typeMod < 0 && bitLength === 1))) {
    return bitLength === 1 && (payload[0] ?? 0) !== 0;
  }

  const bytes = Buffer.alloc(Math.ceil(bitLength / 8));
  for (let bit = 0; bit < bitLength; bit++) {
    const sourceBit = bitLength - bit - 1;
    const sourceByte = payload[Math.floor(sourceBit / 8)] ?? 0;
    if ((sourceByte & (1 << (7 - sourceBit % 8))) !== 0) {
      bytes[Math.floor(bit / 8)] = (bytes[Math.floor(bit / 8)] ?? 0) | (1 << (bit % 8));
    }
  }
  return trimBitBytes(bytes);
}

function bitStringToBytes(value: string): Buffer {
  const bytes = Buffer.alloc(Math.ceil(value.length / 8));
  for (let bit = 0; bit < value.length; bit++) {
    if (value.charCodeAt(value.length - bit - 1) === 49) {
      bytes[Math.floor(bit / 8)] = (bytes[Math.floor(bit / 8)] ?? 0) | (1 << (bit % 8));
    }
  }
  return trimBitBytes(bytes);
}

function trimBitBytes(bytes: Buffer): Buffer {
  let length = bytes.length;
  while (length > 0 && bytes[length - 1] === 0) length--;
  return bytes.subarray(0, length);
}

interface ParsedInterval {
  readonly years?: number;
  readonly months?: number;
  readonly days?: number;
  readonly hours?: number;
  readonly minutes?: number;
  readonly seconds?: number;
  readonly milliseconds?: number;
}

interface IntervalComponents {
  readonly months: bigint;
  readonly days: bigint;
  readonly microseconds: bigint;
}

function intervalTextValue(value: string, fallback: (value: string) => unknown): unknown {
  const components = intervalTextComponents(value);
  if (components !== null) return intervalComponentsMicroseconds(components);

  const parsed = fallback(value);
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return parsed;
  const interval = parsed as ParsedInterval;
  if (Object.keys(interval).length === 0) return value;
  return intervalComponentsMicroseconds(parsedIntervalComponents(interval));
}

function intervalTextStringValue(value: string, fallback: (value: string) => unknown): unknown {
  const parsed = fallback(value);
  if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
    const interval = parsed as ParsedInterval;
    if (Object.keys(interval).length > 0) return parsedIntervalIsoString(interval);
  }

  const components = intervalTextComponents(value);
  if (components !== null) return intervalComponentsIsoString(components);
  if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed) &&
    Object.keys(parsed).length === 0) return value;
  return parsed;
}

function parsedIntervalComponents(interval: ParsedInterval): IntervalComponents {
  const months = BigInt(interval.years ?? 0) * 12n + BigInt(interval.months ?? 0);
  const days = BigInt(interval.days ?? 0);
  const hours = BigInt(interval.hours ?? 0);
  const minutes = BigInt(interval.minutes ?? 0);
  const seconds = BigInt(interval.seconds ?? 0);
  const milliseconds = BigInt(Math.round((interval.milliseconds ?? 0) * 1000));
  return {
    months,
    days,
    microseconds: ((hours * 60n + minutes) * 60n + seconds) * 1_000_000n + milliseconds,
  };
}

function intervalTextComponents(value: string): IntervalComponents | null {
  return isoIntervalComponents(value) ?? sqlStandardIntervalComponents(value) ??
    postgresIntervalComponents(value);
}

function intervalComponentsMicroseconds(components: IntervalComponents): bigint {
  return clampInt64(components.months * MICROSECONDS_PER_MONTH + components.days * MICROSECONDS_PER_DAY +
    components.microseconds);
}

function intervalComponentsIsoString(components: IntervalComponents): string {
  const years = components.months / 12n;
  const months = components.months % 12n;
  const hours = components.microseconds / 3_600_000_000n;
  const remainingAfterHours = components.microseconds % 3_600_000_000n;
  const minutes = remainingAfterHours / 60_000_000n;
  const seconds = remainingAfterHours % 60_000_000n;
  return formatIntervalIsoString(years, months, components.days, hours, minutes, seconds);
}

function parsedIntervalIsoString(interval: ParsedInterval): string {
  const seconds = BigInt(interval.seconds ?? 0) * 1_000_000n +
    BigInt(Math.round((interval.milliseconds ?? 0) * 1000));
  return formatIntervalIsoString(
    BigInt(interval.years ?? 0),
    BigInt(interval.months ?? 0),
    BigInt(interval.days ?? 0),
    BigInt(interval.hours ?? 0),
    BigInt(interval.minutes ?? 0),
    seconds,
  );
}

function binaryIntervalString(value: Buffer): string {
  const months = BigInt(value.readInt32BE(12));
  const microseconds = value.readBigInt64BE(0);
  const hours = microseconds / 3_600_000_000n;
  const remainingAfterHours = microseconds % 3_600_000_000n;
  const minutes = remainingAfterHours / 60_000_000n;
  const seconds = remainingAfterHours % 60_000_000n;
  return formatIntervalIsoString(
    months / 12n,
    months % 12n,
    BigInt(value.readInt32BE(8)),
    hours,
    minutes,
    seconds,
  );
}

function formatIntervalIsoString(
  years: bigint,
  months: bigint,
  days: bigint,
  hours: bigint,
  minutes: bigint,
  secondsMicroseconds: bigint,
): string {
  const negative = secondsMicroseconds < 0n;
  const absoluteSeconds = negative ? -secondsMicroseconds : secondsMicroseconds;
  const wholeSeconds = absoluteSeconds / 1_000_000n;
  const fractionalSeconds = absoluteSeconds % 1_000_000n;
  const seconds = `${negative ? '-' : ''}${wholeSeconds}${fractionalSeconds === 0n
    ? ''
    : `.${fractionalSeconds.toString().padStart(6, '0').replace(/0+$/, '')}`}`;
  return `P${years}Y${months}M${days}DT${hours}H${minutes}M${seconds}S`;
}

function postgresIntervalComponents(value: string): IntervalComponents | null {
  let remaining = value.trim().replace(/^@\s*/, '');
  const ago = /\s+ago$/i.test(remaining);
  if (ago) remaining = remaining.replace(/\s+ago$/i, '').trim();

  let months = 0n;
  let days = 0n;
  let microseconds = 0n;
  let matched = false;

  const clock = /([+-]?\d+):(\d{2}):(\d{2})(?:\.(\d{1,6}))?/g;
  remaining = remaining.replace(clock, (_match, sign: string, minutes: string, seconds: string, fraction: string | undefined) => {
    const hourMatch = /^([+-]?)(\d+)$/.exec(sign);
    if (hourMatch === null || hourMatch[1] === undefined || hourMatch[2] === undefined) return _match;
    const negative = hourMatch[1] === '-';
    const absolute = ((BigInt(hourMatch[2]) * 60n + BigInt(minutes)) * 60n + BigInt(seconds)) * 1_000_000n +
      BigInt((fraction ?? '').padEnd(6, '0') || '0');
    microseconds += negative ? -absolute : absolute;
    matched = true;
    return ' ';
  });

  const units = /([+-]?\d+(?:\.\d+)?)\s*(millennia|millennium|centuries|century|decades?|years?|months?|mons?|weeks?|days?|hours?|minutes?|mins?|seconds?|secs?|milliseconds?|msecs?|microseconds?|usecs?)\b/gi;
  remaining = remaining.replace(units, (match, amount: string, unit: string) => {
    const normalizedUnit = unit.toLowerCase();
    if (['second', 'seconds', 'sec', 'secs'].includes(normalizedUnit)) {
      const seconds = decimalSeconds(amount);
      if (seconds === null) return match;
      microseconds += seconds;
      matched = true;
      return ' ';
    }
    const quantity = integerIntervalAmount(amount);
    if (quantity === null) return match;
    switch (normalizedUnit) {
      case 'millennium':
      case 'millennia': months += quantity * 12_000n; break;
      case 'century':
      case 'centuries': months += quantity * 1_200n; break;
      case 'decade':
      case 'decades': months += quantity * 120n; break;
      case 'year':
      case 'years': months += quantity * 12n; break;
      case 'month':
      case 'months':
      case 'mon':
      case 'mons': months += quantity; break;
      case 'week':
      case 'weeks': days += quantity * 7n; break;
      case 'day':
      case 'days': days += quantity; break;
      case 'hour':
      case 'hours': microseconds += quantity * 3_600_000_000n; break;
      case 'minute':
      case 'minutes':
      case 'min':
      case 'mins': microseconds += quantity * 60_000_000n; break;
      case 'millisecond':
      case 'milliseconds':
      case 'msec':
      case 'msecs': microseconds += quantity * 1_000n; break;
      case 'microsecond':
      case 'microseconds':
      case 'usec':
      case 'usecs': microseconds += quantity; break;
      default: return match;
    }
    matched = true;
    return ' ';
  });

  if (!matched && /^0+$/.test(remaining.trim())) return { months: 0n, days: 0n, microseconds: 0n };
  if (!matched || remaining.trim() !== '') return null;
  const direction = ago ? -1n : 1n;
  return { months: direction * months, days: direction * days, microseconds: direction * microseconds };
}

function sqlStandardIntervalComponents(value: string): IntervalComponents | null {
  let remaining = value.trim();
  let months = 0n;
  let days = 0n;
  let microseconds = 0n;
  let matched = false;

  const yearMonth = /^([+-]?)(\d+)-(\d+)(?=\s|$)/.exec(remaining);
  if (yearMonth !== null && yearMonth[1] !== undefined && yearMonth[2] !== undefined && yearMonth[3] !== undefined) {
    const direction = yearMonth[1] === '-' ? -1n : 1n;
    months = direction * (BigInt(yearMonth[2]) * 12n + BigInt(yearMonth[3]));
    remaining = remaining.slice(yearMonth[0].length).trim();
    matched = true;
  }

  const day = /^([+-]?)(\d+)(?=\s|$)/.exec(remaining);
  let dayDirection = 1n;
  if (day !== null && day[1] !== undefined && day[2] !== undefined) {
    dayDirection = day[1] === '-' ? -1n : 1n;
    days = dayDirection * BigInt(day[2]);
    remaining = remaining.slice(day[0].length).trim();
    matched = true;
  }

  const clock = /^([+-]?)(\d+):(\d{2}):(\d{2})(?:\.(\d{1,6}))?$/.exec(remaining);
  if (clock !== null && clock[1] !== undefined && clock[2] !== undefined &&
    clock[3] !== undefined && clock[4] !== undefined) {
    const direction = clock[1] === '-' ? -1n : clock[1] === '+' ? 1n : dayDirection;
    const absolute = ((BigInt(clock[2]) * 60n + BigInt(clock[3])) * 60n + BigInt(clock[4])) * 1_000_000n +
      BigInt((clock[5] ?? '').padEnd(6, '0') || '0');
    microseconds = direction * absolute;
    remaining = '';
    matched = true;
  }

  if (!matched && remaining === '0') return { months: 0n, days: 0n, microseconds: 0n };
  if (!matched || remaining !== '') return null;
  return { months, days, microseconds };
}

function isoIntervalComponents(value: string): IntervalComponents | null {
  const alternative = /^P([+-]?)(\d{4})-(\d{2})-(\d{2})T([+-]?)(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?$/i.exec(value.trim());
  if (alternative !== null && alternative.slice(1, 9).every((part) => part !== undefined)) {
    const dateDirection = alternative[1] === '-' ? -1n : 1n;
    const timeDirection = alternative[5] === '-' ? -1n : alternative[5] === '+' ? 1n : dateDirection;
    const months = dateDirection * (BigInt(alternative[2]!) * 12n + BigInt(alternative[3]!));
    const days = dateDirection * BigInt(alternative[4]!);
    const time = ((BigInt(alternative[6]!) * 60n + BigInt(alternative[7]!)) * 60n +
      BigInt(alternative[8]!)) * 1_000_000n + BigInt((alternative[9] ?? '').padEnd(6, '0') || '0');
    return { months, days, microseconds: timeDirection * time };
  }

  const source = value.trim();
  if (!/^P/i.test(source)) return null;
  const body = source.slice(1);
  const timeSeparator = body.search(/T/i);
  const datePart = timeSeparator < 0 ? body : body.slice(0, timeSeparator);
  const timePart = timeSeparator < 0 ? '' : body.slice(timeSeparator + 1);
  if (timeSeparator >= 0 && /T/i.test(timePart)) return null;

  let matched = false;
  let months = 0n;
  let days = 0n;
  let microseconds = 0n;
  const dateRemaining = datePart.replace(/([+-]?\d+(?:\.\d+)?)(Y|M|W|D)/gi, (match, amount: string, designator: string) => {
    const quantity = integerIntervalAmount(amount);
    if (quantity === null) return match;
    switch (designator.toUpperCase()) {
      case 'Y': months += quantity * 12n; break;
      case 'M': months += quantity; break;
      case 'W': days += quantity * 7n; break;
      case 'D': days += quantity; break;
      default: return match;
    }
    matched = true;
    return '';
  });
  const timeRemaining = timePart.replace(/([+-]?\d+(?:\.\d+)?)(H|M|S)/gi, (match, amount: string, designator: string) => {
    switch (designator.toUpperCase()) {
      case 'H': {
        const quantity = integerIntervalAmount(amount);
        if (quantity === null) return match;
        microseconds += quantity * 3_600_000_000n;
        break;
      }
      case 'M': {
        const quantity = integerIntervalAmount(amount);
        if (quantity === null) return match;
        microseconds += quantity * 60_000_000n;
        break;
      }
      case 'S': {
        const seconds = decimalSeconds(amount);
        if (seconds === null) return match;
        microseconds += seconds;
        break;
      }
      default: return match;
    }
    matched = true;
    return '';
  });
  if (!matched || dateRemaining !== '' || timeRemaining !== '') return null;
  return { months, days, microseconds };
}

function integerIntervalAmount(value: string): bigint | null {
  if (!/^[+-]?\d+$/.test(value)) return null;
  try {
    return BigInt(value);
  } catch {
    return null;
  }
}

function decimalSeconds(value: string): bigint | null {
  const match = /^([+-]?)(\d+)(?:\.(\d{1,6}))?$/.exec(value);
  if (match === null || match[1] === undefined || match[2] === undefined) return null;
  const magnitude = BigInt(match[2]) * 1_000_000n + BigInt((match[3] ?? '').padEnd(6, '0') || '0');
  return match[1] === '-' ? -magnitude : magnitude;
}

function timeWithTimeZoneTextValue(value: string, precision: number): string | null {
  const match = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|[+-]\d{2}(?::?\d{2}(?::?\d{2})?)?)$/i.exec(value);
  if (match === null || match[1] === undefined || match[2] === undefined ||
    match[3] === undefined || match[5] === undefined) return null;
  const offsetSeconds = parseTimezoneOffset(match[5]);
  if (offsetSeconds === null) return null;
  const fraction = (match[4] ?? '').slice(0, 6).padEnd(6, '0');
  const localMicroseconds = ((BigInt(match[1]) * 60n + BigInt(match[2])) * 60n +
    BigInt(match[3])) * 1_000_000n + BigInt(fraction || '0');
  return formatTimeWithTimeZoneMicroseconds(
    localMicroseconds - BigInt(offsetSeconds) * 1_000_000n,
    precision,
  );
}

function timestampWithTimeZoneTextValue(value: string, precision: number): string | null {
  const parsed = parseTimestampParts(value, true);
  if (parsed === null || parsed.offsetSeconds === null) return null;
  return timestampWithTimeZoneMicroseconds(
    parsed.localMicroseconds - BigInt(parsed.offsetSeconds) * 1_000_000n,
    precision,
  );
}

function parseTimezoneOffset(value: string): number | null {
  if (value.toUpperCase() === 'Z') return 0;
  const match = /^([+-])(\d{2})(?::?(\d{2})(?::?(\d{2}))?)?$/.exec(value);
  if (match === null || match[1] === undefined || match[2] === undefined) return null;
  const hours = Number(match[2]);
  const minutes = Number(match[3] ?? 0);
  const seconds = Number(match[4] ?? 0);
  if (hours > 23 || minutes > 59 || seconds > 59) return null;
  const magnitude = hours * 3600 + minutes * 60 + seconds;
  return match[1] === '+' ? magnitude : -magnitude;
}

function timestampWithTimeZoneMicroseconds(unixMicroseconds: bigint, precision: number): string {
  const date = floorDivide(unixMicroseconds, MICROSECONDS_PER_DAY);
  const time = unixMicroseconds - date * MICROSECONDS_PER_DAY;
  return formatTimestampString(date, time, precision);
}

function formatTimestampString(epochDays: bigint, timeMicroseconds: bigint, precision: number): string {
  const { year, month, day } = civilDateFromEpochDays(epochDays);
  const hours = timeMicroseconds / 3_600_000_000n;
  const minutes = timeMicroseconds / 60_000_000n % 60n;
  const seconds = timeMicroseconds / 1_000_000n % 60n;
  const fraction = (timeMicroseconds % 1_000_000n).toString().padStart(6, '0');
  const date = `${formatIsoYear(year)}-${month.toString().padStart(2, '0')}-${day.toString().padStart(2, '0')}`;
  const clock = [hours, minutes, seconds].map((part) => part.toString().padStart(2, '0')).join(':');
  return `${date}T${clock}${precision === 0 ? '' : `.${fraction.slice(0, precision)}`}Z`;
}

function formatTimeWithTimeZoneMicroseconds(microseconds: bigint, precision: number): string {
  const day = 86_400_000_000n;
  const normalized = ((microseconds % day) + day) % day;
  const wholeSeconds = normalized / 1_000_000n;
  const fraction = (normalized % 1_000_000n).toString().padStart(6, '0').slice(0, precision).replace(/0+$/u, '');
  const hours = wholeSeconds / 3600n;
  const minutes = wholeSeconds / 60n % 60n;
  const seconds = wholeSeconds % 60n;
  const clock = [hours, minutes, seconds].map((part) => part.toString().padStart(2, '0')).join(':');
  return `${clock}${fraction === '' ? '' : `.${fraction}`}Z`;
}

function finiteFloat(value: number): number | string {
  return Number.isFinite(value) ? value : String(value);
}

function dateToEpochDays(value: string): unknown {
  if (value === 'infinity') return POSTGRES_DATE_POSITIVE_INFINITY;
  if (value === '-infinity') return POSTGRES_DATE_NEGATIVE_INFINITY;
  const parsed = parseCalendarDateText(value);
  if (parsed === null) return value;
  const days = daysFromCivil(parsed.year, parsed.month, parsed.day);
  if (days < -2_147_483_648n || days > 2_147_483_647n) return value;
  return Number(days);
}

function parseTimeMicroseconds(value: string): bigint {
  const match = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?$/.exec(value);
  if (match === null || match[1] === undefined || match[2] === undefined || match[3] === undefined) {
    throw new Error(`Invalid PostgreSQL time value ${value}`);
  }
  const hours = BigInt(match[1]);
  const minutes = BigInt(match[2]);
  const seconds = BigInt(match[3]);
  const fraction = (match[4] ?? '').slice(0, 6).padEnd(6, '0');
  return ((hours * 60n + minutes) * 60n + seconds) * 1_000_000n + BigInt(fraction || '0');
}

function parseTimestampMicroseconds(value: string): bigint {
  const parsed = parseTimestampParts(value, false);
  if (parsed === null) throw new Error(`Invalid PostgreSQL timestamp value ${value}`);
  return parsed.localMicroseconds;
}

interface ParsedCalendarDate {
  readonly year: bigint;
  readonly month: number;
  readonly day: number;
}

interface ParsedTimestampText {
  readonly localMicroseconds: bigint;
  readonly offsetSeconds: number | null;
}

function parseCalendarDateText(value: string): ParsedCalendarDate | null {
  const match = /^([+-]?\d{1,7})-(\d{2})-(\d{2})(?:\s+(BC|AD))?$/i.exec(value.trim());
  if (match === null || match[1] === undefined || match[2] === undefined || match[3] === undefined) return null;
  const era = match[4]?.toUpperCase();
  return calendarDate(match[1], match[2], match[3], era);
}

function parseTimestampParts(value: string, withTimeZone: boolean): ParsedTimestampText | null {
  const match = withTimeZone
    ? /^([+-]?\d{1,7})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|[+-]\d{2}(?::?\d{2}(?::?\d{2})?)?)(?:\s+(BC|AD))?$/i.exec(value.trim())
    : /^([+-]?\d{1,7})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:\s+(BC|AD))?$/i.exec(value.trim());
  if (match === null || match[1] === undefined || match[2] === undefined || match[3] === undefined ||
    match[4] === undefined || match[5] === undefined || match[6] === undefined) return null;

  const eraIndex = withTimeZone ? 9 : 8;
  const date = calendarDate(match[1], match[2], match[3], match[eraIndex]?.toUpperCase());
  if (date === null) return null;

  const hour = BigInt(match[4]);
  const minute = BigInt(match[5]);
  const second = BigInt(match[6]);
  const fractionText = (match[7] ?? '').slice(0, 6).padEnd(6, '0');
  const fraction = BigInt(fractionText || '0');
  if (minute > 59n || second > 59n || hour > 24n ||
    (hour === 24n && (minute !== 0n || second !== 0n || fraction !== 0n))) return null;

  let epochDays = daysFromCivil(date.year, date.month, date.day);
  if (hour === 24n) epochDays += 1n;
  const localTime = hour === 24n
    ? 0n
    : ((hour * 60n + minute) * 60n + second) * 1_000_000n + fraction;
  const offsetIndex = withTimeZone ? 8 : -1;
  const offsetSeconds = withTimeZone && match[offsetIndex] !== undefined
    ? parseTimezoneOffset(match[offsetIndex]!)
    : null;
  if (withTimeZone && offsetSeconds === null) return null;
  return {
    localMicroseconds: epochDays * MICROSECONDS_PER_DAY + localTime,
    offsetSeconds,
  };
}

function calendarDate(
  yearValue: string,
  monthValue: string,
  dayValue: string,
  era: string | undefined,
): ParsedCalendarDate | null {
  const displayYear = BigInt(yearValue);
  const year = era === 'BC'
    ? 1n - (displayYear < 0n ? -displayYear : displayYear)
    : displayYear;
  const month = Number(monthValue);
  const day = Number(dayValue);
  if (month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month)) return null;
  return { year, month, day };
}

function daysInMonth(year: bigint, month: number): number {
  switch (month) {
    case 2:
      return isLeapYear(year) ? 29 : 28;
    case 4:
    case 6:
    case 9:
    case 11:
      return 30;
    default:
      return 31;
  }
}

function isLeapYear(year: bigint): boolean {
  return year % 4n === 0n && (year % 100n !== 0n || year % 400n === 0n);
}

function daysFromCivil(year: bigint, month: number, day: number): bigint {
  const monthValue = BigInt(month);
  const adjustedYear = year - (month <= 2 ? 1n : 0n);
  const era = floorDivide(adjustedYear, 400n);
  const yearOfEra = adjustedYear - era * 400n;
  const monthPrime = monthValue + (month > 2 ? -3n : 9n);
  const dayOfYear = (153n * monthPrime + 2n) / 5n + BigInt(day) - 1n;
  const dayOfEra = yearOfEra * 365n + yearOfEra / 4n - yearOfEra / 100n + dayOfYear;
  return era * 146_097n + dayOfEra - 719_468n;
}

function civilDateFromEpochDays(epochDays: bigint): ParsedCalendarDate {
  const shiftedDays = epochDays + 719_468n;
  const era = floorDivide(shiftedDays, 146_097n);
  const dayOfEra = shiftedDays - era * 146_097n;
  const yearOfEra = (dayOfEra - dayOfEra / 1_460n + dayOfEra / 36_524n - dayOfEra / 146_096n) / 365n;
  let year = yearOfEra + era * 400n;
  const dayOfYear = dayOfEra - (365n * yearOfEra + yearOfEra / 4n - yearOfEra / 100n);
  const monthPrime = (5n * dayOfYear + 2n) / 153n;
  const day = dayOfYear - (153n * monthPrime + 2n) / 5n + 1n;
  const month = monthPrime + (monthPrime < 10n ? 3n : -9n);
  year += month <= 2n ? 1n : 0n;
  return { year, month: Number(month), day: Number(day) };
}

function formatIsoYear(year: bigint): string {
  if (year >= 0n && year <= 9_999n) return year.toString().padStart(4, '0');
  if (year < 0n) return `-${(-year).toString().padStart(4, '0')}`;
  return `+${year}`;
}

function timestampInfinityValue(positive: boolean, precision: number): bigint {
  if (precision > 3) return positive ? INT64_MAX : INT64_MIN;
  return positive ? POSTGRES_TIMESTAMP_POSITIVE_INFINITY_MS : POSTGRES_TIMESTAMP_NEGATIVE_INFINITY_MS;
}

function timeValue(microseconds: bigint, precision: number): bigint | number {
  return precision > 3 ? microseconds : Number(microseconds / 1000n);
}

function timestampValue(unixMicroseconds: bigint, precision: number): bigint | number {
  if (precision > 3) return unixMicroseconds;
  return preciseInteger(floorDivide(unixMicroseconds, 1000n));
}

function preciseInteger(value: bigint): bigint | number {
  return value < BigInt(Number.MIN_SAFE_INTEGER) || value > BigInt(Number.MAX_SAFE_INTEGER)
    ? value
    : Number(value);
}

/** PostgreSQL intervals reach 178 million years, far beyond what int64 microseconds can hold. */
function clampInt64(value: bigint): bigint {
  return value > INT64_MAX ? INT64_MAX : value < INT64_MIN ? INT64_MIN : value;
}

function floorDivide(value: bigint, divisor: bigint): bigint {
  if (value >= 0n) return value / divisor;
  return -((-value + divisor - 1n) / divisor);
}
