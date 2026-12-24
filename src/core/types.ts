export type ChangeOperation = 'c' | 'u' | 'd' | 'r' | 't' | 'm';

export type JsonObject = Record<string, unknown>;

export interface PreciseDecimal {
  readonly scale: number;
  readonly value: Buffer;
}

export interface TransactionReference {
  readonly id: string;
  readonly total_order: number;
  readonly data_collection_order: number;
}

export interface PostgresSourceMetadata {
  readonly version: string;
  readonly connector: 'postgresql';
  readonly name: string;
  readonly ts_ms: number;
  readonly ts_us?: bigint;
  readonly ts_ns?: bigint;
  readonly snapshot: boolean | 'incremental';
  readonly db: string;
  readonly sequence: string | null;
  readonly schema?: string;
  readonly table?: string;
  readonly txId?: number | null;
  readonly lsn: bigint | null;
  readonly xmin: number | null;
  readonly origin?: string | null;
  readonly origin_lsn?: bigint | null;
}

export interface ChangeEnvelope<Row extends JsonObject = JsonObject> {
  readonly before: Row | null;
  readonly after: Row | null;
  readonly source: PostgresSourceMetadata;
  readonly op: ChangeOperation;
  readonly ts_ms: number;
  readonly ts_us?: bigint;
  readonly ts_ns?: bigint;
  readonly transaction?: TransactionReference | null;
}

export interface LogicalMessageEnvelope {
  readonly op: 'm';
  readonly ts_ms: number;
  readonly ts_us?: bigint;
  readonly ts_ns?: bigint;
  readonly source: PostgresSourceMetadata;
  readonly transaction?: TransactionReference | null;
  readonly message: {
    readonly prefix: string;
    readonly content: string;
  };
}

export interface TransactionCollectionCount {
  readonly data_collection: string;
  readonly event_count: number;
}

export interface TransactionBoundary {
  readonly status: 'BEGIN' | 'END';
  readonly id: string;
  readonly ts_ms: number;
  readonly event_count: number | null;
  readonly data_collections: readonly TransactionCollectionCount[] | null;
}

export interface HeartbeatEnvelope {
  readonly ts_ms: number;
}

export interface SchemaChangeColumnMetadata {
  readonly name: string;
  readonly jdbcType: number;
  readonly nativeType?: number | null;
  readonly typeName: string;
  readonly typeExpression?: string | null;
  readonly charsetName?: string | null;
  readonly length?: number | null;
  readonly scale?: number | null;
  readonly position: number;
  readonly optional?: boolean | null;
  readonly autoIncremented?: boolean | null;
  readonly generated?: boolean | null;
  readonly comment?: string | null;
  readonly defaultValueExpression?: string | null;
  readonly enumValues?: readonly string[] | null;
}

export interface SchemaChangeTableMetadata {
  readonly database: string;
  readonly name: string;
  readonly defaultCharsetName?: string | null;
  readonly primaryKeyColumnNames: readonly string[];
  readonly columns: readonly SchemaChangeColumnMetadata[];
  readonly comment?: string | null;
}

export interface SchemaChangeTableEntry {
  readonly type: 'CREATE' | 'ALTER' | 'DROP' | 'TRUNCATE';
  readonly database: string;
  readonly name: string;
  readonly id?: string;
  readonly table: SchemaChangeTableMetadata | null;
}

export interface SchemaChangeEnvelope {
  readonly source: PostgresSourceMetadata;
  readonly ts_ms: number;
  readonly databaseName: string | null;
  readonly schemaName?: string | null;
  readonly ddl?: string | null;
  readonly tableChanges: readonly SchemaChangeTableEntry[];
}

export type ChangeRecordValue<Row extends JsonObject = JsonObject> =
  | ChangeEnvelope<Row>
  | LogicalMessageEnvelope
  | TransactionBoundary
  | HeartbeatEnvelope
  | SchemaChangeEnvelope;

export interface ChangeRecord<Row extends JsonObject = JsonObject> {
  readonly topic: string;
  readonly key: JsonObject | null;
  readonly value: ChangeRecordValue<Row> | null;
  readonly headers?: Readonly<Record<string, unknown>>;
}

export interface ChangeRecordColumnMetadata {
  readonly name: string;
  readonly nativeType: number;
  readonly nativeTypeModifier: number;
  readonly jdbcType?: number;
  readonly typeName?: string;
  readonly typeExpression?: string;
  readonly length?: number | null;
  readonly scale?: number | null;
  readonly optional?: boolean;
  readonly hasDefaultValue?: boolean;
  readonly defaultValue?: unknown;
  readonly charsetName?: string | null;
  readonly comment?: string | null;
  /** Extension or user-defined type of the column, or of its elements when the column is an array. */
  readonly logicalType?: ChangeRecordLogicalType;
  readonly arrayElementType?: number;
  /** Type and modifier behind a domain; absent when the column does not use a domain. */
  readonly baseType?: number;
  readonly baseTypeModifier?: number;
  /** Labels of an enum column, in declaration order. */
  readonly enumValues?: readonly string[];
}

export type ChangeRecordLogicalType =
  | 'geometry'
  | 'geography'
  | 'enum'
  | 'hstore'
  | 'ltree'
  | 'vector'
  | 'halfvec'
  | 'sparsevec';

export interface ChangeRecordSchemaMetadata {
  readonly keyFields: readonly ChangeRecordColumnMetadata[];
  readonly valueFields: readonly ChangeRecordColumnMetadata[];
}

export interface CaptureBatch<Row extends JsonObject = JsonObject> {
  readonly records: readonly ChangeRecord<Row>[];
}
