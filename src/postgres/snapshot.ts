import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { optionalDependency } from '../core/optional-dependency.js';
import type { Client, TypeOverrides } from 'pg';
import type { ClientConfig, FieldDef } from 'pg';
import type { Pgoutput } from 'pg-logical-replication';
import { SourceError } from '../core/errors.js';
import type { ChangeEventSink } from '../core/sink.js';
import type {
  ChangeRecord,
  JsonObject,
  PostgresSourceMetadata,
  SchemaChangeColumnMetadata,
  SchemaChangeEnvelope,
  SchemaChangeTableMetadata,
} from '../core/types.js';
import type { NormalizedPostgresConnectorOptions, PostgresReplicaIdentityOverride } from './config.js';
import { dataCollectionId } from '../relational/topic-naming-strategy.js';
import type { PostgresConnectorLogger } from './logging.js';
import { configurePgClientSession, createPgClientConfig } from './config.js';
import {
  collectionName,
  lsnToBigInt,
  lsnToDecimal,
  processingTimestamp,
  quoteIdentifier,
  quoteLiteral,
} from './protocol.js';
import {
  createPostgresTextParser,
  POSTGRES_ARRAY_TYPE_OIDS,
  representPostgresBinaryValue,
  type PostgresTypeMappings,
} from './pgoutput.js';
import type { PgVectorKind } from './vector.js';
import { createPostgresColumnMatcher, filterPostgresRow, type PostgresColumnMatcher } from './column-filter.js';
import {
  attachChangeRecordSchemaMetadata,
  createPostgresRecordSchemaMetadata,
  describePostgresColumns,
  getPostgresSnapshotMarker,
  setPostgresSnapshotMarker,
  type PostgresSnapshotMarker,
  type PostgresTableDescription,
} from './record-schema-metadata.js';
import { postgresColumnDefault } from './default-value.js';
import { messageKeyColumnsFor } from './message-key.js';
import { DEBEZIUM_VERSION } from '../core/version.js';
import { createPostgresTableMatcher } from './table-filter.js';

const optionalPg = optionalDependency<typeof import('pg')>('pg');

interface ReplicaIdentityTableRow {
  readonly schema_name: string;
  readonly table_name: string;
  readonly replica_identity: string;
  readonly replica_index: string | null;
}

export interface ReplicaIdentityUpdateFailure {
  readonly table: string;
  readonly message: string;
}

export interface ReplicationSlot {
  readonly client?: Client;
  readonly consistentPoint: string;
  readonly snapshotName: string | null;
}

export interface PostgresSnapshotTransaction {
  readonly client: Client;
  readonly stoppingLsn: string;
  finish(commit: boolean): Promise<void>;
}

interface SlotRow {
  readonly consistent_point: string;
  readonly snapshot_name: string | null;
}

interface ReplicationSlotInfo {
  readonly slot_type: string;
  readonly plugin: string | null;
  readonly database: string | null;
  readonly active: boolean;
  readonly wal_status: string | null;
  readonly confirmed_flush_lsn: string | null;
  readonly failover?: boolean;
}

export type ReplicationSlotResumeState =
  | { readonly state: 'missing' }
  | {
    readonly state: 'available';
    readonly slotLsn?: string;
    readonly resumeLsn?: string;
    readonly slotAdvance?: 'completed' | 'unsupported' | 'forbidden';
  }
  | { readonly state: 'unavailable'; readonly reason: 'wal-lost' | 'slot-advanced' };

export interface PublicationTable {
  readonly schemaname: string;
  readonly tablename: string;
  readonly attnames: readonly string[] | null;
  readonly snapshotColumns?: readonly string[];
  readonly rowfilter: string | null;
  readonly relkind: string;
}

interface PostgresSchemaChangeColumnRow {
  readonly name: string;
  readonly position: number;
  readonly native_type: number;
  readonly type_name: string;
  readonly type_expression: string;
  readonly data_type: string;
  readonly length: number | null;
  readonly scale: number | null;
  readonly optional: boolean;
  readonly auto_incremented: boolean;
  readonly generated: boolean;
  readonly comment: string | null;
  readonly default_value_expression: string | null;
  readonly enum_values: readonly string[] | null;
  readonly table_comment: string | null;
}

interface PublicationInfo {
  readonly puballtables: boolean;
}

interface PublicationRelation {
  readonly schemaname: string;
  readonly tablename: string;
}

interface PublicationMembership extends PublicationRelation {
  readonly attnames: readonly string[] | null;
  readonly rowfilter: string | null;
  readonly hasColumnList: boolean;
}

interface PublicationSchema {
  readonly schemaname: string;
}

interface IndexColumn {
  readonly indexrelid: number;
  readonly name: string;
}

interface PublicationRelationColumn {
  readonly relation_oid: number;
  readonly replica_identity: string;
  readonly name: string;
  readonly type_oid: number;
  readonly type_mod: number;
  readonly type_schema: string;
  readonly type_name: string;
}

interface PostgresTypeRow {
  readonly oid: number;
  readonly typelem: number;
  readonly typbasetype: number;
  readonly typtypmod: number;
  readonly typcategory: string;
  readonly typdelim: string;
  readonly typname: string;
  readonly extension_name: string | null;
  readonly range_type_oid: number | null;
  readonly range_subtype_oid: number | null;
  readonly multirange_type_oid: number | null;
  readonly enum_labels: string | null;
}

interface PostgresColumnDetailsRow {
  readonly name: string;
  readonly type_oid: number;
  readonly type_mod: number;
  readonly optional: boolean;
  readonly default_expression: string | null;
}

const SNAPSHOT_RAW_TEXT_TYPE_OIDS = [
  20,
  700,
  701,
  1082,
  1083,
  1186,
  1114,
  114,
  27,
  28,
  29,
  5069,
  1184,
  1266,
  1790,
  194,
  3802,
  600,
  601,
  602,
  603,
  604,
  628,
  718,
  3614,
  3615,
  4072,
  2970,
  5038,
  ...POSTGRES_ARRAY_TYPE_OIDS,
];

function publicationTablesWithMetadataSql(): string {
  return `(SELECT publication_table.*, to_jsonb(publication_table) AS metadata
            FROM pg_catalog.pg_publication_tables AS publication_table)`;
}

function publicationRelationsWithMetadataSql(): string {
  return `(SELECT publication_relation.*, to_jsonb(publication_relation) AS metadata
            FROM pg_catalog.pg_publication_rel AS publication_relation)`;
}

function publicationAttnamesExpression(alias: string): string {
  return `CASE WHEN jsonb_typeof(${alias}.metadata->'attnames') = 'array'
               THEN ARRAY(SELECT jsonb_array_elements_text(${alias}.metadata->'attnames'))
               ELSE NULL::text[] END`;
}

function publicationRowFilterExpression(alias: string): string {
  return `${alias}.metadata->>'rowfilter'`;
}

function publicationSnapshotColumnsExpression(publicationAlias: string, relationAlias: string): string {
  const attnames = publicationAttnamesExpression(publicationAlias);
  return `COALESCE(${attnames}, ARRAY(
    SELECT column_attribute.attname::text
      FROM pg_catalog.pg_attribute AS column_attribute
     WHERE column_attribute.attrelid = ${relationAlias}.oid
       AND column_attribute.attnum > 0
       AND NOT column_attribute.attisdropped
     ORDER BY column_attribute.attnum
  ), ARRAY[]::text[])`;
}

function publicationHasColumnListExpression(alias: string): string {
  return `COALESCE(${alias}.metadata ? 'prattrs' AND ${alias}.metadata->'prattrs' <> 'null'::jsonb, false)`;
}

export async function preparePublication(options: NormalizedPostgresConnectorOptions): Promise<void> {
  if (options.pluginName === 'decoderbufs') return;
  const client = new optionalPg.Client(createPgClientConfig(options.connection));
  try {
    await client.connect();
    await configurePgClientSession(client);
    const result = await client.query<PublicationInfo>(
      'SELECT puballtables FROM pg_catalog.pg_publication WHERE pubname = $1',
      [options.publicationName],
    );
    const publication = result.rows[0];
    if (publication === undefined) {
      await createPublication(client, options);
      return;
    }
    if (options.publicationAutoCreateMode !== 'filtered') return;
    if (publication.puballtables) {
      throw new SourceError(
        `PostgreSQL publication ${options.publicationName} includes all tables and cannot be synchronized in filtered mode`,
      );
    }

    const desiredTables = mergePublicationRelations(
      await loadFilteredPublicationTables(client, options),
      await loadSignalDataCollectionTables(client, options),
    );
    const publicationName = quoteIdentifier(options.publicationName);
    let schemaMembershipRows: readonly PublicationSchema[] = [];
    const schemaMembershipCatalog = await client.query<{ available: boolean }>(
      `SELECT to_regclass('pg_catalog.pg_publication_namespace') IS NOT NULL AS available`,
    );
    if (schemaMembershipCatalog.rows[0]?.available === true) {
      const schemaMembership = await client.query<PublicationSchema>(
        `SELECT n.nspname AS schemaname
           FROM pg_catalog.pg_publication_namespace AS pn
           JOIN pg_catalog.pg_publication AS p ON p.oid = pn.pnpubid
           JOIN pg_catalog.pg_namespace AS n ON n.oid = pn.pnnspid
          WHERE p.pubname = $1
          ORDER BY n.nspname`,
        [options.publicationName],
      );
      schemaMembershipRows = schemaMembership.rows;
    }

    if (desiredTables.length === 0) {
      const directMembership = await client.query<PublicationRelation>(
        `SELECT n.nspname AS schemaname, c.relname AS tablename
           FROM pg_catalog.pg_publication_rel AS pr
           JOIN pg_catalog.pg_publication AS p ON p.oid = pr.prpubid
           JOIN pg_catalog.pg_class AS c ON c.oid = pr.prrelid
           JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
          WHERE p.pubname = $1
          ORDER BY n.nspname, c.relname`,
        [options.publicationName],
      );
      const dropObjects = [
        ...directMembership.rows.map(
          (table) => `TABLE ONLY ${quoteIdentifier(table.schemaname)}.${quoteIdentifier(table.tablename)}`,
        ),
        ...schemaMembershipRows.map((schema) => `TABLES IN SCHEMA ${quoteIdentifier(schema.schemaname)}`),
      ];
      if (dropObjects.length > 0) {
        await client.query(`ALTER PUBLICATION ${publicationName} DROP ${dropObjects.join(', ')}`);
      }
      return;
    }

    const current = await client.query<PublicationMembership>(
      `SELECT p.schemaname, p.tablename,
              ${publicationAttnamesExpression('p')} AS attnames,
              ${publicationRowFilterExpression('p')} AS rowfilter,
              ${publicationHasColumnListExpression('pr')} AS "hasColumnList"
         FROM ${publicationTablesWithMetadataSql()} AS p
         JOIN pg_catalog.pg_publication AS pub ON pub.pubname = p.pubname
         JOIN pg_catalog.pg_namespace AS n ON n.nspname = p.schemaname
         JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid AND c.relname = p.tablename
         LEFT JOIN ${publicationRelationsWithMetadataSql()} AS pr ON pr.prpubid = pub.oid AND pr.prrelid = c.oid
        WHERE p.pubname = $1
        ORDER BY p.schemaname, p.tablename`,
      [options.publicationName],
    );
    if (schemaMembershipRows.length === 0 && samePublicationTables(current.rows, desiredTables)) return;
    const currentByTable = new Map(
      current.rows.map((table) => [tableIdentity(table.schemaname, table.tablename), table]),
    );
    const tableList = desiredTables
      .map((table) => {
        const membership = currentByTable.get(tableIdentity(table.schemaname, table.tablename));
        const tableName = `${quoteIdentifier(table.schemaname)}.${quoteIdentifier(table.tablename)}`;
        let columnList = '';
        if (membership?.hasColumnList === true) {
          const columns = membership.attnames;
          if (columns === null || columns.length === 0) {
            throw new SourceError(
              `Could not preserve the PostgreSQL column list for ${table.schemaname}.${table.tablename}`,
            );
          }
          columnList = ` (${columns.map(quoteIdentifier).join(', ')})`;
        }
        const rowFilter = membership?.rowfilter;
        const whereClause = rowFilter === undefined || rowFilter === null ? '' : ` WHERE (${rowFilter})`;
        return `${tableName}${columnList}${whereClause}`;
      })
      .join(', ');
    await client.query(
      `ALTER PUBLICATION ${publicationName} SET TABLE ${tableList}`,
    );
  } catch (error) {
    if (error instanceof SourceError) throw error;
    throw new SourceError(`Could not prepare PostgreSQL publication ${options.publicationName}`, { cause: error });
  } finally {
    await client.end().catch(() => undefined);
  }
}

export async function applyReplicaIdentityOverrides(
  options: NormalizedPostgresConnectorOptions,
): Promise<readonly ReplicaIdentityUpdateFailure[]> {
  const overrides = options.replicaIdentityOverrides;
  if (overrides.length === 0) return [];
  const matchesTable = createPostgresTableMatcher(options);
  const client = new optionalPg.Client(createPgClientConfig(options.connection));
  try {
    await client.connect();
    await configurePgClientSession(client);
    const result = await client.query<ReplicaIdentityTableRow>(
      `SELECT namespace.nspname AS schema_name, relation.relname AS table_name,
              relation.relreplident AS replica_identity, replica_index.relname AS replica_index
         FROM pg_catalog.pg_class AS relation
         JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = relation.relnamespace
         LEFT JOIN pg_catalog.pg_index AS identity_index
           ON identity_index.indrelid = relation.oid AND identity_index.indisreplident
         LEFT JOIN pg_catalog.pg_class AS replica_index ON replica_index.oid = identity_index.indexrelid
        WHERE relation.relkind IN ('r', 'p')
        ORDER BY namespace.nspname, relation.relname`,
    );
    const failures: ReplicaIdentityUpdateFailure[] = [];
    for (const table of result.rows) {
      const schema = table.schema_name;
      const name = table.table_name;
      const fullyQualifiedName = `${schema}.${name}`;
      if (schema.toLowerCase() === 'pg_catalog' || schema.toLowerCase() === 'information_schema' ||
        schema.startsWith('pg_temp') || name.toLowerCase() === 'spatial_ref_sys' || !matchesTable(schema, name)) {
        continue;
      }
      const matchingOverrides = overrides.filter((override) => override.pattern.test(fullyQualifiedName));
      if (matchingOverrides.length > 1) {
        failures.push({ table: fullyQualifiedName, message: 'More than one replica identity pattern matched this table' });
        continue;
      }
      const override = matchingOverrides[0];
      if (override === undefined) continue;
      const currentMatchesDesired = override.mode === 'INDEX'
        ? table.replica_identity === 'i' && table.replica_index === override.indexName
        : table.replica_identity === ({ DEFAULT: 'd', FULL: 'f', NOTHING: 'n' } as const)[override.mode];
      if (currentMatchesDesired) continue;
      const desiredIdentity = replicaIdentitySql(override);
      try {
        await client.query(
          `ALTER TABLE ${quoteIdentifier(schema)}.${quoteIdentifier(name)} REPLICA IDENTITY ${desiredIdentity}`,
        );
      } catch (error) {
        failures.push({
          table: fullyQualifiedName,
          message: error instanceof Error ? error.message : String(error),
        });
      }
    }
    return failures;
  } catch (error) {
    if (error instanceof SourceError) throw error;
    throw new SourceError('Could not determine captured PostgreSQL tables for replica identity overrides', {
      cause: error,
    });
  } finally {
    await client.end().catch(() => undefined);
  }
}

function replicaIdentitySql(override: PostgresReplicaIdentityOverride): string {
  if (override.mode !== 'INDEX') return override.mode;
  if (override.indexName === undefined) throw new SourceError('Replica identity INDEX mapping is missing an index name');
  return `USING INDEX ${quoteIdentifier(override.indexName)}`;
}

async function createPublication(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
): Promise<void> {
  const publicationName = quoteIdentifier(options.publicationName);
  const withClause = options.publishViaPartitionRoot ? ' WITH (publish_via_partition_root = true)' : '';
  switch (options.publicationAutoCreateMode) {
    case 'disabled':
      throw new SourceError(`PostgreSQL publication ${options.publicationName} does not exist`);
    case 'all-tables':
      await client.query(`CREATE PUBLICATION ${publicationName} FOR ALL TABLES${withClause}`);
      return;
    case 'filtered': {
      const tables = mergePublicationRelations(
        await loadFilteredPublicationTables(client, options),
        await loadSignalDataCollectionTables(client, options),
      );
      if (tables.length === 0) {
        throw new SourceError(
          `No PostgreSQL tables match the filters for publication ${options.publicationName}`,
        );
      }
      const tableList = tables
        .map((table) => `${quoteIdentifier(table.schemaname)}.${quoteIdentifier(table.tablename)}`)
        .join(', ');
      await client.query(`CREATE PUBLICATION ${publicationName} FOR TABLE ${tableList}${withClause}`);
      return;
    }
    case 'no-tables':
      await client.query(`CREATE PUBLICATION ${publicationName}${withClause}`);
      return;
  }
}

async function loadFilteredPublicationTables(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
): Promise<readonly PublicationRelation[]> {
  const result = await client.query<PublicationRelation>(
    `SELECT n.nspname AS schemaname, c.relname AS tablename
       FROM pg_catalog.pg_class AS c
       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
      WHERE c.relkind IN ('r', 'p')
        AND c.relpersistence = 'p'
        AND n.nspname NOT IN ('pg_catalog', 'information_schema')
        AND n.nspname !~ '^pg_(toast|temp)(_|$)'
      ORDER BY n.nspname, c.relname`,
  );
  const matchesTable = createPostgresTableMatcher(options);
  return result.rows.filter((table) => matchesTable(table.schemaname, table.tablename));
}

async function loadSignalDataCollectionTables(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
): Promise<readonly PublicationRelation[]> {
  const tables: PublicationRelation[] = [];
  for (const collection of options.signalDataCollections) {
    const result = await client.query<PublicationRelation>(
      `SELECT n.nspname AS schemaname, c.relname AS tablename
         FROM pg_catalog.pg_class AS c
         JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
          AND c.relkind IN ('r', 'p') AND c.relpersistence = 'p'`,
      [collection.schema, collection.table],
    );
    const table = result.rows[0];
    if (table === undefined) {
      throw new SourceError(`PostgreSQL signal data collection '${collection.identifier}' was not found`);
    }
    tables.push(table);
  }
  return Object.freeze(tables);
}

function mergePublicationRelations(
  ...groups: readonly (readonly PublicationRelation[])[]
): readonly PublicationRelation[] {
  const byIdentity = new Map<string, PublicationRelation>();
  for (const relation of groups.flat()) byIdentity.set(tableIdentity(relation.schemaname, relation.tablename), relation);
  return Object.freeze([...byIdentity.values()].sort((left, right) =>
    left.schemaname.localeCompare(right.schemaname) || left.tablename.localeCompare(right.tablename)));
}

function samePublicationTables(
  current: readonly PublicationRelation[],
  desired: readonly PublicationRelation[],
): boolean {
  if (current.length !== desired.length) return false;
  const names = new Set(current.map((table) => tableIdentity(table.schemaname, table.tablename)));
  return desired.every((table) => names.has(tableIdentity(table.schemaname, table.tablename)));
}

export async function createReplicationSlot(
  options: NormalizedPostgresConnectorOptions,
  exportSnapshot: boolean,
  serverVersion: number,
): Promise<ReplicationSlot> {
  const client = new optionalPg.Client({
    ...createPgClientConfig(options.connection),
    replication: 'database',
  } as ClientConfig & { replication: 'database' });
  try {
    await client.connect();
    await configurePgClientSession(client);
    const snapshotOption = serverVersion < 100_000
      ? ''
      : options.slotFailover
        ? ` (SNAPSHOT '${exportSnapshot ? 'export' : 'nothing'}', FAILOVER true)`
        : exportSnapshot ? ' EXPORT_SNAPSHOT' : ' NOEXPORT_SNAPSHOT';
    const result = await client.query<SlotRow>(
      `CREATE_REPLICATION_SLOT ${quoteIdentifier(options.slotName)} LOGICAL ${quoteIdentifier(options.pluginName)}${snapshotOption}`,
    );
    const row = result.rows[0];
    if (row === undefined || typeof row.consistent_point !== 'string') {
      throw new SourceError('PostgreSQL did not return the new replication slot position');
    }
    if (exportSnapshot && typeof row.snapshot_name !== 'string') {
      throw new SourceError('PostgreSQL did not export a snapshot for the replication slot');
    }
    return {
      client,
      consistentPoint: row.consistent_point,
      snapshotName: row.snapshot_name,
    };
  } catch (error) {
    await client.end().catch(() => undefined);
    if (error instanceof SourceError) throw error;
    throw new SourceError(`Could not create PostgreSQL replication slot ${options.slotName}`, { cause: error });
  }
}

export async function closeReplicationSlotConnection(slot: ReplicationSlot): Promise<void> {
  if (slot.client === undefined) return;
  await slot.client.end().catch((error: unknown) => {
    throw new SourceError('Could not close the replication slot connection', { cause: error });
  });
}

/**
 * Returns a WAL position for which every earlier commit is visible to transactions that start from now on. A commit has
 * its position before other sessions can see it, so this waits for the transactions that were open at that position, as
 * PostgreSQL does when it creates a slot.
 */
export async function visibleWalPosition(
  options: NormalizedPostgresConnectorOptions,
  serverVersion: number,
  signal?: AbortSignal,
): Promise<string> {
  const client = new optionalPg.Client(createPgClientConfig(options.connection));
  try {
    await client.connect();
    await configurePgClientSession(client);
    const position = serverVersion >= 100_000
      ? '(CASE WHEN pg_catalog.pg_is_in_recovery() THEN pg_catalog.pg_last_wal_replay_lsn() ELSE pg_catalog.pg_current_wal_lsn() END)'
      : 'pg_catalog.pg_current_xlog_location()';
    // Two statements: within one, PostgreSQL would list the open transactions before it reads the position.
    const lsn = (await client.query<{ readonly lsn: string | null }>(`SELECT ${position}::text AS lsn`)).rows[0]?.lsn;
    if (typeof lsn !== 'string') throw new SourceError('PostgreSQL did not return its WAL position');
    const next = (await client.query<{ readonly next: string }>(
      'SELECT pg_catalog.txid_snapshot_xmax(pg_catalog.txid_current_snapshot())::text AS next',
    )).rows[0]!.next;
    while (true) {
      throwIfAborted(signal);
      const oldest = (await client.query<{ readonly oldest: string }>(
        'SELECT pg_catalog.txid_snapshot_xmin(pg_catalog.txid_current_snapshot())::text AS oldest',
      )).rows[0]!.oldest;
      if (BigInt(oldest) >= BigInt(next)) return lsn;
      await delay(100, undefined, { signal }).catch(() => undefined);
    }
  } catch (error) {
    if (error instanceof SourceError || signal?.aborted === true) throw error;
    throw new SourceError('Could not read the PostgreSQL WAL position', { cause: error });
  } finally {
    await client.end().catch(() => undefined);
  }
}

export async function beginPostgresSnapshotTransaction(
  options: NormalizedPostgresConnectorOptions,
  serverVersion: number,
  signal?: AbortSignal,
): Promise<PostgresSnapshotTransaction> {
  throwIfAborted(signal);
  const client = new optionalPg.Client({
    ...createPgClientConfig(options.connection),
    types: createPostgresSnapshotTypeOverrides(),
  });
  let abortableClient: AbortableClient | null = null;
  let transactionOpen = false;
  let finished = false;
  try {
    await client.connect();
    abortableClient = abortClientOnSignal(client, signal);
    throwIfAborted(signal);
    await configurePgClientSession(client);
    throwIfAborted(signal);
    const deferrable = options.snapshotIsolationMode === 'serializable' ? ' DEFERRABLE' : '';
    await client.query(
      `BEGIN ISOLATION LEVEL ${snapshotIsolationSql(options.snapshotIsolationMode)} READ ONLY${deferrable}`,
    );
    transactionOpen = true;
    throwIfAborted(signal);
    const currentLsn = serverVersion >= 100_000
      ? '(CASE WHEN pg_catalog.pg_is_in_recovery() THEN pg_catalog.pg_last_wal_receive_lsn() ELSE pg_catalog.pg_current_wal_lsn() END)'
      : 'pg_catalog.pg_current_xlog_location()';
    const position = (await client.query<{ readonly lsn: string }>(
      `SELECT pg_catalog.txid_current_snapshot()::text AS snapshot, ${currentLsn}::text AS lsn`,
    )).rows[0]?.lsn;
    if (typeof position !== 'string') throw new SourceError('PostgreSQL did not return a snapshot WAL position');
    throwIfAborted(signal);
    return {
      client,
      stoppingLsn: position,
      finish: async (commit: boolean): Promise<void> => {
        if (finished) return;
        finished = true;
        abortableClient?.removeAbortListener();
        let failure: unknown;
        if (transactionOpen) {
          try {
            await client.query(commit ? 'COMMIT' : 'ROLLBACK');
            transactionOpen = false;
          } catch (error) {
            failure = error;
            await client.query('ROLLBACK').catch(() => undefined);
            transactionOpen = false;
          }
        }
        await (abortableClient?.close() ?? client.end().catch(() => undefined));
        if (failure !== undefined) {
          throw new SourceError('Could not finish the PostgreSQL snapshot transaction', { cause: failure });
        }
      },
    };
  } catch (error) {
    if (transactionOpen) await client.query('ROLLBACK').catch(() => undefined);
    abortableClient?.removeAbortListener();
    await (abortableClient?.close() ?? client.end().catch(() => undefined));
    if (error instanceof SourceError) throw error;
    throw new SourceError('Could not open the PostgreSQL snapshot transaction', { cause: error });
  }
}

export async function snapshotPublication(
  options: NormalizedPostgresConnectorOptions,
  slot: ReplicationSlot,
  sink: ChangeEventSink,
  signal?: AbortSignal,
  logger?: PostgresConnectorLogger,
  snapshotData = true,
  snapshotSchema = true,
  snapshotTransaction?: PostgresSnapshotTransaction,
): Promise<ReadonlyMap<string, readonly string[]>> {
  throwIfAborted(signal);
  const ownsClient = snapshotTransaction === undefined;
  const client = snapshotTransaction?.client ?? new optionalPg.Client({
    ...createPgClientConfig(options.connection),
    types: createPostgresSnapshotTypeOverrides(),
  });
  let abortableClient: AbortableClient | null = null;
  let transactionOpen = false;
  let slotConnectionClosed = !ownsClient;
  try {
    if (ownsClient) {
      await client.connect();
      abortableClient = abortClientOnSignal(client, signal);
      throwIfAborted(signal);
      await configurePgClientSession(client);
      throwIfAborted(signal);
      const importsSnapshot = options.snapshotIsolationMode === 'serializable' ||
        options.snapshotIsolationMode === 'repeatable-read';
      // Replication-slot snapshots can be imported at repeatable read isolation.
      const isolationMode = importsSnapshot ? 'repeatable-read' : options.snapshotIsolationMode;
      await client.query(`BEGIN ISOLATION LEVEL ${snapshotIsolationSql(isolationMode)} READ ONLY`);
      transactionOpen = true;
      throwIfAborted(signal);
      if (importsSnapshot) {
        if (slot.snapshotName === null) throw new SourceError('The replication slot has no exported snapshot');
        await client.query(`SET TRANSACTION SNAPSHOT ${quoteLiteral(slot.snapshotName)}`);
      }
      await closeReplicationSlotConnection(slot);
      slotConnectionClosed = true;
    }

    throwIfAborted(signal);
    const publicationRows = options.pluginName === 'decoderbufs'
      ? (await client.query<PublicationTable>({
        text: `SELECT n.nspname AS schemaname, c.relname AS tablename,
                NULL::text[] AS attnames,
                ARRAY(
                  SELECT a.attname::text
                    FROM pg_catalog.pg_attribute AS a
                   WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                   ORDER BY a.attnum
                ) AS "snapshotColumns",
                NULL::text AS rowfilter, c.relkind
           FROM pg_catalog.pg_class AS c
           JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
          WHERE c.relkind IN ('r', 'p') AND c.relpersistence = 'p'
            AND n.nspname NOT IN ('pg_catalog', 'information_schema')
            AND n.nspname !~ '^pg_(toast|temp)(_|$)'
          ORDER BY n.nspname, c.relname`,
        types: optionalPg.types,
      })).rows
      : (await client.query<PublicationTable>({
        text: `SELECT p.schemaname, p.tablename,
                ${publicationAttnamesExpression('p')} AS attnames,
                ${publicationSnapshotColumnsExpression('p', 'c')} AS "snapshotColumns",
                ${publicationRowFilterExpression('p')} AS rowfilter, c.relkind
           FROM ${publicationTablesWithMetadataSql()} AS p
           JOIN pg_catalog.pg_class AS c ON c.relname = p.tablename
           JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace AND n.nspname = p.schemaname
          WHERE p.pubname = $1
          ORDER BY p.schemaname, p.tablename`,
        values: [options.publicationName],
        types: optionalPg.types,
      })).rows;
    if (options.pluginName === 'pgoutput' && publicationRows.length === 0) {
      await assertPublicationExists(client, options.publicationName);
    }
    const matchesTable = createPostgresTableMatcher(options);
    const matchesSnapshotCollection = createPostgresTableMatcher({ tableIncludeList: options.snapshotIncludeCollectionList });
    const capturedTables = publicationRows.filter((table) =>
      matchesTable(table.schemaname, table.tablename) &&
      matchesSnapshotCollection(table.schemaname, table.tablename));
    if (options.snapshotLockingMode === 'shared' && capturedTables.length > 0) {
      logger?.({
        level: 'info',
        message: `Locking ${capturedTables.length} publication tables while reading snapshot metadata`,
      });
      await lockSnapshotTables(client, capturedTables, options.snapshotLockTimeoutMs, signal);
    }

    const snapshotTime = processingTimestamp();
    const snapshotLsn = lsnToDecimal(slot.consistentPoint);
    const tableKeys = new Map<string, readonly string[]>();
    const columnMatcher = createPostgresColumnMatcher(options.columnIncludeList, options.columnExcludeList);
    const snapshotSource = (schema: string, table: string): PostgresSourceMetadata => ({
      version: DEBEZIUM_VERSION,
      connector: 'postgresql',
      name: options.topicPrefix,
      ts_ms: snapshotTime.ts_ms,
      ts_us: snapshotTime.ts_us,
      ts_ns: snapshotTime.ts_ns,
      snapshot: true,
      db: options.connection.database,
      sequence: JSON.stringify([null, snapshotLsn]),
      schema,
      table,
      txId: null,
      lsn: lsnToBigInt(slot.consistentPoint),
      xmin: null,
      origin: null,
      origin_lsn: null,
    });

    const writer = new SnapshotRecordWriter(sink);
    for (let index = 0; index < capturedTables.length; index++) {
      if (signal?.aborted) throw signal.reason ?? new Error('Capture was stopped');
      const table = capturedTables[index];
      if (table === undefined) continue;
      const publishedKeys = await loadTableKeyColumns(
        client,
        table.schemaname,
        table.tablename,
        table.snapshotColumns ?? table.attnames,
      );
      tableKeys.set(tableIdentity(table.schemaname, table.tablename), publishedKeys);
      const tableName = `${table.schemaname}.${table.tablename}`;
      logger?.({ level: 'info', message: `Snapshotting ${tableName}` });
      if (options.includeSchemaChanges && snapshotSchema) {
        const schemaTable = await loadPostgresSchemaChangeTable(
          client,
          options,
          table,
          table.snapshotColumns ?? table.attnames ?? [],
          publishedKeys,
        );
        const source = snapshotSource(table.schemaname, table.tablename);
        const schemaChange: SchemaChangeEnvelope = {
          source,
          ts_ms: snapshotTime.ts_ms,
          databaseName: options.connection.database,
          schemaName: table.schemaname,
          ddl: null,
          tableChanges: [{
            type: 'CREATE',
            id: `${options.connection.database}.${table.schemaname}.${table.tablename}`,
            database: options.connection.database,
            name: table.tablename,
            table: schemaTable,
          }],
        };
        await sink.writeBatch([{
          topic: options.topicNamingStrategy.schemaChangeTopic(),
          key: { databaseName: options.connection.database },
          value: schemaChange,
        }]);
      }
      if (!snapshotData) {
        logger?.({ level: 'info', message: `Read schema for ${tableName} without copying rows` });
        continue;
      }
      const rowsCopied = await snapshotTable(
        client,
        options,
        table,
        table.snapshotColumns ?? table.attnames ?? [],
        publishedKeys,
        snapshotSource(table.schemaname, table.tablename),
        writer,
        index,
        columnMatcher,
        signal,
        (rowsCopied) => logger?.({
          level: 'info',
          message: `Snapshot copied ${rowsCopied} rows so far from ${tableName}`,
        }),
      );
      logger?.({ level: 'info', message: `Snapshotted ${rowsCopied} rows from ${tableName}` });
    }
    await writer.endSnapshot();
    if (snapshotTransaction !== undefined) {
      await snapshotTransaction.finish(true);
    } else {
      await client.query('COMMIT');
      transactionOpen = false;
    }
    return tableKeys;
  } catch (error) {
    if (transactionOpen) await client.query('ROLLBACK').catch(() => undefined);
    if (snapshotTransaction !== undefined) await snapshotTransaction.finish(false).catch(() => undefined);
    if (error instanceof SourceError) throw error;
    throw new SourceError('PostgreSQL initial snapshot failed', { cause: error });
  } finally {
    abortableClient?.removeAbortListener();
    if (!slotConnectionClosed) await closeReplicationSlotConnection(slot);
    if (ownsClient) {
      await (abortableClient?.close() ?? client.end().catch(() => undefined));
    }
  }
}

async function loadPostgresSchemaChangeTable(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
  table: PublicationTable,
  publishedColumns: readonly string[],
  primaryKeyColumnNames: readonly string[],
): Promise<SchemaChangeTableMetadata> {
  const columns = await client.query<PostgresSchemaChangeColumnRow>(
    `SELECT a.attname AS name,
            a.attnum::int AS position,
            t.oid::int AS native_type,
            t.typname AS type_name,
            pg_catalog.format_type(a.atttypid, a.atttypmod) AS type_expression,
            info.data_type AS data_type,
            COALESCE(info.character_maximum_length, info.numeric_precision)::int AS length,
            COALESCE(info.numeric_scale, info.datetime_precision)::int AS scale,
            NOT a.attnotnull AS optional,
            (COALESCE(to_json(a)->>'attidentity', '') <> '' OR
             COALESCE(pg_catalog.pg_get_expr(ad.adbin, ad.adrelid), '') LIKE 'nextval(%') AS auto_incremented,
            COALESCE(to_json(a)->>'attgenerated', '') <> '' AS generated,
            CASE WHEN $4::boolean THEN pg_catalog.col_description(c.oid, a.attnum) ELSE NULL END AS comment,
            pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) AS default_value_expression,
            CASE WHEN t.typtype = 'e' THEN ARRAY(
              SELECT enum.enumlabel
                FROM pg_catalog.pg_enum AS enum
               WHERE enum.enumtypid = t.oid
               ORDER BY enum.enumsortorder
            ) ELSE NULL END AS enum_values,
            CASE WHEN $4::boolean THEN pg_catalog.obj_description(c.oid, 'pg_class') ELSE NULL END AS table_comment
       FROM pg_catalog.pg_class AS c
       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
       JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
       JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
       JOIN information_schema.columns AS info
         ON info.table_schema = n.nspname AND info.table_name = c.relname AND info.column_name = a.attname
       LEFT JOIN pg_catalog.pg_attrdef AS ad ON ad.adrelid = c.oid AND ad.adnum = a.attnum
      WHERE n.nspname = $1 AND c.relname = $2
        AND a.attnum > 0 AND NOT a.attisdropped
        AND ($3::text[] IS NULL OR a.attname = ANY($3::text[]))
      ORDER BY a.attnum`,
    [
      table.schemaname,
      table.tablename,
      publishedColumns.length === 0 ? null : [...publishedColumns],
      options.includeSchemaComments,
    ],
  );
  const tableComment = columns.rows[0]?.table_comment ?? null;
  const schemaColumns: SchemaChangeColumnMetadata[] = columns.rows.map((column) => ({
    name: column.name,
    jdbcType: postgresJdbcType(column.data_type, column.type_name),
    nativeType: column.native_type,
    typeName: column.type_name,
    typeExpression: column.type_expression,
    charsetName: null,
    length: column.length,
    scale: column.scale,
    position: column.position,
    optional: column.optional,
    autoIncremented: column.auto_incremented,
    generated: column.generated,
    comment: column.comment,
    defaultValueExpression: column.default_value_expression,
    enumValues: column.enum_values,
  }));
  return {
    database: options.connection.database,
    name: table.tablename,
    defaultCharsetName: null,
    primaryKeyColumnNames: [...primaryKeyColumnNames],
    columns: schemaColumns,
    comment: tableComment,
  };
}

function postgresJdbcType(dataType: string, typeName: string): number {
  if (dataType === 'ARRAY') return 2003;
  switch (typeName) {
    case 'int8': return -5;
    case 'int4': return 4;
    case 'int2': return 5;
    case 'bool': return 16;
    case 'float4': return 7;
    case 'float8': return 8;
    case 'numeric':
    case 'money': return 2;
    case 'varchar': return 12;
    case 'bpchar': return 1;
    case 'text': return 12;
    case 'bit': return -7;
    case 'varbit': return -7;
    case 'bytea': return -2;
    case 'date': return 91;
    case 'time': return 92;
    case 'timetz': return 2013;
    case 'timestamp': return 93;
    case 'timestamptz': return 2014;
    case 'xml': return 2009;
    default:
      switch (dataType.toLowerCase()) {
        case 'smallint': return 5;
        case 'integer': return 4;
        case 'bigint': return -5;
        case 'boolean': return 16;
        case 'real': return 7;
        case 'double precision': return 8;
        case 'numeric': return 2;
        case 'character': return 1;
        case 'character varying':
        case 'text': return 12;
        case 'bytea': return -2;
        case 'date': return 91;
        case 'time without time zone': return 92;
        case 'time with time zone': return 2013;
        case 'timestamp without time zone': return 93;
        case 'timestamp with time zone': return 2014;
        case 'xml': return 2009;
        default: return 1111;
      }
  }
}

function snapshotIsolationSql(mode: NormalizedPostgresConnectorOptions['snapshotIsolationMode']): string {
  switch (mode) {
    case 'serializable':
      return 'SERIALIZABLE';
    case 'repeatable-read':
      return 'REPEATABLE READ';
    case 'read-committed':
      return 'READ COMMITTED';
    case 'read-uncommitted':
      return 'READ UNCOMMITTED';
  }
}

async function lockSnapshotTables(
  client: Client,
  tables: readonly PublicationTable[],
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<void> {
  throwIfAborted(signal);
  await client.query(`SET LOCAL lock_timeout = '${timeoutMs}ms'`);
  for (const table of tables) {
    throwIfAborted(signal);
    const qualifiedTable = `${quoteIdentifier(table.schemaname)}.${quoteIdentifier(table.tablename)}`;
    await client.query(`LOCK TABLE ${qualifiedTable} IN ACCESS SHARE MODE`);
  }
}

async function snapshotTable(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
  table: PublicationTable,
  publishedColumns: readonly string[],
  keys: readonly string[],
  source: PostgresSourceMetadata,
  writer: SnapshotRecordWriter,
  tableIndex: number,
  columnMatcher: PostgresColumnMatcher,
  signal?: AbortSignal,
  onProgress?: (rowsCopied: number) => void,
): Promise<number> {
  throwIfAborted(signal);
  const qualifiedTable = `${quoteIdentifier(table.schemaname)}.${quoteIdentifier(table.tablename)}`;
  const columns = publishedColumns.length === 0
    ? '1 AS "__debezium_snapshot_empty_row__"'
    : publishedColumns.map(quoteIdentifier).join(', ');
  const filter = table.rowfilter === null ? '' : ` WHERE (${table.rowfilter})`;
  const override = options.snapshotSelectStatementOverrides[`${table.schemaname}.${table.tablename}`];
  const rowSource = override === undefined
    ? `${table.relkind === 'p' ? '' : 'ONLY '}${qualifiedTable}`
    : `(${override.trim().replace(/;$/, '')}) AS ${quoteIdentifier(table.tablename)}`;
  const orderBy = keys.length === 0
    ? ''
    : ` ORDER BY ${keys.map((key) => quoteIdentifier(key)).join(', ')}`;
  const cursorName = `debezium_snapshot_${tableIndex}_${randomUUID().replaceAll('-', '')}`;
  const quotedCursor = quoteIdentifier(cursorName);
  await client.query(
    `DECLARE ${quotedCursor} NO SCROLL CURSOR FOR SELECT ${columns} FROM ${rowSource}${filter}${orderBy}`,
  );

  let rowsCopied = 0;
  let lastLoggedRows = 0;
  let lastLoggedAt = Date.now();
  try {
    let factory: SnapshotRecordFactory | null = null;
    while (true) {
      if (signal?.aborted) throw signal.reason ?? new Error('Capture was stopped');
      const fetched = await client.query<unknown[]>({
        text: `FETCH FORWARD ${options.snapshotBatchSize} FROM ${quotedCursor}`,
        rowMode: 'array',
      });
      throwIfAborted(signal);
      if (fetched.rows.length === 0) break;
      const fields = publishedColumns.length === 0 ? [] : fetched.fields;
      factory ??= createSnapshotRecordFactory(
        options,
        table,
        messageKeyColumnsFor(options, table.schemaname, table.tablename, publishedColumns) ?? keys,
        columnMatcher,
        fields,
        await loadPostgresTableDescription(
          client,
          options,
          table.schemaname,
          table.tablename,
          fields.map((field) => field.dataTypeID),
        ),
      );
      throwIfAborted(signal);
      const { row, record } = factory;
      await writer.write(fetched.rows.map((values) => record(row(values), source)));
      rowsCopied += fetched.rows.length;
      if (rowsCopied - lastLoggedRows >= 10_000 || Date.now() - lastLoggedAt >= 60_000) {
        onProgress?.(rowsCopied);
        lastLoggedRows = rowsCopied;
        lastLoggedAt = Date.now();
      }
    }
    writer.endTable();
  } finally {
    await client.query(`CLOSE ${quotedCursor}`).catch(() => undefined);
  }
  return rowsCopied;
}

/**
 * Writes snapshot records with their position in the snapshot. Whether a record is the last one is only known
 * once the next read comes back, so one record is always held back.
 */
class SnapshotRecordWriter {
  private pending: ChangeRecord | null = null;
  private nextMarker: PostgresSnapshotMarker = 'first';

  constructor(private readonly sink: ChangeEventSink) {}

  async write(records: readonly ChangeRecord[]): Promise<void> {
    const ready: ChangeRecord[] = [];
    for (const record of records) {
      if (this.pending !== null) ready.push(this.pending);
      setPostgresSnapshotMarker(record, this.nextMarker);
      this.nextMarker = 'true';
      this.pending = record;
    }
    if (ready.length > 0) await this.sink.writeBatch(ready);
  }

  endTable(): void {
    // An empty table leaves the marker of the row before it alone, and Debezium keeps `first` on a one-row table.
    if (this.nextMarker !== 'true') return;
    this.nextMarker = 'first_in_data_collection';
    if (this.pending !== null && getPostgresSnapshotMarker(this.pending) !== 'first') {
      setPostgresSnapshotMarker(this.pending, 'last_in_data_collection');
    }
  }

  async endSnapshot(): Promise<void> {
    if (this.pending === null) return;
    const last = this.pending;
    this.pending = null;
    setPostgresSnapshotMarker(last, 'last');
    await this.sink.writeBatch([last]);
  }
}

interface AbortableClient {
  removeAbortListener(): void;
  close(): Promise<void>;
}

function abortClientOnSignal(client: Client, signal?: AbortSignal): AbortableClient {
  let closeOperation: Promise<void> | null = null;
  const close = (): Promise<void> => {
    closeOperation ??= client.end().catch(() => undefined);
    return closeOperation;
  };
  const onAbort = (): void => {
    void close();
  };
  if (signal?.aborted) onAbort();
  else signal?.addEventListener('abort', onAbort, { once: true });
  return {
    removeAbortListener: () => signal?.removeEventListener('abort', onAbort),
    close,
  };
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw signal.reason ?? new Error('Capture was stopped');
}

export async function loadPostgresTypeMappings(
  client: Client,
  typeOids: readonly number[],
): Promise<PostgresTypeMappings> {
  const uniqueTypeOids = [...new Set(typeOids)];
  if (uniqueTypeOids.length === 0) {
    return {
      arrayElementTypeOids: new Map(),
      typeNames: new Map(),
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
  }

  const result = await client.query<PostgresTypeRow>(
    `WITH RECURSIVE type_tree (
       oid, typelem, typbasetype, typtypmod, typcategory, typdelim, typname, extension_name,
       range_type_oid, range_subtype_oid, multirange_type_oid
     ) AS (
       SELECT t.oid, t.typelem, t.typbasetype, t.typtypmod, t.typcategory, t.typdelim, t.typname, e.extname,
              r.rngtypid, r.rngsubtype, NULLIF(to_json(r)->>'rngmultitypid', '')::oid
         FROM pg_catalog.pg_type AS t
         LEFT JOIN pg_catalog.pg_range AS r
           ON r.rngtypid = t.oid OR NULLIF(to_json(r)->>'rngmultitypid', '')::oid = t.oid
         LEFT JOIN pg_catalog.pg_depend AS d
           ON d.classid = 'pg_catalog.pg_type'::pg_catalog.regclass
          AND d.objid = t.oid
          AND d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass
          AND d.deptype = 'e'
         LEFT JOIN pg_catalog.pg_extension AS e ON e.oid = d.refobjid
        WHERE t.oid = ANY($1::oid[])
       UNION
       SELECT t.oid, t.typelem, t.typbasetype, t.typtypmod, t.typcategory, t.typdelim, t.typname, e.extname,
              r.rngtypid, r.rngsubtype, NULLIF(to_json(r)->>'rngmultitypid', '')::oid
         FROM pg_catalog.pg_type AS t
         JOIN type_tree AS parent
           ON t.oid = parent.typelem OR t.oid = parent.typbasetype OR t.oid = parent.range_subtype_oid
         LEFT JOIN pg_catalog.pg_range AS r
           ON r.rngtypid = t.oid OR NULLIF(to_json(r)->>'rngmultitypid', '')::oid = t.oid
         LEFT JOIN pg_catalog.pg_depend AS d
           ON d.classid = 'pg_catalog.pg_type'::pg_catalog.regclass
          AND d.objid = t.oid
          AND d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass
          AND d.deptype = 'e'
         LEFT JOIN pg_catalog.pg_extension AS e ON e.oid = d.refobjid
     )
     SELECT oid, typelem, typbasetype, typtypmod, typcategory, typdelim, typname, extension_name,
            range_type_oid, range_subtype_oid, multirange_type_oid,
            CASE WHEN typcategory = 'E' AND typbasetype = 0 THEN (
              SELECT json_agg(enum.enumlabel ORDER BY enum.enumsortorder)
                FROM pg_catalog.pg_enum AS enum
               WHERE enum.enumtypid = type_tree.oid
            ) END::text AS enum_labels
       FROM type_tree`,
    [uniqueTypeOids],
  );
  const arrayElementTypeOids = new Map<number, number>();
  const typeNames = new Map<number, string>();
  const domainBaseTypeOids = new Map<number, number>();
  const domainTypeModifiers = new Map<number, number>();
  const typeDelimiters = new Map<number, string>();
  const hstoreTypeOids = new Set<number>();
  const citextTypeOids = new Set<number>();
  const ltreeTypeOids = new Set<number>();
  const pgVectorTypeOids = new Map<number, PgVectorKind>();
  const postgisTypeOids = new Map<number, 'geometry' | 'geography'>();
  const rangeSubtypeTypeOids = new Map<number, number>();
  const multirangeRangeTypeOids = new Map<number, number>();
  const enumTypeOids = new Set<number>();
  const enumLabels = new Map<number, readonly string[]>();
  for (const row of result.rows) {
    typeNames.set(row.oid, row.typname);
    if (row.typcategory === 'A' && row.typelem !== 0) {
      arrayElementTypeOids.set(row.oid, row.typelem);
    }
    if (row.typbasetype !== 0) {
      domainBaseTypeOids.set(row.oid, row.typbasetype);
      domainTypeModifiers.set(row.oid, row.typtypmod);
    }
    if (row.oid === row.range_type_oid && row.range_subtype_oid !== null) {
      rangeSubtypeTypeOids.set(row.oid, row.range_subtype_oid);
    }
    if (row.oid === row.multirange_type_oid && row.range_type_oid !== null) {
      multirangeRangeTypeOids.set(row.multirange_type_oid, row.range_type_oid);
    }
    if (row.typdelim.length === 1) typeDelimiters.set(row.oid, row.typdelim);
    if (row.typname === 'hstore' && row.extension_name === 'hstore') hstoreTypeOids.add(row.oid);
    if (row.typname === 'citext' && row.extension_name === 'citext') citextTypeOids.add(row.oid);
    if (row.typname === 'ltree' && row.extension_name === 'ltree') ltreeTypeOids.add(row.oid);
    if (
      row.extension_name === 'vector' &&
      (row.typname === 'vector' || row.typname === 'halfvec' || row.typname === 'sparsevec')
    ) {
      pgVectorTypeOids.set(row.oid, row.typname);
    }
    if (
      row.extension_name === 'postgis' &&
      (row.typname === 'geometry' || row.typname === 'geography')
    ) {
      postgisTypeOids.set(row.oid, row.typname);
    }
    // Domains over enums share the enum category, but only the enum itself has labels.
    if (row.typcategory === 'E' && row.typbasetype === 0) {
      enumTypeOids.add(row.oid);
      if (row.enum_labels !== null) enumLabels.set(row.oid, JSON.parse(row.enum_labels) as string[]);
    }
  }
  const mappings: PostgresTypeMappings = {
    arrayElementTypeOids,
    typeNames,
    domainBaseTypeOids,
    domainTypeModifiers,
    typeDelimiters,
    hstoreTypeOids,
    citextTypeOids,
    ltreeTypeOids,
    pgVectorTypeOids,
    postgisTypeOids,
    rangeSubtypeTypeOids,
    multirangeRangeTypeOids,
    enumTypeOids,
    enumLabels,
  };
  if (!result.rows.some((row) => row.oid === 790)) return mappings;
  const moneySettings = await client.query<{ lc_monetary: string; money_scale: number }>(
    `SELECT current_setting('lc_monetary') AS lc_monetary,
            scale(('0.123456789'::numeric)::money::numeric) AS money_scale`,
  );
  const settings = moneySettings.rows[0];
  return settings === undefined
    ? mappings
    : { ...mappings, lcMonetary: settings.lc_monetary, moneyScale: Number(settings.money_scale) };
}

/** Reads the types, nullability and defaults of a table, which query results and pgoutput carry only in part. */
export async function loadPostgresTableDescription(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
  schema: string,
  table: string,
  typeOids: readonly number[] = [],
): Promise<PostgresTableDescription> {
  const result = await client.query<PostgresColumnDetailsRow>(
    `SELECT a.attname::text AS name, a.atttypid AS type_oid, a.atttypmod AS type_mod,
            NOT (a.attnotnull OR (t.typtype = 'd' AND t.typnotnull)) AS optional,
            pg_catalog.pg_get_expr(d.adbin, d.adrelid) AS default_expression
       FROM pg_catalog.pg_class AS c
       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
       JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
       JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
       LEFT JOIN pg_catalog.pg_attrdef AS d ON d.adrelid = c.oid AND d.adnum = a.attnum
      WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped`,
    [schema, table],
  );
  const typeMappings = await loadPostgresTypeMappings(
    client,
    [...typeOids, ...result.rows.map((column) => column.type_oid)],
  );
  return {
    typeMappings,
    columns: new Map(result.rows.map((column) => [column.name, {
      nativeType: column.type_oid,
      nativeTypeModifier: column.type_mod,
      optional: column.optional,
      // A default on a nullable column would let consumers read a stored NULL as the default.
      ...(column.optional ? { hasDefaultValue: false } : postgresColumnDefault(
        column.default_expression,
        column.type_oid,
        column.type_mod,
        typeMappings,
        options,
      )),
    }])),
  };
}

export async function loadPublicationPostgresTypeMappings(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
): Promise<PostgresTypeMappings> {
  if (options.pluginName === 'decoderbufs') {
    const result = await client.query<{ oid: number }>(
      `SELECT DISTINCT a.atttypid AS oid
         FROM pg_catalog.pg_class AS c
         JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
         JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
        WHERE c.relkind IN ('r', 'p') AND c.relpersistence = 'p'
          AND n.nspname NOT IN ('pg_catalog', 'information_schema')
          AND n.nspname !~ '^pg_(toast|temp)(_|$)'
          AND a.attnum > 0 AND NOT a.attisdropped`,
    );
    return loadPostgresTypeMappings(client, result.rows.map((row) => row.oid));
  }
  await assertPublicationExists(client, options.publicationName);
  const attnames = publicationAttnamesExpression('p');
  const result = await client.query<{ oid: number }>(
    `SELECT DISTINCT a.atttypid AS oid
       FROM ${publicationTablesWithMetadataSql()} AS p
       JOIN pg_catalog.pg_namespace AS n ON n.nspname = p.schemaname
       JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid AND c.relname = p.tablename
       JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
      WHERE p.pubname = $1
        AND a.attnum > 0 AND NOT a.attisdropped
        AND (${attnames} IS NULL OR a.attname::text = ANY(${attnames}))`,
    [options.publicationName],
  );
  return loadPostgresTypeMappings(client, result.rows.map((row) => row.oid));
}

export function createPostgresSnapshotTypeOverrides(): TypeOverrides {
  const overrides = new optionalPg.TypeOverrides();
  for (const typeOid of SNAPSHOT_RAW_TEXT_TYPE_OIDS) {
    overrides.setTypeParser(typeOid, 'text', (value) => value);
  }
  return overrides;
}

/** Turns the raw rows of one table into change records. */
interface SnapshotRecordFactory {
  row(values: readonly unknown[]): JsonObject;
  record(row: JsonObject, source: PostgresSourceMetadata): ChangeRecord;
}

function createSnapshotRecordFactory(
  options: NormalizedPostgresConnectorOptions,
  table: PublicationTable,
  keyColumns: readonly string[],
  columnMatcher: PostgresColumnMatcher,
  fields: readonly FieldDef[],
  description: PostgresTableDescription,
): SnapshotRecordFactory {
  const { typeMappings } = description;
  const columns = fields.map((field) => ({
    name: field.name,
    typeOid: field.dataTypeID,
    parse: createPostgresTextParser(field.dataTypeID, field.dataTypeModifier, typeMappings, options),
  }));
  const collection = dataCollectionId({
    identifier: collectionName(table.schemaname, table.tablename),
    catalog: options.connection.database,
    schema: table.schemaname,
    table: table.tablename,
  });
  const topic = options.topicNamingStrategy.dataChangeTopic(collection);
  const schemaMetadata = createPostgresRecordSchemaMetadata(
    describePostgresColumns(fields.map((field) => {
      // Query results name the base type of a domain, whereas pgoutput names the domain itself.
      const details = description.columns.get(field.name);
      return {
        name: field.name,
        type: details?.nativeType ?? field.dataTypeID,
        modifier: details?.nativeTypeModifier ?? field.dataTypeModifier,
      };
    }), description),
    keyColumns,
    table.schemaname,
    table.tablename,
    columnMatcher,
    typeMappings,
  );
  return {
    row: (values) => {
      const row = Object.create(null) as JsonObject;
      for (let index = 0; index < columns.length; index++) {
        const column = columns[index]!;
        const value = values[index];
        row[column.name] = typeof value === 'string'
          ? column.parse(value)
          : representPostgresBinaryValue(column.typeOid, value, typeMappings, options.binaryHandlingMode);
      }
      return row;
    },
    record: (row, source) => {
      const processedTimestamp = processingTimestamp();
      return attachChangeRecordSchemaMetadata({
        topic,
        key: rowKey(row, keyColumns),
        value: {
          before: null,
          after: filterPostgresRow(row, table.schemaname, table.tablename, columnMatcher),
          source,
          op: 'r' as const,
          ts_ms: processedTimestamp.ts_ms,
          ts_us: processedTimestamp.ts_us,
          ts_ns: processedTimestamp.ts_ns,
        },
      }, schemaMetadata, collection);
    },
  };
}

async function preferredTableKeyColumns(
  client: Client,
  schema: string,
  table: string,
  publishedColumns: readonly string[] | null,
): Promise<string[]> {
  const result = await client.query<IndexColumn>(
    `SELECT i.indexrelid, a.attname AS name
       FROM pg_catalog.pg_index AS i
       JOIN pg_catalog.pg_class AS c ON c.oid = i.indrelid
       JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
       CROSS JOIN LATERAL (
         SELECT COALESCE(NULLIF(to_json(i)->>'indnkeyatts', '')::int, i.indnatts::int) AS key_attribute_count,
                COALESCE((to_json(i)->>'indnullsnotdistinct')::boolean, false) AS nulls_not_distinct
       ) AS index_compat
       CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS key_column(attnum, position)
       JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid AND a.attnum = key_column.attnum
      WHERE n.nspname = $1 AND c.relname = $2
        AND i.indisunique AND i.indisvalid AND i.indisready AND i.indimmediate
        AND i.indpred IS NULL AND i.indexprs IS NULL
        AND (
          i.indisprimary OR
          (c.relreplident = 'i' AND i.indisreplident) OR
          c.relreplident = 'f'
        )
        AND key_column.position <= index_compat.key_attribute_count
        AND (
          NOT EXISTS (
            SELECT 1
              FROM unnest(i.indkey) WITH ORDINALITY AS candidate_key(attnum, position)
              JOIN pg_catalog.pg_attribute AS key_attribute
                ON key_attribute.attrelid = i.indrelid AND key_attribute.attnum = candidate_key.attnum
             WHERE candidate_key.position <= index_compat.key_attribute_count AND NOT key_attribute.attnotnull
          ) OR (c.relreplident = 'f' AND index_compat.nulls_not_distinct)
        )
      ORDER BY (c.relreplident = 'i' AND i.indisreplident) DESC,
               i.indisprimary DESC, i.indexrelid, key_column.position`,
    [schema, table],
  );
  const columnsByIndex = new Map<number, string[]>();
  for (const row of result.rows) {
    const columns = columnsByIndex.get(row.indexrelid) ?? [];
    columns.push(row.name);
    columnsByIndex.set(row.indexrelid, columns);
  }
  const candidates = [...columnsByIndex.values()];
  if (publishedColumns === null) return candidates[0] ?? [];
  return candidates.find((columns) => columns.every((column) => publishedColumns.includes(column))) ?? [];
}

export async function loadTableKeyColumns(
  client: Client,
  schema: string,
  table: string,
  publishedColumns: readonly string[] | null,
): Promise<string[]> {
  return preferredTableKeyColumns(client, schema, table, publishedColumns);
}

export async function loadIncrementalSnapshotTable(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
  schema: string,
  table: string,
): Promise<PublicationTable | null> {
  const result = options.pluginName === 'decoderbufs'
    ? await client.query<PublicationTable>({
      text: `SELECT n.nspname AS schemaname, c.relname AS tablename,
              NULL::text[] AS attnames,
              ARRAY(
                SELECT a.attname::text
                  FROM pg_catalog.pg_attribute AS a
                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                 ORDER BY a.attnum
              ) AS "snapshotColumns",
              NULL::text AS rowfilter, c.relkind
         FROM pg_catalog.pg_class AS c
         JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
          AND c.relkind IN ('r', 'p') AND c.relpersistence = 'p'`,
      values: [schema, table],
      types: optionalPg.types,
    })
    : await client.query<PublicationTable>({
      text: `SELECT p.schemaname, p.tablename,
              ${publicationAttnamesExpression('p')} AS attnames,
              ${publicationSnapshotColumnsExpression('p', 'c')} AS "snapshotColumns",
              ${publicationRowFilterExpression('p')} AS rowfilter, c.relkind
         FROM ${publicationTablesWithMetadataSql()} AS p
         JOIN pg_catalog.pg_class AS c ON c.relname = p.tablename
         JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace AND n.nspname = p.schemaname
        WHERE p.pubname = $1 AND p.schemaname = $2 AND p.tablename = $3`,
      values: [options.publicationName, schema, table],
      types: optionalPg.types,
    });
  return result.rows[0] ?? null;
}

export async function readIncrementalSnapshotMaximumKey(
  client: Client,
  table: PublicationTable,
  keyColumns: readonly string[],
  additionalCondition: string,
): Promise<readonly unknown[] | null> {
  if (keyColumns.length === 0) throw new SourceError('PostgreSQL incremental snapshots require a primary or surrogate key');
  const where = incrementalSnapshotConditions(table, additionalCondition);
  const qualifiedTable = `${quoteIdentifier(table.schemaname)}.${quoteIdentifier(table.tablename)}`;
  const key = keyColumns.map(quoteIdentifier).join(', ');
  const inheritanceScope = table.relkind === 'p' ? '' : 'ONLY ';
  const result = await client.query<unknown[]>({
    text: `SELECT ${key} FROM ${inheritanceScope}${qualifiedTable}${where.length === 0 ? '' : ` WHERE ${where.join(' AND ')}`} ` +
      `ORDER BY ${keyColumns.map((column) => `${quoteIdentifier(column)} DESC`).join(', ')} LIMIT 1`,
    rowMode: 'array',
  });
  return result.rows[0] === undefined ? null : Object.freeze([...result.rows[0]]);
}

export async function readIncrementalSnapshotPage(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
  table: PublicationTable,
  keyColumns: readonly string[],
  additionalCondition: string,
  startKey: readonly unknown[] | null,
  maximumKey: readonly unknown[],
  source: PostgresSourceMetadata,
  columnMatcher: PostgresColumnMatcher,
): Promise<{
  readonly rows: readonly JsonObject[];
  readonly keys: readonly (readonly unknown[])[];
  readonly records: readonly ChangeRecord[];
}> {
  if (keyColumns.length === 0 || keyColumns.length !== maximumKey.length) {
    throw new SourceError(`PostgreSQL incremental snapshot key is invalid for '${table.schemaname}.${table.tablename}'`);
  }
  if (startKey !== null && startKey.length !== keyColumns.length) {
    throw new SourceError(`PostgreSQL incremental snapshot start key is invalid for '${table.schemaname}.${table.tablename}'`);
  }
  const publishedColumns = table.snapshotColumns ?? table.attnames ?? [];
  if (publishedColumns.length === 0) {
    throw new SourceError(`PostgreSQL incremental snapshot has no published columns for '${table.schemaname}.${table.tablename}'`);
  }
  for (const keyColumn of keyColumns) {
    if (!publishedColumns.includes(keyColumn)) {
      throw new SourceError(`Incremental snapshot key column '${keyColumn}' is not published for '${table.schemaname}.${table.tablename}'`);
    }
  }

  const clauses = incrementalSnapshotConditions(table, additionalCondition);
  const values: unknown[] = [];
  const bindTuple = (key: readonly unknown[]): string => {
    const placeholders = key.map((value) => {
      values.push(value);
      return `$${values.length}`;
    });
    return `(${placeholders.join(', ')})`;
  };
  const keyTuple = `(${keyColumns.map(quoteIdentifier).join(', ')})`;
  if (startKey !== null) clauses.push(`${keyTuple} > ${bindTuple(startKey)}`);
  clauses.push(`${keyTuple} <= ${bindTuple(maximumKey)}`);
  values.push(options.incrementalSnapshotChunkSize);

  const qualifiedTable = `${quoteIdentifier(table.schemaname)}.${quoteIdentifier(table.tablename)}`;
  const inheritanceScope = table.relkind === 'p' ? '' : 'ONLY ';
  const result = await client.query<unknown[]>({
    text: `SELECT ${publishedColumns.map(quoteIdentifier).join(', ')} FROM ${inheritanceScope}${qualifiedTable} ` +
      `WHERE ${clauses.join(' AND ')} ORDER BY ${keyColumns.map(quoteIdentifier).join(', ')} ` +
      `LIMIT $${values.length}`,
    values,
    rowMode: 'array',
  });
  if (result.rows.length === 0) return Object.freeze({ rows: [], keys: [], records: [] });
  const factory = createSnapshotRecordFactory(
    options,
    table,
    messageKeyColumnsFor(options, table.schemaname, table.tablename, publishedColumns) ?? keyColumns,
    columnMatcher,
    result.fields,
    await loadPostgresTableDescription(
      client,
      options,
      table.schemaname,
      table.tablename,
      result.fields.map((field) => field.dataTypeID),
    ),
  );
  const rows = result.rows.map((valuesRow) => factory.row(valuesRow));
  const keyIndexes = keyColumns.map((column) => result.fields.findIndex((field) => field.name === column));
  if (keyIndexes.some((index) => index < 0)) {
    throw new SourceError(`PostgreSQL incremental snapshot result is missing a key column for '${table.schemaname}.${table.tablename}'`);
  }
  const keys = result.rows.map((valuesRow) => Object.freeze(keyIndexes.map((index) => valuesRow[index])));
  const records = rows.map((row) => factory.record(row, source));
  return Object.freeze({ rows: Object.freeze(rows), keys: Object.freeze(keys), records: Object.freeze(records) });
}

function incrementalSnapshotConditions(table: PublicationTable, additionalCondition: string): string[] {
  const clauses: string[] = [];
  if (table.rowfilter !== null && table.rowfilter.length > 0) clauses.push(`(${table.rowfilter})`);
  if (additionalCondition.trim().length > 0) clauses.push(`(${additionalCondition})`);
  return clauses;
}

export async function loadPublicationRelationMetadata(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
  schema: string,
  table: string,
): Promise<Pgoutput.MessageRelation | null> {
  const result = options.pluginName === 'decoderbufs'
    ? await client.query<PublicationRelationColumn>(
      `SELECT c.oid AS relation_oid, c.relreplident AS replica_identity,
              a.attname AS name, a.atttypid AS type_oid, a.atttypmod AS type_mod,
              type_namespace.nspname AS type_schema, t.typname AS type_name
         FROM pg_catalog.pg_namespace AS n
         JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid
         JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
         JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
         JOIN pg_catalog.pg_namespace AS type_namespace ON type_namespace.oid = t.typnamespace
        WHERE n.nspname = $1 AND c.relname = $2
          AND c.relkind IN ('r', 'p') AND c.relpersistence = 'p'
          AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum`,
      [schema, table],
    )
    : await client.query<PublicationRelationColumn>(
      `SELECT c.oid AS relation_oid, c.relreplident AS replica_identity,
              a.attname AS name, a.atttypid AS type_oid, a.atttypmod AS type_mod,
              type_namespace.nspname AS type_schema, t.typname AS type_name
         FROM ${publicationTablesWithMetadataSql()} AS p
         JOIN pg_catalog.pg_namespace AS n ON n.nspname = p.schemaname
         JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid AND c.relname = p.tablename
         JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
         JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
         JOIN pg_catalog.pg_namespace AS type_namespace ON type_namespace.oid = t.typnamespace
        WHERE p.pubname = $1 AND p.schemaname = $2 AND p.tablename = $3
          AND a.attnum > 0 AND NOT a.attisdropped
          AND (${publicationAttnamesExpression('p')} IS NULL OR a.attname::text = ANY(${publicationAttnamesExpression('p')}))
        ORDER BY a.attnum`,
      [options.publicationName, schema, table],
    );
  const first = result.rows[0];
  if (first === undefined) return null;
  const replicaIdentity: Pgoutput.MessageRelation['replicaIdentity'] = first.replica_identity === 'n'
    ? 'nothing'
    : first.replica_identity === 'f'
      ? 'full'
      : first.replica_identity === 'i'
        ? 'index'
        : 'default';
  const columns: Pgoutput.RelationColumn[] = result.rows.map((column) => ({
    name: column.name,
    flags: 0,
    typeOid: column.type_oid,
    typeMod: column.type_mod,
    typeSchema: column.type_schema,
    typeName: column.type_name,
    parser: (value: unknown) => value,
  }));
  return {
    tag: 'relation',
    relationOid: first.relation_oid,
    schema,
    name: table,
    replicaIdentity,
    columns,
    keyColumns: [],
  };
}

export async function loadPublicationTableKeys(
  options: NormalizedPostgresConnectorOptions,
): Promise<ReadonlyMap<string, readonly string[]>> {
  const client = new optionalPg.Client(createPgClientConfig(options.connection));
  try {
    await client.connect();
    await configurePgClientSession(client);
    if (options.pluginName === 'decoderbufs') {
      const tableKeys = new Map<string, readonly string[]>();
      const tables = await loadFilteredPublicationTables(client, options);
      for (const table of tables) {
        const keys = await loadTableKeyColumns(client, table.schemaname, table.tablename, null);
        tableKeys.set(tableIdentity(table.schemaname, table.tablename), keys);
      }
      return tableKeys;
    }
    await assertPublicationExists(client, options.publicationName);
    const attnames = publicationAttnamesExpression('p');
    const publication = await client.query<PublicationTable>(
      `SELECT p.schemaname, p.tablename,
              ${attnames} AS attnames,
              ${publicationRowFilterExpression('p')} AS rowfilter, c.relkind
         FROM ${publicationTablesWithMetadataSql()} AS p
         JOIN pg_catalog.pg_class AS c ON c.relname = p.tablename
         JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace AND n.nspname = p.schemaname
        WHERE p.pubname = $1
        ORDER BY p.schemaname, p.tablename`,
      [options.publicationName],
    );
    const tableKeys = new Map<string, readonly string[]>();
    const matchesTable = createPostgresTableMatcher(options);
    for (const table of publication.rows) {
      if (!matchesTable(table.schemaname, table.tablename)) continue;
      const publishedKeys = await loadTableKeyColumns(
        client,
        table.schemaname,
        table.tablename,
        table.attnames,
      );
      tableKeys.set(tableIdentity(table.schemaname, table.tablename), publishedKeys);
    }
    return tableKeys;
  } catch (error) {
    if (error instanceof SourceError) throw error;
    throw new SourceError('Could not inspect PostgreSQL publication table keys', { cause: error });
  } finally {
    await client.end().catch(() => undefined);
  }
}

async function assertPublicationExists(client: Client, publicationName: string): Promise<void> {
  const result = await client.query<{ pubname: string }>(
    'SELECT pubname FROM pg_catalog.pg_publication WHERE pubname = $1',
    [publicationName],
  );
  if (result.rows.length === 0) {
    throw new SourceError(`PostgreSQL publication ${publicationName} does not exist`);
  }
}

function tableIdentity(schema: string, table: string): string {
  return JSON.stringify([schema, table]);
}

export function rowKey(row: JsonObject, columns: readonly string[]): JsonObject | null {
  if (columns.length === 0) return null;
  const key = Object.create(null) as JsonObject;
  for (const column of columns) {
    if (!Object.hasOwn(row, column)) {
      throw new SourceError(`Row is missing primary key column ${column}`);
    }
    key[column] = row[column];
  }
  return key;
}

/** Carries the SQLSTATE PostgreSQL uses for a slot in use, so it is retried like the server's own error. */
function replicationSlotInUseError(slotName: string): SourceError {
  const message = `Replication slot ${slotName} is active on another connection`;
  return new SourceError(message, { cause: Object.assign(new Error(message), { code: '55006' }) });
}

export async function dropReplicationSlot(options: NormalizedPostgresConnectorOptions): Promise<void> {
  const client = new optionalPg.Client(createPgClientConfig(options.connection));
  try {
    await client.connect();
    await configurePgClientSession(client);
    const slot = await inspectReplicationSlot(client, options);
    if (slot === null) return;
    assertReplicationSlotMatchesConnector(slot, options);
    if (slot.active) {
      throw replicationSlotInUseError(options.slotName);
    }
    await client.query('SELECT pg_drop_replication_slot($1)', [options.slotName]);
  } catch (error) {
    if (error instanceof SourceError) throw error;
    throw new SourceError(`Could not drop PostgreSQL replication slot ${options.slotName}`, { cause: error });
  } finally {
    await client.end().catch(() => undefined);
  }
}

export async function replicationSlotMatchesConnector(
  options: NormalizedPostgresConnectorOptions,
): Promise<boolean> {
  const slot = await readReplicationSlot(options);
  if (slot === null) return false;
  assertReplicationSlotMatchesConnector(slot, options);
  assertReplicationSlotFailoverEnabled(slot, options);
  if (slot.wal_status === 'lost') {
    throw new SourceError(
      `Replication slot ${options.slotName} has lost required WAL and cannot resume from its saved checkpoint; create a new slot and checkpoint, then use an initial snapshot if downstream state needs rebuilding`,
    );
  }
  if (slot.active) {
    throw replicationSlotInUseError(options.slotName);
  }
  return true;
}

export async function replicationSlotResumeState(
  options: NormalizedPostgresConnectorOptions,
  checkpointLsn: string | null,
  allowUnavailable = false,
): Promise<ReplicationSlotResumeState> {
  const slot = await readReplicationSlot(options);
  if (slot === null) return { state: 'missing' };
  assertReplicationSlotMatchesConnector(slot, options);
  assertReplicationSlotFailoverEnabled(slot, options);
  if (slot.active) {
    throw replicationSlotInUseError(options.slotName);
  }
  if (checkpointLsn !== null && slot.wal_status === 'lost') {
    return { state: 'unavailable', reason: 'wal-lost' };
  }
  if (checkpointLsn !== null && slot.confirmed_flush_lsn !== null) {
    const slotLsn = lsnToBigInt(slot.confirmed_flush_lsn);
    const checkpointPosition = lsnToBigInt(checkpointLsn);
    if (slotLsn > checkpointPosition) {
      if (allowUnavailable) return { state: 'unavailable', reason: 'slot-advanced' };
      if (options.offsetMismatchStrategy === 'trust_offset') {
        throw new SourceError(
          `PostgreSQL replication slot ${options.slotName} is ahead of the saved offset; offset.mismatch.strategy=trust_offset refuses to skip changes`,
        );
      }
      if (options.offsetMismatchStrategy === 'trust_slot' || options.offsetMismatchStrategy === 'trust_greater_lsn') {
        return { state: 'available', slotLsn: slot.confirmed_flush_lsn, resumeLsn: slot.confirmed_flush_lsn };
      }
      return { state: 'unavailable', reason: 'slot-advanced' };
    }
    if (slotLsn < checkpointPosition &&
      (options.offsetMismatchStrategy === 'trust_offset' || options.offsetMismatchStrategy === 'trust_greater_lsn')) {
      const slotAdvance = await advanceReplicationSlotToLsn(options, checkpointLsn);
      return {
        state: 'available',
        slotLsn: slotAdvance === 'completed' ? checkpointLsn : slot.confirmed_flush_lsn,
        resumeLsn: checkpointLsn,
        slotAdvance,
      };
    }
  }
  return {
    state: 'available',
    ...(slot.confirmed_flush_lsn === null ? {} : { slotLsn: slot.confirmed_flush_lsn }),
  };
}

async function advanceReplicationSlotToLsn(
  options: NormalizedPostgresConnectorOptions,
  lsn: string,
): Promise<'completed' | 'unsupported' | 'forbidden'> {
  const client = new optionalPg.Client(createPgClientConfig(options.connection));
  try {
    await client.connect();
    await configurePgClientSession(client);
    await client.query(
      'SELECT pg_catalog.pg_replication_slot_advance($1::name, $2::pg_lsn)',
      [options.slotName, lsn],
    );
    return 'completed';
  } catch (error) {
    const code = postgresErrorCode(error);
    if (code === '42883') return 'unsupported';
    if (code === '42501') return 'forbidden';
    throw new SourceError(`Could not advance PostgreSQL replication slot ${options.slotName} to ${lsn}`, {
      cause: error,
    });
  } finally {
    await client.end().catch(() => undefined);
  }
}

function postgresErrorCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null) return undefined;
  const code = (error as { readonly code?: unknown }).code;
  return typeof code === 'string' ? code : undefined;
}

async function readReplicationSlot(
  options: NormalizedPostgresConnectorOptions,
): Promise<ReplicationSlotInfo | null> {
  const client = new optionalPg.Client(createPgClientConfig(options.connection));
  try {
    await client.connect();
    await configurePgClientSession(client);
    return await inspectReplicationSlot(client, options);
  } catch (error) {
    throw new SourceError(`Could not inspect PostgreSQL replication slot ${options.slotName}`, { cause: error });
  } finally {
    await client.end().catch(() => undefined);
  }
}

async function inspectReplicationSlot(
  client: Client,
  options: NormalizedPostgresConnectorOptions,
): Promise<ReplicationSlotInfo | null> {
  const failoverColumn = options.slotFailover ? ', failover' : '';
  const result = await client.query<ReplicationSlotInfo>(
    `SELECT slot.slot_type, slot.plugin, slot.database, slot.active,
            to_json(slot)->>'wal_status' AS wal_status,
            COALESCE(to_json(slot)->>'confirmed_flush_lsn', slot.restart_lsn::text) AS confirmed_flush_lsn${failoverColumn}
       FROM pg_catalog.pg_replication_slots AS slot
      WHERE slot.slot_name = $1`,
    [options.slotName],
  );
  return result.rows[0] ?? null;
}

function assertReplicationSlotFailoverEnabled(
  slot: ReplicationSlotInfo,
  options: NormalizedPostgresConnectorOptions,
): void {
  if (options.slotFailover && slot.failover !== true) {
    throw new SourceError(`Replication slot ${options.slotName} is not enabled for failover`);
  }
}

function assertReplicationSlotMatchesConnector(
  slot: ReplicationSlotInfo,
  options: NormalizedPostgresConnectorOptions,
): void {
  if (slot.slot_type !== 'logical' || slot.plugin !== options.pluginName ||
    slot.database !== options.connection.database) {
    throw new SourceError(
      `Replication slot ${options.slotName} must be a logical ${options.pluginName} slot for database ${options.connection.database}`,
    );
  }
}
