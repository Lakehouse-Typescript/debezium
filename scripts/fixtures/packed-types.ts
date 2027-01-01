import { IcebergServerSink, MemorySourceOffsetStore, SourceWorker } from 'debezium';
import type { PostgresLsnFlushMode, PostgresOffsetMismatchStrategy, PostgresSkippedOperation } from 'debezium';
import type { PostgresConnectorOptions } from 'debezium/postgres';
import { DebeziumEngine } from 'debezium/engine';
import { SqliteSourceConnector } from 'debezium/sqlite';

const mode: PostgresLsnFlushMode = 'manual';
const strategy: PostgresOffsetMismatchStrategy = 'trust_slot';
const skip: PostgresSkippedOperation = 'd';
const options: Partial<PostgresConnectorOptions> = { lsnFlushMode: mode, offsetMismatchStrategy: strategy, skippedOperations: [skip] };
void options;
void [IcebergServerSink, MemorySourceOffsetStore, SourceWorker, DebeziumEngine, SqliteSourceConnector];
