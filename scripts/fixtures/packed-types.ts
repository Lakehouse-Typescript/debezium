import { IcebergServerSink, MemorySourceOffsetStore, SourceWorker } from 'debezium';
import { DebeziumEngine } from 'debezium/engine';
import { SqliteSourceConnector } from 'debezium/sqlite';

void [IcebergServerSink, MemorySourceOffsetStore, SourceWorker, DebeziumEngine, SqliteSourceConnector];
