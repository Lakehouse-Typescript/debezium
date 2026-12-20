import { MemorySourceOffsetStore, SourceWorker } from 'debezium';
import { DebeziumEngine } from 'debezium/engine';
import { SqliteSourceConnector } from 'debezium/sqlite';

void [MemorySourceOffsetStore, SourceWorker, DebeziumEngine, SqliteSourceConnector];
