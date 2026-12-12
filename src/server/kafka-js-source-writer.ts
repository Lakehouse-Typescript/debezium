import type { SourceRecordWriter } from '../connect/source-worker.js';
import { KafkaJsServerSink, type KafkaJsServerSinkOptions } from './kafka-js-sink.js';

/** KafkaJS producer adapter for source tasks; the worker advances offsets after broker acknowledgement. */
export class KafkaJsSourceRecordWriter extends KafkaJsServerSink implements SourceRecordWriter {}

export type KafkaJsSourceRecordWriterOptions = KafkaJsServerSinkOptions;
