import { ConnectDataError } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';
import { JavaSimpleDateFormat } from './java-simple-date-format.js';

/** Kafka Connect TimestampRouter, using the Kafka record timestamp and UTC format. */
export class TimestampRouter<R extends ConnectRecord<R>> implements Transformation<R> {
  private topicFormat = '${topic}-${timestamp}';
  private timestampFormat = new JavaSimpleDateFormat('yyyyMMddHHmmss', 'UTC');

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const topicFormat = config['topic.format'] ?? '${topic}-${timestamp}';
    if (typeof topicFormat !== 'string') throw new ConnectDataError('topic.format must be a string');
    const timestampFormat = config['timestamp.format'] ?? 'yyyyMMddHHmmss';
    if (typeof timestampFormat !== 'string') throw new ConnectDataError('timestamp.format must be a string');
    this.topicFormat = topicFormat;
    this.timestampFormat = new JavaSimpleDateFormat(timestampFormat, 'UTC');
  }

  apply(record: R): R {
    if (record.timestamp === null) throw new ConnectDataError('TimestampRouter requires a non-null record timestamp');
    if (record.topic === null) throw new ConnectDataError('TimestampRouter requires a non-null record topic');
    if (!Number.isSafeInteger(record.timestamp)) throw new ConnectDataError('Record timestamp must be a safe integer');
    const formattedTimestamp = this.timestampFormat.format(new Date(record.timestamp));
    const topic = this.topicFormat.replace(/\$\{topic\}/gi, () => record.topic!)
      .replace(/\$\{timestamp\}/gi, () => formattedTimestamp);
    return record.newRecord(
      topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}
