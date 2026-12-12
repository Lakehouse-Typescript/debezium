import { Envelope, EnvelopeFieldName, Operation } from '../connect/envelope.js';
import { Struct } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export class ReadToInsertEvent<R extends ConnectRecord<R>> implements Transformation<R> {
  configure(_config: Readonly<Record<string, unknown>>): void {}

  apply(record: R): R {
    if (!(record.value instanceof Struct) || !Envelope.isEnvelopeSchema(record.valueSchema) ||
      record.valueSchema?.field(EnvelopeFieldName.OPERATION) === undefined ||
      record.value.get<unknown>(EnvelopeFieldName.OPERATION) !== Operation.READ) {
      return record;
    }

    const value = new Struct(record.value.schema);
    for (const field of record.value.schema.fields) {
      if (record.value.has(field.name)) value.put(field.name, field.name === EnvelopeFieldName.OPERATION
        ? Operation.CREATE
        : record.value.get(field.name));
    }
    return record.newRecord(
      record.topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}
