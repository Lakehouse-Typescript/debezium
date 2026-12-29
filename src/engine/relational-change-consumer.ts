import { ConnectDataError, Struct } from '../connect/data.js';
import { Operation } from '../connect/envelope.js';
import { plainConnectValue } from '../connect/plain-value.js';
import { isUnavailableColumn } from '../connect/unavailable-column.js';
import type { SourceRecord } from '../connect/record.js';
import { isUnchangedToastColumn } from '../postgres/pgoutput.js';
import type { ChangeConsumer } from './debezium-engine.js';

export interface RelationalChange {
  readonly kind: 'INSERT' | 'UPDATE_BEFORE' | 'UPDATE_AFTER' | 'DELETE';
  readonly row: Record<string, unknown>;
  /** Both halves of an update share this original record and its source offset. */
  readonly record: SourceRecord;
}

export interface RelationalChangeConsumerOptions {
  /** Select one table topic. Other topics and tombstones are acknowledged with the batch. */
  readonly topic: string;
  /** Required fields in output order. Defaults to all fields present in each image. */
  readonly columns?: readonly string[];
  /** Resolve after the destination has durably accepted all changes in order. */
  readonly write: (changes: readonly RelationalChange[]) => void | Promise<void>;
}

function fields(value: unknown, label: string): Record<string, unknown> {
  if (value instanceof Struct) return Object.fromEntries(value.entries());
  if (value !== null && typeof value === 'object' &&
      (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null)) {
    return value as Record<string, unknown>;
  }
  throw new ConnectDataError('Expected a structured ' + label);
}

function image(value: unknown, label: string, columns: readonly string[] | undefined): Record<string, unknown> {
  const row = fields(value, label);
  const names = columns ?? Object.keys(row);
  if (!names.length) throw new ConnectDataError('Empty ' + label);
  return Object.fromEntries(names.map((name) => {
    if (!Object.hasOwn(row, name) || row[name] === undefined ||
        isUnavailableColumn(value as object, name) || isUnchangedToastColumn(value as object, name)) {
      throw new ConnectDataError('Unavailable column ' + name + ' in ' + label);
    }
    return [name, plainConnectValue(row[name])];
  }));
}

/** Deliver ordered, native row changes from Connect envelopes with one acknowledgement boundary per batch. */
export function relationalChangeConsumer(options: RelationalChangeConsumerOptions): ChangeConsumer<SourceRecord> {
  const { topic, write } = options;
  if (typeof topic !== 'string' || !topic.trim()) throw new ConnectDataError('Expected a table topic');
  if (typeof write !== 'function') throw new ConnectDataError('Expected a change writer');
  if (options.columns !== undefined && (!Array.isArray(options.columns) || !options.columns.length ||
      options.columns.some(name => typeof name !== 'string' || !name) ||
      new Set(options.columns).size !== options.columns.length)) {
    throw new ConnectDataError('Expected unique, non-empty column names');
  }
  const columns = options.columns?.slice();
  return {
    async handleBatch(records, committer) {
      const changes: RelationalChange[] = [];
      for (const record of records) {
        if (record.topic !== topic || record.value === null) continue;
        const event = fields(record.value, 'change envelope');
        switch (event.op) {
          case Operation.READ:
          case Operation.CREATE:
            changes.push({ kind: 'INSERT', row: image(event.after, 'after image', columns), record });
            break;
          case Operation.UPDATE: {
            const before = image(event.before, 'before image', columns);
            const after = image(event.after, 'after image', columns);
            const names = Object.keys(before);
            if (!columns && (names.length !== Object.keys(after).length || names.some(name => !Object.hasOwn(after, name)))) {
              throw new ConnectDataError('Expected matching update images');
            }
            changes.push({ kind: 'UPDATE_BEFORE', row: before, record }, { kind: 'UPDATE_AFTER', row: after, record });
            break;
          }
          case Operation.DELETE:
            changes.push({ kind: 'DELETE', row: image(event.before, 'before image', columns), record });
            break;
          default:
            throw new ConnectDataError('Expected a snapshot, create, update or delete envelope on ' + topic);
        }
      }
      if (changes.length) await write(changes);
      for (const record of records) committer.markProcessed(record);
      committer.markBatchFinished();
    },
  };
}
