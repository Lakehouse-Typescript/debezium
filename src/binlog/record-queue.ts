import type { SourceRecord } from '../connect/record.js';

interface QueuedBatch {
  readonly records: readonly SourceRecord[];
  readonly bytes: number;
}

export interface RecordQueueLimits {
  readonly batches: number;
  readonly records: number;
  readonly bytes: number;
}

/** Hands records from the capture side to `poll()` and makes the capture side wait while enough of them are queued. */
export class RecordBatchQueue {
  private readonly queue: QueuedBatch[] = [];
  private readonly waiters = new Set<() => void>();
  private records = 0;
  private bytes = 0;
  private closed = false;
  private failure: Error | null = null;

  constructor(private readonly limits: RecordQueueLimits) {}

  /** Returns false when the queue was closed or the signal aborted before the batch could be added. */
  async push(records: readonly SourceRecord[], signal: AbortSignal, bytes = 0): Promise<boolean> {
    if (records.length === 0) return true;
    while (true) {
      if (signal.aborted || this.closed || this.failure !== null) return false;
      if (this.queue.length === 0 || (
        this.queue.length < this.limits.batches &&
        this.records + records.length <= this.limits.records &&
        this.bytes + bytes <= this.limits.bytes
      )) {
        this.queue.push({ records, bytes });
        this.records += records.length;
        this.bytes += bytes;
        this.notify();
        return true;
      }
      await this.changed(signal);
    }
  }

  /** Returns up to `maxRecords` records in order, or more when a single batch is larger; null once the queue is closed. */
  async take(signal: AbortSignal, maxRecords: number): Promise<readonly SourceRecord[] | null> {
    while (true) {
      if (this.failure !== null) throw this.failure;
      if (signal.aborted) return null;
      if (this.queue.length > 0) {
        let batches = 0;
        let records = 0;
        while (batches < this.queue.length &&
          (batches === 0 || records + this.queue[batches]!.records.length <= maxRecords)) {
          records += this.queue[batches++]!.records.length;
        }
        const taken = this.queue.splice(0, batches);
        this.records -= records;
        for (const batch of taken) this.bytes -= batch.bytes;
        this.notify();
        return taken.length === 1 ? taken[0]!.records : taken.flatMap((batch) => batch.records);
      }
      if (this.closed) return null;
      await this.changed(signal);
    }
  }

  /** Lets `take()` return what is queued and then null. */
  finish(): void {
    this.closed = true;
    this.notify();
  }

  fail(error: Error): void {
    this.failure ??= error;
    this.notify();
  }

  private changed(signal: AbortSignal): Promise<void> {
    return new Promise<void>((resolve) => {
      const wake = (): void => {
        signal.removeEventListener('abort', wake);
        this.waiters.delete(wake);
        resolve();
      };
      this.waiters.add(wake);
      signal.addEventListener('abort', wake, { once: true });
    });
  }

  private notify(): void {
    for (const wake of [...this.waiters]) wake();
  }
}
