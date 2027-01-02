/// <reference lib="esnext.disposable" preserve="true" />
import type { ConnectorConfig } from '../connect/connector.js';
import {
  canonicalSourcePartition,
  type SourceOffsetEntry,
  type SourceOffsetStore,
} from '../connect/offset-store.js';
import type { SourceOffset, SourcePartition } from '../connect/connector.js';
import { ConnectDataError } from '../connect/data.js';

export interface OffsetCommitPolicy {
  performCommit(numberOfMessagesSinceLastCommit: number, timeSinceLastCommitMs: number): boolean;
}

export class AlwaysCommitOffsetPolicy implements OffsetCommitPolicy {
  performCommit(): boolean {
    return true;
  }
}

export class PeriodicCommitOffsetPolicy implements OffsetCommitPolicy {
  constructor(readonly minimumTimeMs = 60_000) {
    if (!Number.isSafeInteger(minimumTimeMs) || minimumTimeMs < 0) {
      throw new ConnectDataError('offset.flush.interval.ms must be a non-negative safe integer');
    }
  }

  performCommit(_numberOfMessagesSinceLastCommit: number, timeSinceLastCommitMs: number): boolean {
    return timeSinceLastCommitMs >= this.minimumTimeMs;
  }
}

export const OffsetCommitPolicies = Object.freeze({
  always: (): OffsetCommitPolicy => new AlwaysCommitOffsetPolicy(),
  periodic: (minimumTimeMs = 60_000): OffsetCommitPolicy => new PeriodicCommitOffsetPolicy(minimumTimeMs),
  or: (first: OffsetCommitPolicy, second: OffsetCommitPolicy | null | undefined): OffsetCommitPolicy =>
    second == null ? first : Object.freeze({
      performCommit: (count: number, elapsedMs: number) =>
        first.performCommit(count, elapsedMs) || second.performCommit(count, elapsedMs),
    }),
  and: (first: OffsetCommitPolicy, second: OffsetCommitPolicy | null | undefined): OffsetCommitPolicy =>
    second == null ? first : Object.freeze({
      performCommit: (count: number, elapsedMs: number) =>
        first.performCommit(count, elapsedMs) && second.performCommit(count, elapsedMs),
    }),
});

export function resolveOffsetCommitPolicy(
  config: ConnectorConfig,
  policy?: OffsetCommitPolicy,
): OffsetCommitPolicy {
  if (policy !== undefined) return policy;
  const configuredPolicy = config['offset.commit.policy'];
  if (configuredPolicy !== undefined) {
    if (configuredPolicy === 'always' ||
      configuredPolicy === 'io.debezium.engine.spi.OffsetCommitPolicy$AlwaysCommitOffsetPolicy') {
      return new AlwaysCommitOffsetPolicy();
    }
    if (configuredPolicy !== 'periodic' &&
      configuredPolicy !== 'io.debezium.engine.spi.OffsetCommitPolicy$PeriodicCommitOffsetPolicy') {
      throw new ConnectDataError(`Unsupported offset.commit.policy '${String(configuredPolicy)}'`);
    }
  }
  const configuredInterval = config['offset.flush.interval.ms'];
  const minimumTimeMs = configuredInterval === undefined ? 60_000 : Number(configuredInterval);
  return new PeriodicCommitOffsetPolicy(minimumTimeMs);
}

export class EngineOffsetCommitStore implements SourceOffsetStore {
  private readonly pending = new Map<string, SourceOffsetEntry>();
  private pendingOperation = Promise.resolve();
  private messagesSinceLastCommit = 0;
  private lastCommitAt = 0;
  private closing = false;
  private closed = false;
  private closeOperation: Promise<void> | null = null;

  constructor(
    private readonly delegate: SourceOffsetStore,
    private readonly policy: OffsetCommitPolicy,
  ) {}

  async getOffset(partition: SourcePartition): Promise<SourceOffset | null> {
    this.assertOpen();
    await this.pendingOperation;
    this.assertOpen();
    const pending = this.pending.get(canonicalSourcePartition(partition));
    return pending === undefined ? this.delegate.getOffset(partition) : structuredClone(pending.offset);
  }

  async getOffsets(): Promise<readonly SourceOffsetEntry[]> {
    this.assertOpen();
    await this.pendingOperation;
    this.assertOpen();
    const entries = new Map<string, SourceOffsetEntry>();
    for (const entry of await this.delegate.getOffsets()) {
      entries.set(canonicalSourcePartition(entry.partition), entry);
    }
    for (const [key, entry] of this.pending) entries.set(key, entry);
    return Object.freeze([...entries.values()].map((entry) => Object.freeze({
      partition: structuredClone(entry.partition),
      offset: structuredClone(entry.offset),
    })));
  }

  commit(partition: SourcePartition, offset: SourceOffset): Promise<void> {
    return this.commitBatch([{ partition, offset }]);
  }

  commitBatch(entries: readonly SourceOffsetEntry[]): Promise<void> {
    this.assertOpen();
    return this.enqueue(async () => {
      for (const entry of entries) {
        const key = canonicalSourcePartition(entry.partition);
        this.pending.set(key, Object.freeze({
          partition: structuredClone(entry.partition),
          offset: structuredClone(entry.offset),
        }));
      }
      this.messagesSinceLastCommit += entries.length;
      await this.flushIfDue();
    });
  }

  commitIfDue(): Promise<void> {
    this.assertOpen();
    return this.enqueue(() => this.flushIfDue());
  }

  replaceOffsets(entries: readonly SourceOffsetEntry[]): Promise<void> {
    this.assertOpen();
    return this.enqueue(async () => {
      await this.delegate.replaceOffsets(entries);
      this.pending.clear();
      this.messagesSinceLastCommit = 0;
      this.lastCommitAt = 0;
    });
  }

  flush(): Promise<void> {
    this.assertOpen();
    return this.enqueue(() => this.flushPending());
  }

  close(): Promise<void> {
    if (this.closeOperation !== null) return this.closeOperation;
    this.closing = true;
    this.closeOperation = this.enqueue(async () => {
      await this.flushPending();
      this.closed = true;
    });
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.pendingOperation.then(operation);
    this.pendingOperation = result.then(() => undefined, () => undefined);
    return result;
  }

  private async flushPending(): Promise<void> {
    if (this.pending.size === 0) return;
    await this.delegate.commitBatch([...this.pending.values()]);
    this.pending.clear();
    this.messagesSinceLastCommit = 0;
    this.lastCommitAt = Date.now();
  }

  private async flushIfDue(): Promise<void> {
    const timeSinceLastCommitMs = Math.max(0, Date.now() - this.lastCommitAt);
    if (this.policy.performCommit(this.messagesSinceLastCommit, timeSinceLastCommitMs)) {
      await this.flushPending();
    }
  }

  private assertOpen(): void {
    if (this.closing || this.closed) throw new ConnectDataError('Engine source offset store is closed');
  }
}
