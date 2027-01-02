/// <reference lib="esnext.disposable" preserve="true" />
import { ConnectDataError } from './data.js';

/** Signal sent to a running connector task through its in-process signal channel. */
export interface DebeziumSignal {
  readonly id: string;
  readonly type: string;
  readonly data: string;
  readonly additionalData?: Readonly<Record<string, unknown>>;
}

export type SnapshotSignalType = 'INCREMENTAL' | 'BLOCKING';

export interface SnapshotSignalCondition {
  readonly dataCollectionPattern: string;
  readonly filter: string | null;
}

export type SnapshotSignalCommand =
  | {
    readonly action: 'execute-snapshot';
    readonly type: SnapshotSignalType;
    readonly dataCollections: readonly string[];
    readonly surrogateKey: string | null;
    readonly additionalConditions: readonly SnapshotSignalCondition[];
  }
  | {
    readonly action: 'stop-snapshot';
    readonly type: SnapshotSignalType;
    readonly dataCollections: readonly string[] | null;
  }
  | {
    readonly action: 'pause-snapshot' | 'resume-snapshot' | 'snapshot-window-open' | 'snapshot-window-close';
  };

export interface LogSignalCommand {
  readonly action: 'log';
  readonly message: string;
}

export interface SchemaChangesSignalCommand {
  readonly action: 'schema-changes';
  readonly changes: string;
  readonly database: string;
  readonly schema: string | null;
}

export type StandardSignalCommand = SnapshotSignalCommand | LogSignalCommand | SchemaChangesSignalCommand;

/** Decodes Debezium's standard snapshot signal payloads. */
export function parseSnapshotSignal(signal: DebeziumSignal): SnapshotSignalCommand | null {
  if (typeof signal !== 'object' || signal === null || typeof signal.type !== 'string' ||
    typeof signal.data !== 'string') return null;
  const simpleActions = new Set([
    'pause-snapshot', 'resume-snapshot', 'snapshot-window-open', 'snapshot-window-close',
  ]);
  if (simpleActions.has(signal.type)) {
    return parseSignalData(signal.data) === null ? null : Object.freeze({ action: signal.type as
      'pause-snapshot' | 'resume-snapshot' | 'snapshot-window-open' | 'snapshot-window-close' });
  }
  if (signal.type !== 'execute-snapshot' && signal.type !== 'stop-snapshot') return null;
  const payload = parseSignalData(signal.data);
  if (payload === null) return null;
  const requestedType = payload.type === undefined || payload.type === null ? 'INCREMENTAL' : payload.type;
  if (typeof requestedType !== 'string') return null;
  const type = requestedType.toUpperCase();
  if (type !== 'INCREMENTAL' && type !== 'BLOCKING') return null;
  const rawCollections = payload['data-collections'];
  if (signal.type === 'execute-snapshot') {
    if (!Array.isArray(rawCollections) || rawCollections.length === 0 ||
      rawCollections.some((collection) => typeof collection !== 'string')) return null;
    const rawConditions = payload['additional-conditions'];
    if (rawConditions !== undefined && rawConditions !== null && !Array.isArray(rawConditions)) return null;
    const conditions: SnapshotSignalCondition[] = [];
    for (const condition of Array.isArray(rawConditions) ? rawConditions : []) {
      if (typeof condition !== 'object' || condition === null || Array.isArray(condition)) return null;
      const entry = condition as Record<string, unknown>;
      const dataCollectionPattern = entry['data-collection'];
      const filter = entry.filter;
      if (typeof dataCollectionPattern !== 'string' ||
        (filter !== undefined && filter !== null && typeof filter !== 'string')) return null;
      try {
        new RegExp(dataCollectionPattern, 'i');
      } catch {
        return null;
      }
      conditions.push(Object.freeze({
        dataCollectionPattern,
        filter: typeof filter === 'string' ? filter : null,
      }));
    }
    const surrogateKey = payload['surrogate-key'];
    if (surrogateKey !== undefined && surrogateKey !== null && typeof surrogateKey !== 'string') return null;
    return Object.freeze({
      action: 'execute-snapshot',
      type,
      dataCollections: Object.freeze((rawCollections as string[]).map((collection) => collection.trim())),
      surrogateKey: typeof surrogateKey === 'string' && surrogateKey.trim().length > 0 ? surrogateKey : null,
      additionalConditions: Object.freeze(conditions),
    });
  }
  if (rawCollections === undefined || rawCollections === null ||
    (Array.isArray(rawCollections) && rawCollections.length === 0)) {
    return Object.freeze({ action: 'stop-snapshot', type, dataCollections: null });
  }
  if (!Array.isArray(rawCollections) || rawCollections.some((collection) => typeof collection !== 'string')) return null;
  return Object.freeze({
    action: 'stop-snapshot',
    type,
    dataCollections: Object.freeze((rawCollections as string[]).map((collection) => collection.trim())),
  });
}

const SNAPSHOT_REQUESTS = new Set(['execute-snapshot', 'stop-snapshot', 'pause-snapshot', 'resume-snapshot']);

/** Rejects a snapshot signal that could not be decoded. Other types may belong to custom signal handlers. */
export function rejectUnreadableSignal(signal: DebeziumSignal): void {
  if (SNAPSHOT_REQUESTS.has(signal.type)) throw new ConnectDataError('The signal data is not valid');
}

/** Reports a signal that cannot be carried out. A signal row stays in its table, so failing would repeat on every start. */
export function warnIgnoredSignal(signal: DebeziumSignal, error: unknown): void {
  process.emitWarning(`Ignored signal '${signal.id}' of type '${signal.type}': ${errorText(error)}`, {
    code: 'DEBEZIUM_SIGNAL_IGNORED',
  });
}

/**
 * Reports an incremental snapshot that is given up, because it failed before it read a row or its table is gone. The
 * saved offset holds the snapshot, so failing would repeat on every start. A failure after the first row must stop
 * the connector instead, because rows would be missing.
 */
export function warnSkippedSnapshot(identifier: string, error: unknown): void {
  process.emitWarning(`Skipped the incremental snapshot of ${identifier}: ${errorText(error)}`, {
    code: 'DEBEZIUM_SNAPSHOT_SKIPPED',
  });
}

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** Decodes the standard Debezium signal actions while leaving custom types available to task handlers. */
export function parseStandardSignalCommand(signal: DebeziumSignal): StandardSignalCommand | null {
  const snapshotCommand = parseSnapshotSignal(signal);
  if (snapshotCommand !== null) return snapshotCommand;
  if (signal.type !== 'log' && signal.type !== 'schema-changes') return null;
  const payload = parseSignalData(signal.data);
  if (payload === null) return null;
  if (signal.type === 'log') {
    return typeof payload.message === 'string' && payload.message.length > 0
      ? Object.freeze({ action: 'log', message: payload.message })
      : null;
  }
  const changes = payload.changes;
  const database = payload.database;
  const schema = payload.schema;
  if (typeof changes !== 'string' || changes.length === 0 || typeof database !== 'string' || database.length === 0 ||
    (schema !== undefined && schema !== null && typeof schema !== 'string')) return null;
  return Object.freeze({
    action: 'schema-changes',
    changes,
    database,
    schema: typeof schema === 'string' ? schema : null,
  });
}

function parseSignalData(data: string): Record<string, unknown> | null {
  let parsed: unknown;
  try {
    parsed = data.length === 0 ? {} : JSON.parse(data) as unknown;
  } catch {
    return null;
  }
  return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
    ? parsed as Record<string, unknown>
    : null;
}

interface SignalWaiter {
  readonly resolve: (signal: DebeziumSignal | null) => void;
  abort?: () => void;
  cleanup?: () => void;
}

/** In-process signal channel with independent readers for each active source task. */
export class InProcessSignalChannel {
  private readonly signals: DebeziumSignal[] = [];
  private readonly pendingSignals: DebeziumSignal[] = [];
  private readonly waiters: SignalWaiter[] = [];
  private readonly readers = new Set<InProcessSignalChannel>();
  private open = true;
  private readersActivated = false;

  constructor(private readonly parent: InProcessSignalChannel | null = null) {}

  signal(signal: DebeziumSignal): void {
    if (!this.open) throw new ConnectDataError('In-process signal channel is closed');
    if (this.parent !== null) {
      this.parent.signal(signal);
      return;
    }
    if (typeof signal !== 'object' || signal === null || Array.isArray(signal)) {
      throw new ConnectDataError('Signal must be an object');
    }
    if (typeof signal.id !== 'string' || signal.id.length === 0) {
      throw new ConnectDataError('Signal id must be a non-empty string');
    }
    if (typeof signal.type !== 'string' || signal.type.length === 0) {
      throw new ConnectDataError('Signal type must be a non-empty string');
    }
    if (typeof signal.data !== 'string') throw new ConnectDataError('Signal data must be a string');
    const additionalData = signal.additionalData ?? {};
    if (typeof additionalData !== 'object' || additionalData === null || Array.isArray(additionalData)) {
      throw new ConnectDataError('Signal additionalData must be an object');
    }
    const queued = Object.freeze({
      id: signal.id,
      type: signal.type,
      data: signal.data,
      additionalData: Object.freeze({ ...additionalData }),
    });
    if (!this.readersActivated) this.pendingSignals.push(queued);
    this.enqueue(queued);
    if (this.readersActivated) {
      for (const reader of this.readers) reader.enqueue(queued);
    }
  }

  /** Creates a per-task reader that receives queued signals and later broadcasts. */
  createReader(): InProcessSignalChannel {
    const channel = this.parent ?? this;
    if (!channel.open) throw new ConnectDataError('In-process signal channel is closed');
    const reader = new InProcessSignalChannel(channel);
    if (channel.readersActivated && channel.readers.size === 0) {
      for (const signal of channel.signals) reader.enqueue(signal);
      channel.signals.length = 0;
    }
    channel.readers.add(reader);
    return reader;
  }

  /** Switches pending signals from startup replay to live per-task broadcast. */
  activateReaders(): void {
    if (this.parent !== null) {
      this.parent.activateReaders();
      return;
    }
    this.readersActivated = true;
    for (const signal of this.pendingSignals) {
      for (const reader of this.readers) reader.enqueue(signal);
    }
    this.pendingSignals.length = 0;
  }

  /** Reads the next queued signal, matching Debezium's one-record reader contract. */
  read(): readonly DebeziumSignal[] {
    if (!this.open) return Object.freeze([]);
    const signal = this.signals.shift();
    return signal === undefined ? Object.freeze([]) : Object.freeze([signal]);
  }

  /** Waits for the next signal and resolves with null when the channel closes. */
  next(abortSignal?: AbortSignal): Promise<DebeziumSignal | null> {
    if (!this.open || abortSignal?.aborted) return Promise.resolve(null);
    const signal = this.signals.shift();
    if (signal !== undefined) return Promise.resolve(signal);
    return new Promise((resolve) => {
      const waiter: SignalWaiter = { resolve };
      if (abortSignal !== undefined) {
        waiter.cleanup = () => abortSignal.removeEventListener('abort', waiter.abort!);
        waiter.abort = () => {
          const index = this.waiters.indexOf(waiter);
          if (index >= 0) this.waiters.splice(index, 1);
          this.resolveWaiter(waiter, null);
        };
        abortSignal.addEventListener('abort', waiter.abort, { once: true });
      }
      this.waiters.push(waiter);
      if (abortSignal?.aborted) waiter.abort?.();
    });
  }

  close(): void {
    if (this.parent !== null) {
      if (!this.open) return;
      this.open = false;
      this.signals.length = 0;
      for (const waiter of this.waiters.splice(0)) this.resolveWaiter(waiter, null);
      this.parent.readers.delete(this);
      return;
    }
    if (!this.open) return;
    this.open = false;
    this.signals.length = 0;
    this.pendingSignals.length = 0;
    for (const waiter of this.waiters.splice(0)) this.resolveWaiter(waiter, null);
    for (const reader of [...this.readers]) reader.close();
    this.readers.clear();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  get isOpen(): boolean {
    return this.open;
  }

  get queuedCount(): number {
    return this.signals.length;
  }

  private enqueue(signal: DebeziumSignal): void {
    if (!this.open) return;
    const waiter = this.waiters.shift();
    if (waiter === undefined) this.signals.push(signal);
    else this.resolveWaiter(waiter, signal);
  }

  private resolveWaiter(waiter: SignalWaiter, signal: DebeziumSignal | null): void {
    waiter.cleanup?.();
    waiter.resolve(signal);
  }
}
