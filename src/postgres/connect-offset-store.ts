import type { Checkpoint, OffsetStore, SourceIdentity } from '../core/offset-store.js';
import { CheckpointError } from '../core/errors.js';
import type { SourceOffset, SourcePartition } from '../connect/connector.js';
import { canonicalSourcePartition, type SourceOffsetEntry, type SourceOffsetStore } from '../connect/offset-store.js';
import type { NormalizedPostgresConnectorOptions } from './config.js';
import { lsnToBigInt, normalizeLsn } from './protocol.js';

const OFFSET_METADATA_KEY = '__debezium_typescript';

interface OffsetCheckpointMetadata {
  readonly version: 1;
  readonly identity: Checkpoint['identity'];
  readonly lsn: string;
  readonly snapshotCompleted: boolean;
}

export class ConnectPostgresOffsetStore implements OffsetStore {
  private readonly partition: SourcePartition;
  private readonly fallbackIdentity: SourceIdentity;
  private readonly staged = new Map<bigint, SourceOffset>();
  private pendingSave = Promise.resolve();

  constructor(
    private readonly offsets: SourceOffsetStore,
    options: NormalizedPostgresConnectorOptions,
    sinkIdentity: string,
  ) {
    this.partition = Object.freeze({ server: options.topicPrefix });
    this.fallbackIdentity = Object.freeze({
      ...options.identity,
      sinkIdentity,
    });
  }

  async load(): Promise<Checkpoint | null> {
    await this.pendingSave;
    const offset = await this.offsets.getOffset(this.partition);
    if (offset === null) return null;

    if (Object.hasOwn(offset, OFFSET_METADATA_KEY)) {
      const metadata = parseCheckpointMetadata(offset[OFFSET_METADATA_KEY]);
      return Object.freeze({
        version: 1,
        identity: this.withCurrentOptions(metadata.identity),
        lsn: normalizeLsn(metadata.lsn),
        snapshotCompleted: metadata.snapshotCompleted,
      });
    }

    if (!Object.hasOwn(offset, 'lsn')) return null;
    const lsn = lsnFromOffset(offset.lsn);
    const snapshot = offset.snapshot;
    const snapshotCompleted = offset.snapshot_completed === true ||
      snapshot === false || snapshot === 'false' || snapshot === undefined;
    return Object.freeze({
      version: 1,
      identity: this.fallbackIdentity,
      lsn,
      snapshotCompleted,
    });
  }

  /**
   * Connect lets users change a connector's options between runs, for example to capture one more table. Only the
   * parts that say where the position belongs have to match.
   */
  private withCurrentOptions(saved: SourceIdentity): SourceIdentity {
    const { host, port, database, slotName, systemIdentifier } = saved;
    return Object.freeze({
      ...this.fallbackIdentity,
      host,
      port,
      database,
      slotName,
      ...(systemIdentifier === undefined ? {} : { systemIdentifier }),
    });
  }

  stage(entries: readonly SourceOffsetEntry[]): void {
    // Keep record offsets in memory until the connector completes the transaction.
    for (const { partition, offset } of entries) {
      if (canonicalSourcePartition(partition) !== canonicalSourcePartition(this.partition)) {
        throw new CheckpointError('PostgreSQL source offset belongs to a different partition');
      }
      if (offset.lsn !== undefined) {
        this.staged.set(lsnToBigInt(lsnFromOffset(offset.lsn)), offset);
      }
    }
  }

  save(checkpoint: Checkpoint): Promise<void> {
    const operation = this.pendingSave.then(() => this.saveCheckpoint(checkpoint));
    this.pendingSave = operation.catch(() => undefined);
    return operation;
  }

  private async saveCheckpoint(checkpoint: Checkpoint): Promise<void> {
    const lsn = normalizeLsn(checkpoint.lsn);
    const lsnValue = lsnToBigInt(lsn);
    const completed = [...this.staged].filter(([position]) => position <= lsnValue);
    const latest = completed.reduce<readonly [bigint, SourceOffset] | undefined>(
      (current, entry) => current === undefined || entry[0] >= current[0] ? entry : current,
      undefined,
    );
    const previous = latest?.[1] ?? await this.offsets.getOffset(this.partition) ?? {};
    const snapshot = checkpoint.snapshotCompleted
      ? previous.snapshot === 'incremental' ? 'incremental' : 'false'
      : (previous.snapshot === 'true' || previous.snapshot === true ? previous.snapshot : 'true');
    const metadata: OffsetCheckpointMetadata = Object.freeze({
      version: 1,
      identity: checkpoint.identity,
      lsn,
      snapshotCompleted: checkpoint.snapshotCompleted,
    });
    const offset = Object.freeze({
      ...previous,
      lsn: lsnValue,
      lsn_proc: lsnValue,
      lsn_commit: lsnValue,
      snapshot,
      snapshot_completed: checkpoint.snapshotCompleted,
      last_snapshot_record: previous.last_snapshot_record === true,
      [OFFSET_METADATA_KEY]: metadata,
    });
    await this.offsets.commit(this.partition, offset);
    // The replication slot can advance only after the checkpoint is durable.
    await this.offsets.flush?.();
    for (const [position, value] of completed) {
      if (this.staged.get(position) === value) this.staged.delete(position);
    }
  }

  async close(): Promise<void> {
    await this.pendingSave;
    this.staged.clear();
  }
}

/** Kafka, Redis, and Java's offset files return every integer as a bigint. */
function parseCheckpointMetadata(value: unknown): OffsetCheckpointMetadata {
  if (!isRecord(value) || Number(value.version) !== 1 ||
    !isRecord(value.identity) || typeof value.lsn !== 'string' ||
    typeof value.snapshotCompleted !== 'boolean') {
    throw new CheckpointError('PostgreSQL Connect offset contains invalid TypeScript checkpoint metadata');
  }
  return {
    version: 1,
    identity: { ...value.identity, port: Number(value.identity.port) } as unknown as Checkpoint['identity'],
    lsn: value.lsn,
    snapshotCompleted: value.snapshotCompleted,
  };
}

function lsnFromOffset(value: unknown): string {
  let position: bigint;
  if (typeof value === 'bigint') position = value;
  else if (typeof value === 'number' && Number.isSafeInteger(value)) position = BigInt(value);
  else if (typeof value === 'string' && /^\d+$/.test(value)) position = BigInt(value);
  else {
    throw new CheckpointError('PostgreSQL Connect offset lsn must be an exact integer');
  }
  if (position < 0n || position > 0xffff_ffff_ffff_ffffn) {
    throw new CheckpointError('PostgreSQL Connect offset lsn must fit an unsigned 64-bit integer');
  }
  const high = Number(position >> 32n).toString(16).toUpperCase();
  const low = Number(position & 0xffff_ffffn).toString(16).toUpperCase().padStart(8, '0');
  return normalizeLsn(high + '/' + low);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
