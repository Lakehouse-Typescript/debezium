import type { Checkpoint, OffsetStore, SourceIdentity } from '../core/offset-store.js';
import { CheckpointError } from '../core/errors.js';
import type { SourcePartition } from '../connect/connector.js';
import type { SourceOffsetStore } from '../connect/offset-store.js';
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
    const offset = await this.offsets.getOffset(this.partition);
    if (offset === null) return null;

    if (Object.hasOwn(offset, OFFSET_METADATA_KEY)) {
      const metadata = parseCheckpointMetadata(offset[OFFSET_METADATA_KEY]);
      return Object.freeze({
        version: 1,
        identity: metadata.identity,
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

  async save(checkpoint: Checkpoint): Promise<void> {
    const previous = await this.offsets.getOffset(this.partition) ?? {};
    const lsn = normalizeLsn(checkpoint.lsn);
    const lsnValue = lsnToBigInt(lsn);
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
  }

  async close(): Promise<void> {}
}

function parseCheckpointMetadata(value: unknown): OffsetCheckpointMetadata {
  if (!isRecord(value) || value.version !== 1 ||
    !isRecord(value.identity) || typeof value.lsn !== 'string' ||
    typeof value.snapshotCompleted !== 'boolean') {
    throw new CheckpointError('PostgreSQL Connect offset contains invalid TypeScript checkpoint metadata');
  }
  return {
    version: 1,
    identity: value.identity as unknown as Checkpoint['identity'],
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
