import { ConnectDataError } from '../connect/data.js';
import { Lsn } from './lsn.js';

export class TxLogPosition {
  static readonly NULL_LEGACY = new TxLogPosition(Lsn.NULL, Lsn.NULL, 0, null);
  static readonly NULL = new TxLogPosition(Lsn.NULL, Lsn.NULL, 0, -1);

  constructor(
    readonly commitLsn: Lsn,
    readonly inTxLsn: Lsn,
    readonly operation: number,
    readonly commandId: number | null = null,
  ) {
    if (!(commitLsn instanceof Lsn) || !(inTxLsn instanceof Lsn)) {
      throw new ConnectDataError('SQL Server transaction positions require LSN values');
    }
    if (!Number.isSafeInteger(operation) || operation < 0) {
      throw new ConnectDataError('SQL Server transaction position operation must be a non-negative safe integer');
    }
    if (commandId !== null && (!Number.isSafeInteger(commandId) || commandId < -1)) {
      throw new ConnectDataError('SQL Server transaction position commandId must be null or an integer of at least -1');
    }
    Object.freeze(this);
  }

  static valueOf(
    commitLsn: Lsn | null,
    inTxLsn: Lsn | null,
    operation = 0,
    commandId: number | null = null,
  ): TxLogPosition {
    if (commitLsn === null && inTxLsn === null) {
      return commandId === null ? TxLogPosition.NULL_LEGACY : TxLogPosition.NULL;
    }
    return new TxLogPosition(commitLsn ?? Lsn.NULL, inTxLsn ?? Lsn.NULL, operation, commandId);
  }

  isAvailable(): boolean {
    return this.commitLsn.isAvailable() && this.inTxLsn.isAvailable();
  }

  equals(other: TxLogPosition): boolean {
    return this.commitLsn.equals(other.commitLsn) && this.inTxLsn.equals(other.inTxLsn) &&
      this.commandId === other.commandId;
  }

  compareTo(other: TxLogPosition): number {
    let comparison = this.commitLsn.compareTo(other.commitLsn);
    if (comparison !== 0) return comparison;

    if (this.commandId !== null && other.commandId !== null) {
      comparison = this.commandId - other.commandId;
      if (comparison !== 0) return comparison;
    }
    return this.inTxLsn.compareTo(other.inTxLsn);
  }

  toString(): string {
    if (this === TxLogPosition.NULL_LEGACY) return 'NULL';
    return `${this.commitLsn}(${this.inTxLsn},${this.operation},${this.commandId ?? 'null'})`;
  }
}
