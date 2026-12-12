import { ConnectDataError } from '../connect/data.js';

const LSN_LENGTH = 10;
const LSN_STRING_PATTERN = /^[0-9a-fA-F]{8}:[0-9a-fA-F]{8}:[0-9a-fA-F]{4}$/;

export class Lsn {
  static readonly NULL = new Lsn(null);
  static readonly ZERO = new Lsn(Buffer.alloc(LSN_LENGTH));

  private readonly bytes: Buffer | null;

  private constructor(bytes: Uint8Array | null) {
    this.bytes = bytes === null ? null : Buffer.from(bytes);
    Object.freeze(this);
  }

  static valueOf(value: string | Uint8Array | null): Lsn {
    if (value === null || value === 'NULL') return Lsn.NULL;
    if (typeof value !== 'string') {
      if (!(value instanceof Uint8Array)) {
        throw new ConnectDataError('SQL Server LSN must be a string, byte array, or null');
      }
      if (value.byteLength !== LSN_LENGTH) {
        throw new ConnectDataError(`SQL Server LSN byte arrays must contain exactly ${LSN_LENGTH} bytes`);
      }
      return new Lsn(value);
    }
    if (!LSN_STRING_PATTERN.test(value)) {
      throw new ConnectDataError('SQL Server LSN must use the 8:8:4 hexadecimal format');
    }
    return new Lsn(Buffer.from(value.replaceAll(':', ''), 'hex'));
  }

  isAvailable(): boolean {
    return this.bytes !== null;
  }

  getBinary(): Buffer | null {
    return this.bytes === null ? null : Buffer.from(this.bytes);
  }

  toString(): string {
    if (this.bytes === null) return 'NULL';
    const hex = this.bytes.toString('hex');
    return `${hex.slice(0, 8)}:${hex.slice(8, 16)}:${hex.slice(16)}`;
  }

  equals(other: Lsn): boolean {
    if (this.bytes === null || other.bytes === null) return this.bytes === other.bytes;
    return this.bytes.equals(other.bytes);
  }

  compareTo(other: Lsn): number {
    if (this.bytes === null) return other.bytes === null ? 0 : -1;
    if (other.bytes === null) return 1;
    return Buffer.compare(this.bytes, other.bytes);
  }

  isBetween(fromInclusive: Lsn, toExclusive: Lsn): boolean {
    return this.compareTo(fromInclusive) >= 0 && this.compareTo(toExclusive) < 0;
  }
}
