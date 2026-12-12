import { ConfigurationError } from '../core/errors.js';

export class Scn {
  static readonly NULL = new Scn(null);
  static readonly ONE = new Scn(1n);

  private constructor(private readonly value: bigint | null) {
    Object.freeze(this);
  }

  static valueOf(value: string | bigint | number | null | undefined): Scn {
    if (value === null || value === undefined) return Scn.NULL;
    if (typeof value === 'number') {
      if (!Number.isSafeInteger(value) || value < 0) throw new ConfigurationError('Oracle SCN must be a non-negative exact integer');
      return new Scn(BigInt(value));
    }
    if (typeof value === 'bigint') {
      if (value < 0n) throw new ConfigurationError('Oracle SCN must be non-negative');
      return new Scn(value);
    }
    if (!/^\d+$/.test(value)) throw new ConfigurationError(`Oracle SCN ${value} is invalid`);
    return new Scn(BigInt(value));
  }

  isNull(): boolean {
    return this.value === null;
  }

  isAvailable(): boolean {
    return this.value !== null;
  }

  toBigInt(): bigint | null {
    return this.value;
  }

  add(value: Scn): Scn {
    if (this.value === null) return value;
    if (value.value === null) return this;
    return new Scn(this.value + value.value);
  }

  subtract(value: Scn): Scn {
    if (this.value === null || value.value === null || this.value < value.value) return Scn.NULL;
    return new Scn(this.value - value.value);
  }

  compareTo(other: Scn): number {
    if (this.value === null) return other.value === null ? 0 : -1;
    if (other.value === null) return 1;
    return this.value < other.value ? -1 : this.value > other.value ? 1 : 0;
  }

  toString(): string {
    return this.value?.toString() ?? '0';
  }
}
