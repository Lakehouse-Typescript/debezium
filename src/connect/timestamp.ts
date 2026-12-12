import { ConnectDataError } from './data.js';

export interface EpochInstant {
  readonly epochSeconds: number | bigint;
  readonly nanoseconds: number;
}

export type EventTimestamp = Date | number | bigint | EpochInstant;

export interface EventTimestampValues {
  readonly milliseconds: bigint;
  readonly microseconds: bigint;
  readonly nanoseconds: bigint;
}

/** Convert a millisecond value, Date, or second-plus-nanosecond instant to Debezium's epoch fields. */
export function eventTimestampValues(timestamp: EventTimestamp): EventTimestampValues {
  if (timestamp instanceof Date) {
    const milliseconds = timestamp.getTime();
    if (!Number.isSafeInteger(milliseconds)) throw new ConnectDataError('Event timestamp must be a valid Date');
    return fromMilliseconds(BigInt(milliseconds));
  }
  if (typeof timestamp === 'number') {
    if (!Number.isSafeInteger(timestamp)) {
      throw new ConnectDataError('Numeric event timestamps must be safe integer epoch milliseconds');
    }
    return fromMilliseconds(BigInt(timestamp));
  }
  if (typeof timestamp === 'bigint') return fromMilliseconds(timestamp);
  if (typeof timestamp !== 'object' || timestamp === null || Array.isArray(timestamp)) {
    throw new ConnectDataError('Event timestamp must be a Date, epoch milliseconds, or EpochInstant');
  }

  const seconds = timestamp.epochSeconds;
  const nanos = timestamp.nanoseconds;
  if (typeof seconds !== 'bigint' && (typeof seconds !== 'number' || !Number.isSafeInteger(seconds))) {
    throw new ConnectDataError('EpochInstant epochSeconds must be a bigint or safe integer');
  }
  if (!Number.isInteger(nanos) || nanos < 0 || nanos > 999_999_999) {
    throw new ConnectDataError('EpochInstant nanoseconds must be an integer between 0 and 999999999');
  }

  const epochSeconds = typeof seconds === 'bigint' ? seconds : BigInt(seconds);
  return Object.freeze({
    milliseconds: epochSeconds * 1_000n + BigInt(Math.floor(nanos / 1_000_000)),
    microseconds: epochSeconds * 1_000_000n + BigInt(Math.floor(nanos / 1_000)),
    nanoseconds: epochSeconds * 1_000_000_000n + BigInt(nanos),
  });
}

function fromMilliseconds(milliseconds: bigint): EventTimestampValues {
  return Object.freeze({
    milliseconds,
    microseconds: milliseconds * 1_000n,
    nanoseconds: milliseconds * 1_000_000n,
  });
}
