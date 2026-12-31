import { setTimeout as delay } from 'node:timers/promises';
import { ConnectDataError } from '../connect/data.js';

interface BatchPublisher<Entry, Response> {
  readonly destination: string;
  readonly maxRetries: number;
  readonly retryIntervalMs: number;
  send(entries: Entry[]): Promise<Response>;
  failedEntries(entries: readonly Entry[], response: Response): Entry[];
}

interface BatchOptions<R, Entry, Response> extends BatchPublisher<Entry, Response> {
  readonly maxEntries: number;
  readonly maxBytes: number;
  prepare(record: R, index: number): { entry: Entry; bytes: number; orderingKey: string | undefined } | null;
}

/** Keep a later change for the same key out of the request until any retries have finished. */
export async function publishAwsBatches<R, Entry, Response>(
  records: readonly R[],
  options: BatchOptions<R, Entry, Response>,
  acknowledge?: (record: R) => void,
): Promise<void> {
  const keys = new Set<string>();
  const batch: R[] = [];
  let entries: Entry[] = [];
  let bytes = 0;
  const flush = async () => {
    await publishAwsBatch(entries, options);
    for (const record of batch) {
      acknowledge?.(record);
    }
    keys.clear();
    batch.length = 0;
    entries = [];
    bytes = 0;
  };
  for (const [index, record] of records.entries()) {
    const item = options.prepare(record, index);
    if (item === null) {
      acknowledge?.(record);
      continue;
    }
    if (item.bytes > options.maxBytes) {
      throw new ConnectDataError(`Record for ${options.destination} exceeds the ${options.maxBytes} byte request limit`);
    }
    if (batch.length === options.maxEntries || bytes + item.bytes > options.maxBytes ||
        (item.orderingKey !== undefined && keys.has(item.orderingKey))) {
      await flush();
    }
    if (item.orderingKey !== undefined) {
      keys.add(item.orderingKey);
    }
    entries.push(item.entry);
    batch.push(record);
    bytes += item.bytes;
  }
  if (entries.length > 0) {
    await flush();
  }
}

/** A request failure and a partial response use the same retry budget. */
async function publishAwsBatch<Entry, Response>(
  entries: Entry[],
  publisher: BatchPublisher<Entry, Response>,
): Promise<void> {
  let pending = entries;
  for (let attempt = 0; ; attempt++) {
    let response: Response;
    try {
      response = await publisher.send(pending);
    } catch (error) {
      if (isRejectedAwsRequest(error)) {
        throw error;
      }
      if (attempt >= publisher.maxRetries) {
        throw new ConnectDataError(`Failed to publish to ${publisher.destination} after ${attempt + 1} attempts`, { cause: error });
      }
      await delay(publisher.retryIntervalMs);
      continue;
    }

    // Validate outside the catch. An invalid receipt cannot tell us which entries to resend.
    pending = publisher.failedEntries(pending, response);
    if (pending.length === 0) {
      return;
    }
    if (attempt >= publisher.maxRetries) {
      throw new ConnectDataError(`${pending.length} records failed for ${publisher.destination} after ${attempt + 1} attempts`);
    }
    await delay(publisher.retryIntervalMs);
  }
}

/** The AWS SDK adds `$metadata` to every error, including connection failures. */
export function isRejectedAwsRequest(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }
  const { name = '', $metadata, $retryable } = error as {
    name?: string; $metadata?: { httpStatusCode?: number }; $retryable?: object;
  };
  const status = $metadata?.httpStatusCode ?? 0;
  return status >= 400 && status < 500 && status !== 408 && status !== 429 &&
    $retryable === undefined && !/throttl|overlimit|provisionedthroughputexceeded/i.test(name);
}
