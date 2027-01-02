/// <reference lib="esnext.disposable" preserve="true" />
import { Buffer } from 'node:buffer';
import { createConnection, type Socket } from 'node:net';
import { SourceError } from '../core/errors.js';
import { Scn } from './scn.js';

export interface OracleOlrPayload {
  readonly operation: 'begin' | 'commit' | 'insert' | 'update' | 'delete' | 'ddl' | 'checkpoint';
  readonly rowId: string | null;
  readonly schema: string | null;
  readonly table: string | null;
  readonly before: Readonly<Record<string, unknown>> | null;
  readonly after: Readonly<Record<string, unknown>> | null;
  readonly ddl: string | null;
}

export interface OracleOlrEvent {
  readonly scn: Scn | null;
  readonly timestamp: Date | null;
  readonly transactionId: string | null;
  readonly databaseName: string | null;
  readonly checkpointScn: Scn;
  readonly checkpointIndex: bigint;
  readonly payload: readonly OracleOlrPayload[];
}

const MAX_MESSAGE_LENGTH = 64 * 1024 * 1024;
const CONNECT_TIMEOUT_MS = 10_000;
const HANDSHAKE_TIMEOUT_MS = 10_000;
const STREAM_READ_TIMEOUT_MS = 1_000;

const MAX_BUFFERED_BYTES = 8 * 1024 * 1024;

/** @internal */
export class OracleOlrDisconnectedError extends SourceError {}

export class OracleOlrClient {
  private socket: Socket | null = null;
  private chunks: Buffer[] = [];
  private bufferedBytes = 0;
  private readonly waiters = new Set<() => void>();
  private failure: Error | null = null;
  private ended = false;
  private streaming = false;
  private disconnected = false;
  private startScn = Scn.NULL;
  private skipToStartScn = false;
  private previousConfirmedScn = 0n;

  constructor(
    private readonly host: string,
    private readonly port: number,
    private readonly sourceName: string,
  ) {}

  isConnected(): boolean {
    return this.streaming && !this.disconnected && this.socket !== null &&
      !this.socket.destroyed && !this.ended;
  }

  async connect(startScn: Scn, index: bigint | null, signal: AbortSignal): Promise<void> {
    if (!startScn.isAvailable()) throw new SourceError('Oracle OLR requires a saved or snapshot SCN');
    if (this.socket !== null) throw new SourceError('Oracle OLR client is already connected');
    signal.throwIfAborted();
    this.startScn = startScn;
    this.skipToStartScn = index === null;

    const socket = createConnection({ host: this.host, port: this.port });
    this.socket = socket;
    socket.setNoDelay(true);
    socket.on('data', (chunk: Buffer) => {
      this.chunks.push(chunk);
      this.bufferedBytes += chunk.length;
      if (this.bufferedBytes >= Math.max(MAX_BUFFERED_BYTES, (this.frameLength() ?? 0) + 4)) socket.pause();
      this.wakeWaiters();
    });
    socket.on('error', (error: Error) => {
      this.failure = error;
      this.wakeWaiters();
    });
    socket.on('end', () => {
      this.ended = true;
      this.wakeWaiters();
    });
    socket.on('close', () => {
      this.ended = true;
      this.wakeWaiters();
    });

    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => finish(new OracleOlrDisconnectedError(
        `Timed out connecting to Oracle OLR at ${this.host}:${this.port}`,
      )), CONNECT_TIMEOUT_MS);
      const onConnect = (): void => finish();
      const onError = (error: Error): void => finish(new OracleOlrDisconnectedError(
        `Could not connect to Oracle OLR at ${this.host}:${this.port}`,
        { cause: error },
      ));
      const onAbort = (): void => finish(signal.reason ?? new Error('Oracle OLR connection aborted'));
      const finish = (error?: unknown): void => {
        clearTimeout(timer);
        socket.off('connect', onConnect);
        socket.off('error', onError);
        signal.removeEventListener('abort', onAbort);
        if (error === undefined) resolve();
        else reject(error);
      };
      socket.once('connect', onConnect);
      socket.once('error', onError);
      signal.addEventListener('abort', onAbort, { once: true });
      if (signal.aborted) onAbort();
    });

    await this.sendRequest(0, signal);
    const info = decodeResponse(await this.readFrame(HANDSHAKE_TIMEOUT_MS, signal));
    if (info.code === 4) {
      await this.sendRequest(2, signal, { checkpointScn: startScn.toBigInt()!, checkpointIndex: index ?? 0n });
    } else if (info.code === 0) {
      await this.sendRequest(1, signal, { scn: startScn.toBigInt()! });
    } else {
      throw new SourceError(`Oracle OLR rejected INFO request with response code ${info.code}`);
    }

    const started = decodeResponse(await this.readFrame(HANDSHAKE_TIMEOUT_MS, signal));
    if (started.code !== 4) {
      throw new SourceError(`Oracle OLR did not enter streaming mode (response code ${started.code})`);
    }
    this.streaming = true;
  }

  async readEvent(signal: AbortSignal): Promise<OracleOlrEvent | null> {
    if (!this.isConnected()) return null;
    const message = await this.readFrame(STREAM_READ_TIMEOUT_MS, signal, true);
    if (message === null) return null;
    const event = parseEvent(parseLosslessJson(message.toString('utf8')));
    if (this.skipToStartScn) {
      if (event.scn === null || event.scn.compareTo(this.startScn) < 0) return null;
      this.skipToStartScn = false;
    }
    return event;
  }

  async confirm(scn: Scn, index: bigint | null = 0n, signal?: AbortSignal): Promise<void> {
    const value = scn.toBigInt();
    if (!this.isConnected() || value === null) return;
    if (this.previousConfirmedScn !== 0n && this.previousConfirmedScn < value && index !== null) {
      await this.sendRequest(3, signal, { checkpointScn: value, checkpointIndex: index });
    }
    if (this.previousConfirmedScn < value) this.previousConfirmedScn = value;
  }

  async disconnect(): Promise<void> {
    this.disconnected = true;
    this.streaming = false;
    const socket = this.socket;
    this.socket = null;
    this.wakeWaiters();
    if (socket !== null && !socket.destroyed) {
      await new Promise<void>((resolve) => {
        socket.once('close', resolve);
        socket.destroy();
        if (socket.destroyed) resolve();
      });
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.disconnect();
  }

  private async sendRequest(
    code: 0 | 1 | 2 | 3,
    signal?: AbortSignal,
    position: { readonly scn?: bigint; readonly checkpointScn?: bigint; readonly checkpointIndex?: bigint } = {},
  ): Promise<void> {
    const socket = this.socket;
    if (socket === null || socket.destroyed) throw new SourceError('Oracle OLR socket is not connected');
    signal?.throwIfAborted();
    const fields: Buffer[] = [];
    if (code !== 0) fields.push(encodeVarintField(1, BigInt(code)));
    if (this.sourceName.length > 0) fields.push(encodeStringField(2, this.sourceName));
    if (position.scn !== undefined) fields.push(encodeVarintField(3, position.scn));
    if (position.checkpointScn !== undefined) fields.push(encodeVarintField(8, position.checkpointScn));
    if (position.checkpointIndex !== undefined) fields.push(encodeVarintField(9, position.checkpointIndex));
    const payload = Buffer.concat(fields);
    if (payload.length > MAX_MESSAGE_LENGTH) throw new SourceError('Oracle OLR request exceeds the maximum message size');
    const frame = Buffer.allocUnsafe(payload.length + 4);
    frame.writeUInt32LE(payload.length, 0);
    payload.copy(frame, 4);
    await new Promise<void>((resolve, reject) => {
      const onAbort = (): void => finish(signal?.reason ?? new Error('Oracle OLR request aborted'));
      const finish = (error?: unknown): void => {
        signal?.removeEventListener('abort', onAbort);
        if (error === undefined) resolve();
        else reject(error);
      };
      signal?.addEventListener('abort', onAbort, { once: true });
      socket.write(frame, (error?: Error | null) => {
        if (error != null) finish(new OracleOlrDisconnectedError('Failed to send Oracle OLR request', { cause: error }));
        else finish();
      });
      if (signal?.aborted) onAbort();
    });
  }

  private async readFrame(timeoutMs: number, signal: AbortSignal, timeoutReturnsNull = false): Promise<Buffer | null> {
    const deadline = Date.now() + timeoutMs;
    while (true) {
      const length = this.frameLength();
      if (length !== null) {
        if (length > MAX_MESSAGE_LENGTH) {
          throw new SourceError(`Oracle OLR message length ${length} exceeds ${MAX_MESSAGE_LENGTH}`);
        }
        if (this.bufferedBytes >= length + 4) return this.takeBytes(length + 4).subarray(4);
      }
      if (this.failure !== null) throw new OracleOlrDisconnectedError('Oracle OLR connection failed', { cause: this.failure });
      if (this.ended || this.disconnected) {
        if (this.bufferedBytes > 0) {
          throw new OracleOlrDisconnectedError('Oracle OLR connection closed during a framed message');
        }
        return null;
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0 || !await this.waitForData(remaining, signal)) {
        if (timeoutReturnsNull) return null;
        throw new OracleOlrDisconnectedError('Timed out waiting for an Oracle OLR response');
      }
    }
  }

  private frameLength(): number | null {
    if (this.bufferedBytes < 4) return null;
    if (this.chunks[0]!.length < 4) this.chunks = [Buffer.concat(this.chunks)];
    return this.chunks[0]!.readUInt32LE(0);
  }

  private takeBytes(length: number): Buffer {
    const taken: Buffer[] = [];
    let remaining = length;
    let index = 0;
    while (remaining > 0) {
      const chunk = this.chunks[index]!;
      if (chunk.length <= remaining) {
        taken.push(chunk);
        remaining -= chunk.length;
        index++;
      } else {
        taken.push(chunk.subarray(0, remaining));
        this.chunks[index] = chunk.subarray(remaining);
        remaining = 0;
      }
    }
    this.chunks.splice(0, index);
    this.bufferedBytes -= length;
    if (this.bufferedBytes < MAX_BUFFERED_BYTES) this.socket?.resume();
    return taken.length === 1 ? taken[0]! : Buffer.concat(taken, length);
  }

  private async waitForData(timeoutMs: number, signal: AbortSignal): Promise<boolean> {
    signal.throwIfAborted();
    this.socket?.resume();
    return new Promise<boolean>((resolve, reject) => {
      let settled = false;
      const finish = (ready: boolean, error?: unknown): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        this.waiters.delete(onWake);
        signal.removeEventListener('abort', onAbort);
        if (error === undefined) resolve(ready);
        else reject(error);
      };
      const onWake = (): void => finish(true);
      const onAbort = (): void => finish(false, signal.reason ?? new Error('Oracle OLR read aborted'));
      const timer = setTimeout(() => finish(false), timeoutMs);
      this.waiters.add(onWake);
      signal.addEventListener('abort', onAbort, { once: true });
      if (signal.aborted) onAbort();
    });
  }

  private wakeWaiters(): void {
    for (const wake of [...this.waiters]) wake();
  }
}

function encodeVarintField(fieldNumber: number, value: bigint): Buffer {
  return Buffer.concat([encodeVarint(BigInt((fieldNumber << 3) | 0)), encodeVarint(value)]);
}

function encodeStringField(fieldNumber: number, value: string): Buffer {
  const encoded = Buffer.from(value, 'utf8');
  return Buffer.concat([
    encodeVarint(BigInt((fieldNumber << 3) | 2)),
    encodeVarint(BigInt(encoded.length)),
    encoded,
  ]);
}

function encodeVarint(value: bigint): Buffer {
  if (value < 0n) throw new SourceError('Oracle OLR protobuf unsigned integers must be non-negative');
  const bytes: number[] = [];
  let remaining = value;
  while (remaining > 0x7fn) {
    bytes.push(Number((remaining & 0x7fn) | 0x80n));
    remaining >>= 7n;
  }
  bytes.push(Number(remaining));
  return Buffer.from(bytes);
}

function decodeResponse(payload: Buffer | null): { readonly code: number } {
  if (payload === null) throw new OracleOlrDisconnectedError('Oracle OLR closed before completing the handshake');
  let position = 0;
  let code = 0;
  while (position < payload.length) {
    const tag = decodeVarint(payload, position);
    position = tag.next;
    const fieldNumber = Number(tag.value >> 3n);
    const wireType = Number(tag.value & 7n);
    if (wireType === 0) {
      const value = decodeVarint(payload, position);
      position = value.next;
      if (fieldNumber === 1) code = Number(value.value);
    } else if (wireType === 1) {
      position += 8;
    } else if (wireType === 2) {
      const length = decodeVarint(payload, position);
      position = length.next + Number(length.value);
    } else if (wireType === 5) {
      position += 4;
    } else {
      throw new SourceError(`Oracle OLR response contains unsupported protobuf wire type ${wireType}`);
    }
    if (position > payload.length) throw new SourceError('Oracle OLR response is truncated');
  }
  return Object.freeze({ code });
}

function decodeVarint(payload: Buffer, start: number): { readonly value: bigint; readonly next: number } {
  let value = 0n;
  let shift = 0n;
  let position = start;
  while (position < payload.length && shift <= 63n) {
    const byte = payload[position++]!;
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) return { value, next: position };
    shift += 7n;
  }
  throw new SourceError('Oracle OLR protobuf response contains an invalid varint');
}

function parseEvent(value: unknown): OracleOlrEvent {
  if (!isRecord(value)) throw new SourceError('Oracle OLR event must be a JSON object');
  const checkpointScnValue = value.c_scn;
  const checkpointScn = parseScn(checkpointScnValue, 'c_scn') ?? parseScn(value.scn, 'scn');
  if (checkpointScn === null) throw new SourceError('Oracle OLR event is missing c_scn and scn');
  const payloads = Array.isArray(value.payload) ? value.payload.map(parsePayload) : [];
  return Object.freeze({
    scn: parseScn(value.scn, 'scn'),
    timestamp: parseTimestamp(value.tm),
    transactionId: typeof value.xid === 'string' ? value.xid : null,
    databaseName: typeof value.db === 'string' ? value.db : null,
    checkpointScn,
    checkpointIndex: parseInteger(value.c_idx, 0n, 'c_idx'),
    payload: Object.freeze(payloads),
  });
}

function parsePayload(value: unknown): OracleOlrPayload {
  if (!isRecord(value)) throw new SourceError('Oracle OLR payload must be a JSON object');
  const op = typeof value.op === 'string' ? value.op.toLowerCase() : '';
  const operation = op === 'begin' ? 'begin'
    : op === 'commit' ? 'commit'
      : op === 'c' || op === 'insert' ? 'insert'
        : op === 'u' || op === 'update' ? 'update'
          : op === 'd' || op === 'delete' ? 'delete'
            : op === 'ddl' ? 'ddl'
              : op === 'chkpt' || op === 'checkpoint' ? 'checkpoint'
                : null;
  if (operation === null) throw new SourceError(`Oracle OLR payload has unsupported operation '${op}'`);
  const schema = isRecord(value.schema) ? value.schema : null;
  return Object.freeze({
    operation,
    rowId: typeof value.rid === 'string' ? value.rid : null,
    schema: typeof schema?.owner === 'string' ? schema.owner : null,
    table: typeof schema?.table === 'string' ? schema.table : typeof schema?.name === 'string' ? schema.name : null,
    before: isRecord(value.before) ? value.before : null,
    after: isRecord(value.after) ? value.after : null,
    ddl: typeof value.ddl === 'string' ? value.ddl : null,
  });
}

function parseScn(value: unknown, fieldName: string): Scn | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== 'string' && typeof value !== 'bigint' && typeof value !== 'number') {
    throw new SourceError(`Oracle OLR ${fieldName} must be an integer`);
  }
  try {
    return Scn.valueOf(value);
  } catch (error) {
    throw new SourceError(`Oracle OLR ${fieldName} is invalid`, { cause: error });
  }
}

function parseInteger(value: unknown, fallback: bigint, fieldName: string): bigint {
  if (value === undefined || value === null) return fallback;
  if (typeof value === 'string' && /^\d+$/.test(value)) return BigInt(value);
  if (typeof value === 'bigint' && value >= 0n) return value;
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return BigInt(value);
  throw new SourceError(`Oracle OLR ${fieldName} must be a non-negative exact integer`);
}

function parseTimestamp(value: unknown): Date | null {
  if (value === undefined || value === null) return null;
  let epoch: bigint;
  try {
    epoch = typeof value === 'bigint' ? value : BigInt(String(value));
  } catch (error) {
    throw new SourceError('Oracle OLR event timestamp must be an integer', { cause: error });
  }
  const abs = epoch < 0n ? -epoch : epoch;
  const milliseconds = abs < 4_000_000_000n ? epoch * 1_000n
    : abs < 4_000_000_000_000n ? epoch
      : abs < 4_000_000_000_000_000n ? epoch / 1_000n
        : epoch / 1_000_000n;
  const result = new Date(Number(milliseconds));
  if (!Number.isFinite(result.getTime())) throw new SourceError('Oracle OLR event timestamp is outside the supported date range');
  return result;
}

function parseLosslessJson(text: string): unknown {
  let position = 0;
  const whitespace = (): void => {
    while (/\s/.test(text[position] ?? '')) position++;
  };
  const string = (): string => {
    const start = position++;
    while (position < text.length) {
      const character = text[position++]!;
      if (character === '\\') position++;
      else if (character === '"') return JSON.parse(text.slice(start, position)) as string;
    }
    throw new SourceError('Oracle OLR event contains an unterminated JSON string');
  };
  const number = (): number | bigint | string => {
    const match = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/.exec(text.slice(position));
    if (match === null) throw new SourceError(`Oracle OLR event contains an invalid number at byte ${position}`);
    const raw = match[0];
    position += raw.length;
    if (/[.eE]/.test(raw)) return raw;
    const integer = BigInt(raw);
    return integer >= BigInt(Number.MIN_SAFE_INTEGER) && integer <= BigInt(Number.MAX_SAFE_INTEGER)
      ? Number(integer)
      : integer;
  };
  const value = (): unknown => {
    whitespace();
    const character = text[position];
    if (character === '"') return string();
    if (character === '{') {
      position++;
      whitespace();
      const result: Record<string, unknown> = {};
      if (text[position] === '}') { position++; return result; }
      while (position < text.length) {
        whitespace();
        if (text[position] !== '"') throw new SourceError('Oracle OLR event contains an invalid JSON object key');
        const key = string();
        whitespace();
        if (text[position++] !== ':') throw new SourceError('Oracle OLR event contains an invalid JSON object');
        result[key] = value();
        whitespace();
        const separator = text[position++];
        if (separator === '}') return result;
        if (separator !== ',') throw new SourceError('Oracle OLR event contains an invalid JSON object');
      }
      throw new SourceError('Oracle OLR event contains an unterminated JSON object');
    }
    if (character === '[') {
      position++;
      whitespace();
      const result: unknown[] = [];
      if (text[position] === ']') { position++; return result; }
      while (position < text.length) {
        result.push(value());
        whitespace();
        const separator = text[position++];
        if (separator === ']') return result;
        if (separator !== ',') throw new SourceError('Oracle OLR event contains an invalid JSON array');
      }
      throw new SourceError('Oracle OLR event contains an unterminated JSON array');
    }
    if (character === '-' || (character !== undefined && character >= '0' && character <= '9')) return number();
    if (text.startsWith('true', position)) { position += 4; return true; }
    if (text.startsWith('false', position)) { position += 5; return false; }
    if (text.startsWith('null', position)) { position += 4; return null; }
    throw new SourceError(`Oracle OLR event contains invalid JSON at byte ${position}`);
  };
  const parsed = value();
  whitespace();
  if (position !== text.length) throw new SourceError(`Oracle OLR event contains trailing JSON at byte ${position}`);
  return parsed;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
