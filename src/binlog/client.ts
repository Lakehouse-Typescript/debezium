import type ZongJi from '@vlasky/zongji';
import type { AnyBinlogEvent, BinlogEventByTypeName, ColumnSchema, TableMapEntry } from '@vlasky/zongji';
import type { ConnectionOptions } from 'mysql2';
import { ConnectDataError } from '../connect/data.js';
import { optionalDependency } from '../core/optional-dependency.js';

const optionalVlaskyZongji = optionalDependency<typeof import('@vlasky/zongji')>('@vlasky/zongji');

const BLOB_TYPE = 252;
const GEOMETRY_TYPE = 255;
/** How often the server sends an event on an idle connection, and how long silence is accepted before reconnecting. */
const HEARTBEAT_PERIOD_MS = 10_000;
const SILENCE_LIMIT_MS = 60_000;

export type TableMapEvent = BinlogEventByTypeName<'TableMap'>;

export interface BinlogStartOptions {
  readonly filename?: string;
  readonly position?: number;
  readonly gtidSet?: string;
  readonly startAtEnd?: boolean;
}

export interface BinlogClientHooks {
  /** Says whether the rows of a table are wanted; the client does not decode the others. */
  readonly captures: (database: string, table: string) => boolean;
  /** Gives the columns a table had when the event was written, for events that do not carry their names. */
  readonly columns: (event: TableMapEvent) => Promise<readonly ColumnSchema[]>;
  /**
   * Receives every event with the GTIDs executed once it is applied. The set is only known for events that complete a
   * transaction or statement, and undefined when the server does not use GTIDs.
   */
  readonly event: (event: AnyBinlogEvent, gtids: string | undefined) => void;
  readonly failed: (error: Error) => void;
}

interface ExecutedGtids {
  add(gtid: unknown): void;
  toString(): string;
}

/** The parts of the binlog client that this connector replaces or uses beyond its public API. */
interface ClientInternals {
  tableMap: Record<number, TableMapEntry>;
  connection: { pause(): void; resume(): void; query(sql: string, done: (error: Error | null) => void): void } | null | undefined;
  stopped: boolean;
  _executedGtids?: ExecutedGtids | null;
  _pendingGtid?: unknown;
  _skipSchema(database: string, table: string): boolean;
  _fetchTableInfo(event: TableMapEvent, next: () => void): void;
}

/** What a statement in the binlog does to the transaction around it. */
export type StatementKind = 'begin' | 'commit' | 'rollback' | 'control' | 'dml' | 'ddl';

export function statementKind(sql: string): StatementKind {
  const words = /^\s*(\w+)(?:\s+(\w+))?/.exec(sql);
  const first = words?.[1]?.toUpperCase() ?? '';
  const second = words?.[2]?.toUpperCase() ?? '';
  switch (first) {
    case 'BEGIN': return 'begin';
    case 'START': return second === 'TRANSACTION' ? 'begin' : 'ddl';
    case 'XA': return second === 'START' || second === 'BEGIN' ? 'begin' : 'control';
    case 'COMMIT': return 'commit';
    case 'ROLLBACK': return second === '' || second === 'WORK' ? 'rollback' : 'control';
    case 'SAVEPOINT':
    case 'RELEASE': return 'control';
    case 'INSERT':
    case 'UPDATE':
    case 'DELETE':
    case 'REPLACE':
    case 'LOAD': return 'dml';
    default: return 'ddl';
  }
}

/** Says whether rows follow a CREATE TABLE ... SELECT statement in the same transaction. */
export function opensTransaction(sql: string): boolean {
  return /\bSTART\s+TRANSACTION\s*;?\s*$/i.test(sql);
}

/**
 * Wraps the binlog client to add what it does not offer: table definitions as of the time of an event instead of the
 * server's current ones, regular-expression table filters, flow control, and detection of a silently dead connection.
 */
export class BinlogClient {
  private readonly zongji: ZongJi;
  private readonly internals: ClientInternals;
  private inTransaction = false;
  private resolvingColumns = false;
  private paused = false;
  private lastEventAt = 0;
  private watchdog: NodeJS.Timeout | null = null;
  private ready = false;
  private closed = false;

  constructor(connection: ConnectionOptions, private readonly hooks: BinlogClientHooks) {
    this.zongji = new optionalVlaskyZongji.default(connection);
    const internals = this.zongji as unknown as ClientInternals;
    this.internals = internals;
    if (typeof internals._skipSchema !== 'function' || typeof internals._fetchTableInfo !== 'function') {
      this.zongji.stop();
      throw new ConnectDataError('This connector needs version 0.9 of @vlasky/zongji');
    }
    internals._skipSchema = (database, table) => !hooks.captures(database, table);
    internals._fetchTableInfo = (event, next) => this.resolveColumns(event, next);
    this.zongji.on('binlog', (event) => this.receive(event));
    this.zongji.on('error', (error) => this.fail(error));
    this.zongji.on('stopped', () => this.fail(connectionLost('Binlog connection stopped unexpectedly')));
  }

  get filename(): string | null {
    const filename: unknown = this.zongji.get('filename');
    return typeof filename === 'string' && filename.length > 0 ? filename : null;
  }

  get position(): number | null {
    const position: unknown = this.zongji.get('position');
    return typeof position === 'number' && position >= 4 ? position : null;
  }

  get gtids(): string | undefined {
    return this.zongji.gtidSet;
  }

  /** Resolves once the server accepted the connection; later errors go to the `failed` hook. */
  async start(serverId: number, options: BinlogStartOptions, signal: AbortSignal): Promise<void> {
    signal.throwIfAborted();
    await new Promise<void>((resolve, reject) => {
      const cleanup = (): void => {
        signal.removeEventListener('abort', onAbort);
        this.zongji.removeListener('ready', onReady);
        this.zongji.removeListener('error', onError);
      };
      const onAbort = (): void => {
        cleanup();
        reject(signal.reason instanceof Error ? signal.reason : new Error('Binlog task stopped'));
      };
      const onReady = (): void => {
        cleanup();
        this.ready = true;
        this.lastEventAt = Date.now();
        this.watchdog = setInterval(() => this.checkSilence(), HEARTBEAT_PERIOD_MS);
        this.watchdog.unref();
        resolve();
      };
      const onError = (error: Error): void => {
        cleanup();
        reject(error);
      };
      signal.addEventListener('abort', onAbort, { once: true });
      this.zongji.once('ready', onReady);
      this.zongji.once('error', onError);
      const period = BigInt(HEARTBEAT_PERIOD_MS) * 1_000_000n;
      this.internals.connection?.query(`SET @master_heartbeat_period = ${period}, @source_heartbeat_period = ${period}`, () => undefined);
      this.zongji.start({
        serverId,
        includeEvents: [
          'format', 'rotate', 'previousgtids', 'mariadbgtidlist', 'gtid', 'anonymousgtid', 'mariadbgtid', 'query', 'xid',
          'xaprepare', 'tablemap', 'writerows', 'updaterows', 'deleterows', 'heartbeat', 'transactionpayload',
          'partialupdaterows',
        ],
        ...options,
      });
    }).catch((error: unknown) => {
      this.stop();
      throw error;
    });
  }

  /** Stops reading from the server until `resume()`; the server waits meanwhile. */
  pause(): void {
    if (this.paused) return;
    this.paused = true;
    this.internals.connection?.pause();
  }

  resume(): void {
    if (!this.paused) return;
    this.paused = false;
    this.lastEventAt = Date.now();
    // While columns are being resolved, the client resumes by itself afterwards; doing so earlier would skip rows.
    if (!this.resolvingColumns && !this.closed) this.internals.connection?.resume();
  }

  stop(): void {
    if (this.closed) return;
    this.closed = true;
    if (this.watchdog !== null) clearInterval(this.watchdog);
    this.zongji.stop();
  }

  private receive(event: AnyBinlogEvent): void {
    if (this.closed) return;
    this.lastEventAt = Date.now();
    let gtids: string | undefined;
    switch (event.getTypeName()) {
      case 'Format':
        // Table ids start again after a server restart, which always begins a new file.
        for (const id of Object.keys(this.internals.tableMap)) delete this.internals.tableMap[Number(id)];
        break;
      case 'TableMap':
        keepRawGeometry(event as TableMapEvent);
        break;
      case 'Gtid':
      case 'AnonymousGtid':
        this.inTransaction = false;
        break;
      case 'MariadbGtid':
        this.inTransaction = !(event as unknown as { readonly standalone: boolean }).standalone;
        break;
      case 'Xid':
      case 'XaPrepare':
        this.inTransaction = false;
        gtids = this.gtids;
        break;
      case 'Query':
        gtids = this.trackStatement((event as BinlogEventByTypeName<'Query'>).query);
        break;
    }
    this.hooks.event(event, gtids);
  }

  /** Returns the executed GTIDs including the statement's own, which the client itself adds only with the next one. */
  private trackStatement(sql: string): string | undefined {
    const kind = statementKind(sql);
    if (kind === 'begin') {
      this.inTransaction = true;
      return undefined;
    }
    if (kind === 'commit' || kind === 'rollback') {
      this.inTransaction = false;
      return this.gtids;
    }
    const executed = this.internals._executedGtids;
    const pending = this.internals._pendingGtid;
    if (executed == null || pending === undefined) return this.gtids;
    if (this.inTransaction) return undefined;
    if (kind === 'ddl' && opensTransaction(sql)) {
      this.inTransaction = true;
      const copy = (executed.constructor as unknown as { parse(value: string): ExecutedGtids }).parse(executed.toString());
      copy.add(pending);
      return copy.toString();
    }
    executed.add(pending);
    this.internals._pendingGtid = undefined;
    return executed.toString();
  }

  private resolveColumns(event: TableMapEvent, next: () => void): void {
    this.resolvingColumns = true;
    this.hooks.columns(event).then((columnSchemas) => {
      // Leaves the promise, so that an error thrown while the client goes on reading is not swallowed.
      setImmediate(() => {
        this.resolvingColumns = false;
        if (this.closed) return;
        this.internals.tableMap[event.tableId] = {
          columnSchemas: [...columnSchemas],
          parentSchema: event.schemaName,
          tableName: event.tableName,
        } as TableMapEntry;
        next();
        if (this.paused) this.internals.connection?.pause();
      });
    }, (error: unknown) => {
      this.resolvingColumns = false;
      this.fail(error instanceof Error ? error : new Error(String(error)));
    });
  }

  private checkSilence(): void {
    if (this.paused || this.resolvingColumns || Date.now() - this.lastEventAt < SILENCE_LIMIT_MS) return;
    this.fail(connectionLost(`The server sent nothing for ${SILENCE_LIMIT_MS / 1_000} seconds`));
  }

  private fail(error: Error): void {
    if (this.ready && !this.closed) this.hooks.failed(error);
  }
}

function connectionLost(message: string): Error {
  return Object.assign(new Error(message), { code: 'PROTOCOL_CONNECTION_LOST' });
}

/** Makes the client hand over geometry values as stored, since its parsed form loses the SRID and the geometry type. */
function keepRawGeometry(event: TableMapEvent): void {
  for (const column of event.tableMap[event.tableId]?.columns ?? []) {
    if (column.type !== GEOMETRY_TYPE) continue;
    column.type = BLOB_TYPE;
    column.charset = null;
  }
}

/** The type codes of an event's columns, looking through the STRING code that ENUM and SET columns carry. */
export function columnTypeCodes(event: TableMapEvent): readonly number[] {
  return event.columnTypes.map((code, index) => {
    const type = event.columnsMetadata[index]?.type;
    return typeof type === 'number' ? type : code;
  });
}
