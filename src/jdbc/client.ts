import { optionalDependency } from '../core/optional-dependency.js';
import type { ConnectionOptions } from 'mysql2';
import type sql from 'mssql';
import type {
  JdbcDialect,
  JdbcErrorKind,
  JdbcSinkClientProvider,
  JdbcTableIdentifier,
  JdbcTargetColumn,
  JdbcTargetTable,
} from './dialect.js';
import { createMySqlDialect, createOracleDialect, createPostgresDialect, createSqlServerDialect, foldPostgresIdentifier } from './dialect.js';
import { SourceError } from '../core/errors.js';
import { preferredMySqlTls, serverLacksTls } from '../core/mysql-tls.js';

const optionalPg = optionalDependency<typeof import('pg')>('pg');
const optionalMysql2Promise = optionalDependency<typeof import('mysql2/promise')>('mysql2/promise');
const optionalMssql = optionalDependency<typeof import('mssql')>('mssql');
const optionalOracledb = optionalDependency<typeof import('oracledb')>('oracledb');

export function createBuiltInJdbcProviders(quoteIdentifiers = false): readonly JdbcSinkClientProvider[] {
  return Object.freeze([
    createPostgresProvider(createPostgresDialect(quoteIdentifiers)),
    createMySqlProvider(createMySqlDialect(quoteIdentifiers)),
    createSqlServerProvider(createSqlServerDialect(quoteIdentifiers)),
    createOracleProvider(createOracleDialect(quoteIdentifiers)),
  ]);
}

export function selectJdbcProvider(
  connectionUrl: string,
  providers: readonly JdbcSinkClientProvider[],
): JdbcSinkClientProvider {
  const protocol = connectionProtocol(connectionUrl);
  const provider = providers.find((candidate) => candidate.schemes.some((scheme) => scheme.toLowerCase() === protocol));
  if (provider === undefined) {
    throw new SourceError(`No JDBC target provider is registered for URL scheme ${protocol}`);
  }
  return provider;
}

export function normalizeConnectionUrl(connectionUrl: string, username?: string, password?: string): string {
  if (/^jdbc:(?:oracle|sqlserver):/i.test(connectionUrl)) return connectionUrl;
  const normalized = connectionUrl.startsWith('jdbc:') ? connectionUrl.slice('jdbc:'.length) : connectionUrl;
  const url = parseConnectionUrl(normalized);
  if (username !== undefined) url.username = encodeURIComponent(username);
  if (password !== undefined) url.password = encodeURIComponent(password);
  return url.toString();
}

function connectionProtocol(connectionUrl: string): string {
  if (/^jdbc:oracle:/i.test(connectionUrl)) return 'oracle';
  if (/^jdbc:sqlserver:/i.test(connectionUrl)) return 'sqlserver';
  const url = parseConnectionUrl(connectionUrl);
  return url.protocol.slice(0, -1).toLowerCase();
}

function parseConnectionUrl(connectionUrl: string): URL {
  const normalized = connectionUrl.startsWith('jdbc:') ? connectionUrl.slice('jdbc:'.length) : connectionUrl;
  try {
    const url = new URL(normalized);
    if (url.hostname.length === 0) throw new Error('The URL must include a host');
    return url;
  } catch (error) {
    throw new SourceError('Invalid target database URL', { cause: error });
  }
}

function createPostgresProvider(dialect: JdbcDialect): JdbcSinkClientProvider {
  const provider: JdbcSinkClientProvider = {
    name: 'postgres',
    schemes: Object.freeze(['postgres', 'postgresql', 'cockroachdb']),
    dialect,
    classifyError: classifyPostgresError,
    async connect(options) {
      const connection = new optionalPg.Client({
        connectionString: normalizeConnectionUrl(options.connectionUrl, options.username, options.password),
      });
      // Losing an idle connection must not crash the process. The next query reports the failure.
      connection.on('error', () => undefined);
      await connection.connect();
      return {
        async begin() { await connection.query('BEGIN'); },
        async execute(sql, parameters) { await connection.query(sql, [...parameters]); },
        async describeTable(table, exactNames) {
          for (const candidate of candidateNames(table, exactNames)) {
            const { rows } = await connection.query<DescribedColumn>(DESCRIBE_POSTGRES_TABLE,
              [candidate.table, candidate.schema ?? null]);
            if (rows.length > 0) return targetTable(candidate, rows);
          }
          return null;
        },
        async commit() { await connection.query('COMMIT'); },
        async rollback() { await connection.query('ROLLBACK'); },
        async close() { await connection.end(); },
      };
    },
  };
  return Object.freeze(provider);
}

interface DescribedColumn {
  readonly column: string | null;
  readonly type: string | null;
  readonly element: string | null;
}

interface TableCandidate {
  readonly table: string;
  readonly schema: string | undefined;
}

const DESCRIBE_POSTGRES_TABLE = `
  SELECT a.attname AS "column", COALESCE(b.typname, t.typname) AS "type", e.typname AS "element"
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
  LEFT JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
  LEFT JOIN pg_catalog.pg_type b ON t.typtype = 'd' AND b.oid = t.typbasetype
  LEFT JOIN pg_catalog.pg_type e ON COALESCE(b.typcategory, t.typcategory) = 'A' AND e.oid = COALESCE(b.typelem, t.typelem)
  WHERE c.relkind IN ('r', 'p', 'v', 'f') AND c.relname = $1::name
    AND CASE WHEN $2::text IS NULL THEN pg_catalog.pg_table_is_visible(c.oid) ELSE n.nspname = $2::text END`;

const DESCRIBE_MYSQL_TABLE = `
  SELECT column_name AS \`column\`, data_type AS \`type\`, NULL AS \`element\`
  FROM information_schema.columns
  WHERE table_schema = COALESCE(?, DATABASE()) AND table_name = ?`;

function candidateNames(table: JdbcTableIdentifier, exactNames: boolean): readonly TableCandidate[] {
  const parts = table.name.split('.');
  const exact = { table: parts.at(-1)!, schema: parts.at(-2) };
  if (exactNames) return [exact];
  const folded = {
    table: foldPostgresIdentifier(exact.table),
    schema: exact.schema === undefined ? undefined : foldPostgresIdentifier(exact.schema),
  };
  return folded.table === exact.table && folded.schema === exact.schema ? [exact] : [exact, folded];
}

function targetTable(candidate: TableCandidate, rows: readonly DescribedColumn[]): JdbcTargetTable {
  const columns = new Map<string, JdbcTargetColumn>();
  for (const { column, type, element } of rows) {
    if (column === null || type === null) continue;
    columns.set(column, Object.freeze({ name: column, type: type.toLowerCase(), ...(element === null ? {} : { elementType: element }) }));
  }
  const name = candidate.schema === undefined ? candidate.table : `${candidate.schema}.${candidate.table}`;
  return Object.freeze({ table: Object.freeze({ name }), columns });
}

const DISCONNECTED_CODES = new Set([
  'ECONNRESET', 'ECONNREFUSED', 'ECONNABORTED', 'EPIPE', 'ETIMEDOUT', 'EHOSTUNREACH', 'ENETUNREACH', 'EAI_AGAIN',
]);

function errorCode(error: unknown): string {
  const code = (error as { readonly code?: unknown } | null)?.code;
  return typeof code === 'string' ? code : '';
}

function classifyPostgresError(error: unknown): JdbcErrorKind {
  const code = errorCode(error);
  const message = error instanceof Error ? error.message : '';
  if (DISCONNECTED_CODES.has(code) || /^(?:08...|57P0[123]|53300)$/.test(code) ||
    /connection terminated|not queryable|client was closed/i.test(message)) return 'disconnected';
  // 42P07 and 42701 come from another task that created the same table or column first.
  if (['40001', '40P01', '55P03', '42P07', '42701'].includes(code)) return 'retriable';
  const constraint = (error as { readonly constraint?: unknown } | null)?.constraint;
  return code === '23505' && (constraint === 'pg_type_typname_nsp_index' || constraint === 'pg_class_relname_nsp_index')
    ? 'retriable'
    : 'permanent';
}

function classifyMySqlError(error: unknown): JdbcErrorKind {
  const code = errorCode(error);
  const message = error instanceof Error ? error.message : '';
  if (DISCONNECTED_CODES.has(code) || ['PROTOCOL_CONNECTION_LOST', 'ER_SERVER_SHUTDOWN', 'ER_CON_COUNT_ERROR',
    'ER_CLIENT_INTERACTION_TIMEOUT', 'ER_NORMAL_SHUTDOWN'].includes(code) || /closed state/i.test(message)) return 'disconnected';
  return ['ER_LOCK_DEADLOCK', 'ER_LOCK_WAIT_TIMEOUT', 'ER_DUP_FIELDNAME', 'ER_TABLE_DEF_CHANGED'].includes(code)
    ? 'retriable'
    : 'permanent';
}

function createMySqlProvider(dialect: JdbcDialect): JdbcSinkClientProvider {
  const provider: JdbcSinkClientProvider = {
    name: 'mysql',
    schemes: Object.freeze(['mysql', 'mariadb', 'singlestore', 'starrocks']),
    dialect,
    classifyError: classifyMySqlError,
    async connect(options) {
      const url = new URL(normalizeConnectionUrl(
        options.connectionUrl,
        options.username,
        options.password,
      ));
      const connectionOptions: ConnectionOptions = {
        host: url.hostname,
        port: url.port.length === 0 ? 3306 : Number(url.port),
        ...mySqlCredentials(url),
        timezone: 'Z',
        ...(url.pathname.length <= 1 ? {} : { database: decodeURIComponent(url.pathname.slice(1)) }),
      };
      const connection = await connectMySql(connectionOptions, url);
      // Losing an idle connection must not crash the process. The next query reports the failure.
      connection.on('error', () => undefined);
      try {
        // TIMESTAMP columns convert values through the session time zone.
        await connection.query("SET SESSION time_zone = '+00:00'");
      } catch (error) {
        if (url.protocol === 'mysql:' || url.protocol === 'mariadb:') {
          await connection.end().catch(() => undefined);
          throw error;
        }
      }
      return {
        async begin() { await connection.beginTransaction(); },
        async execute(sql, parameters) { await connection.query(sql, [...parameters]); },
        async describeTable(table) {
          const [candidate] = candidateNames(table, true);
          const [rows] = await connection.query(DESCRIBE_MYSQL_TABLE, [candidate!.schema ?? null, candidate!.table]);
          const described = rows as unknown as readonly DescribedColumn[];
          return described.length === 0 ? null : targetTable(candidate!, described);
        },
        async commit() { await connection.commit(); },
        async rollback() { await connection.rollback(); },
        async close() { await connection.end(); },
      };
    },
  };
  return Object.freeze(provider);
}

/** MySQL accounts use caching_sha2_password by default, which the client only allows over TLS. */
async function connectMySql(options: ConnectionOptions, url: URL) {
  const { createConnection } = optionalMysql2Promise;
  const mode = (['sslMode', 'sslmode', 'ssl'].map((name) => url.searchParams.get(name)).find((value) => value !== null) ?? 'preferred')
    .toLowerCase().replaceAll('-', '_');
  if (['false', 'disable', 'disabled'].includes(mode)) return createConnection(options);
  if (mode !== 'prefer' && mode !== 'preferred') return createConnection({ ...options, ssl: { verifyIdentity: mode === 'verify_identity' } });
  try {
    return await createConnection({ ...options, ssl: preferredMySqlTls() });
  } catch (error) {
    if (!serverLacksTls(error)) throw error;
    return createConnection(options);
  }
}

function mySqlCredentials(url: URL): { readonly user?: string; readonly password?: string } {
  const user = url.username.length > 0 ? decodeURIComponent(url.username) : url.searchParams.get('user');
  const password = url.password.length > 0 ? decodeURIComponent(url.password) : url.searchParams.get('password');
  return { ...(user === null ? {} : { user }), ...(password === null ? {} : { password }) };
}

function classifySqlServerError(error: unknown): JdbcErrorKind {
  const code = errorCode(error);
  if (DISCONNECTED_CODES.has(code) || ['ESOCKET', 'ECONNCLOSED', 'ENOTOPEN', 'ETIMEOUT'].includes(code)) return 'disconnected';
  const number = (error as { readonly number?: unknown } | null)?.number;
  return number === 1205 || number === 1222 || number === 3960 ? 'retriable' : 'permanent';
}

function createSqlServerProvider(dialect: JdbcDialect): JdbcSinkClientProvider {
  const provider: JdbcSinkClientProvider = {
    name: 'sqlserver',
    schemes: Object.freeze(['sqlserver', 'mssql']),
    dialect,
    classifyError: classifySqlServerError,
    async connect(options) {
      const connection = parseSqlServerConnection(options);
      const pool = new optionalMssql.ConnectionPool(connection.config);
      pool.on('error', () => undefined);
      await pool.connect();
      let transaction: sql.Transaction | null = null;
      return {
        async begin() {
          if (transaction !== null) throw new SourceError('SQL Server transaction is already open');
          transaction = pool.transaction();
          await transaction.begin();
        },
        async execute(statement, parameters) {
          const request = transaction === null ? pool.request() : transaction.request();
          parameters.forEach((value, index) => {
            const name = `p${index + 1}`;
            if (typeof value === 'bigint') request.input(name, optionalMssql.BigInt, value.toString());
            else if (value === null) request.input(name, optionalMssql.NVarChar, null);
            else if (value instanceof Uint8Array) request.input(name, optionalMssql.VarBinary, Buffer.from(value));
            else request.input(name, value);
          });
          await request.query(statement);
        },
        async commit() {
          if (transaction === null) return;
          const active = transaction;
          transaction = null;
          await active.commit();
        },
        async rollback() {
          if (transaction === null) return;
          const active = transaction;
          transaction = null;
          await active.rollback();
        },
        async close() {
          if (transaction !== null) {
            const active = transaction;
            transaction = null;
            await active.rollback().catch(() => undefined);
          }
          await pool.close();
        },
      };
    },
  };
  return Object.freeze(provider);
}

function parseSqlServerConnection(options: {
  readonly connectionUrl: string;
  readonly username?: string;
  readonly password?: string;
}): { readonly config: sql.config } {
  let url: URL;
  let database: string | undefined;
  let urlUsername: string | undefined;
  let urlPassword: string | undefined;
  let encrypt = true;
  let trustServerCertificate = false;
  let instanceName: string | undefined;
  if (/^jdbc:sqlserver:\/\//i.test(options.connectionUrl)) {
    const [serverPart = '', ...properties] = options.connectionUrl.slice('jdbc:sqlserver://'.length).split(';');
    const propertyMap = new Map(properties.map((property) => {
      const separator = property.indexOf('=');
      return separator < 0
        ? [property.toLowerCase(), 'true'] as const
        : [property.slice(0, separator).trim().toLowerCase(), property.slice(separator + 1).trim()] as const;
    }));
    const slash = serverPart.lastIndexOf('/');
    const serverAddress = slash < 0 ? serverPart : serverPart.slice(0, slash);
    if (slash >= 0 && serverPart.slice(slash + 1).length > 0) database = serverPart.slice(slash + 1);
    const backslash = serverAddress.indexOf('\\');
    const authority = backslash < 0 ? serverAddress : serverAddress.slice(0, backslash);
    if (backslash >= 0) instanceName = serverAddress.slice(backslash + 1);
    url = new URL(`mssql://${authority}`);
    database = propertyMap.get('databasename') ?? propertyMap.get('database') ?? database;
    urlUsername = propertyMap.get('user') ?? propertyMap.get('username');
    urlPassword = propertyMap.get('password');
    encrypt = parseBooleanProperty(propertyMap.get('encrypt'), true);
    trustServerCertificate = parseBooleanProperty(propertyMap.get('trustservercertificate'), false);
  } else {
    url = parseConnectionUrl(options.connectionUrl);
    database = url.searchParams.get('database') ?? (decodeURIComponent(url.pathname.slice(1)) || undefined);
    urlUsername = url.username.length === 0 ? undefined : decodeURIComponent(url.username);
    urlPassword = url.password.length === 0 ? undefined : decodeURIComponent(url.password);
    encrypt = parseBooleanProperty(url.searchParams.get('encrypt') ?? undefined, true);
    trustServerCertificate = parseBooleanProperty(url.searchParams.get('trustServerCertificate') ?? undefined, false);
    instanceName = url.searchParams.get('instanceName') ?? undefined;
  }
  const config: sql.config = {
    server: url.hostname,
    ...(url.port.length === 0 ? {} : { port: Number(url.port) }),
    ...(options.username === undefined && urlUsername === undefined ? {} : { user: options.username ?? urlUsername }),
    ...(options.password === undefined && urlPassword === undefined ? {} : { password: options.password ?? urlPassword }),
    ...(database === undefined ? {} : { database }),
    options: {
      encrypt,
      trustServerCertificate,
      ...(instanceName === undefined ? {} : { instanceName }),
    },
  };
  return Object.freeze({ config: Object.freeze(config) });
}

function parseBooleanProperty(value: string | undefined, fallback: boolean): boolean {
  if (value === undefined) return fallback;
  return /^(true|yes|1)$/i.test(value.trim());
}

function createOracleProvider(dialect: JdbcDialect): JdbcSinkClientProvider {
  const provider: JdbcSinkClientProvider = {
    name: 'oracle',
    schemes: Object.freeze(['oracle']),
    dialect,
    classifyError: classifyOracleError,
    async connect(options) {
      const parsed = parseOracleConnectionString(options.connectionUrl);
      const connection = await optionalOracledb.getConnection({
        connectString: parsed.connectString,
        ...(options.username === undefined && parsed.username === undefined ? {} : { user: options.username ?? parsed.username }),
        ...(options.password === undefined && parsed.password === undefined ? {} : { password: options.password ?? parsed.password }),
      });
      // Decimals are bound as text to keep every digit.
      await connection.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
      return {
        async begin() {},
        async execute(statement, parameters) {
          await connection.execute(statement, parameters.map((value) => typeof value === 'bigint' ? value.toString() : value), {
            autoCommit: false,
          });
        },
        async commit() { await connection.commit(); },
        async rollback() { await connection.rollback(); },
        async close() { await connection.close(); },
      };
    },
  };
  return Object.freeze(provider);
}

function classifyOracleError(error: unknown): JdbcErrorKind {
  const number = (error as { readonly errorNum?: unknown } | null)?.errorNum;
  if (DISCONNECTED_CODES.has(errorCode(error)) || /^(?:NJS-(?:003|500|501|503|510|511)|DPI-(?:1010|1080))/
    .test(error instanceof Error ? error.message : '') || [28, 1012, 3113, 3114, 3135, 12514, 12541, 12537].includes(Number(number))) {
    return 'disconnected';
  }
  return number === 54 || number === 60 || number === 8177 ? 'retriable' : 'permanent';
}

function parseOracleConnectionString(connectionUrl: string): {
  readonly connectString: string;
  readonly username?: string;
  readonly password?: string;
} {
  if (/^jdbc:oracle:/i.test(connectionUrl)) {
    const at = connectionUrl.lastIndexOf('@');
    if (at < 0 || at === connectionUrl.length - 1) throw new SourceError('Oracle JDBC URL must include a connect string after @');
    const prefix = connectionUrl.slice('jdbc:oracle:'.length, at);
    const credentials = prefix.slice(prefix.lastIndexOf(':') + 1);
    const separator = credentials.indexOf('/');
    return Object.freeze({
      connectString: connectionUrl.slice(at + 1),
      ...(separator < 0 ? {} : {
        username: decodeURIComponent(credentials.slice(0, separator)),
        password: decodeURIComponent(credentials.slice(separator + 1)),
      }),
    });
  }
  const url = parseConnectionUrl(connectionUrl);
  const service = url.pathname.replace(/^\//, '');
  const connectString = `${url.hostname}${url.port.length === 0 ? '' : `:${url.port}`}${service.length === 0 ? '' : `/${decodeURIComponent(service)}`}`;
  return Object.freeze({
    connectString,
    ...(url.username.length === 0 ? {} : { username: decodeURIComponent(url.username) }),
    ...(url.password.length === 0 ? {} : { password: decodeURIComponent(url.password) }),
  });
}
