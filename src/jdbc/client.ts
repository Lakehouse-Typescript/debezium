import { optionalDependency } from '../core/optional-dependency.js';
import type { ConnectionOptions } from 'mysql2';
import type sql from 'mssql';
import type { JdbcDialect, JdbcSinkClientProvider } from './dialect.js';
import { createMySqlDialect, createOracleDialect, createPostgresDialect, createSqlServerDialect } from './dialect.js';
import { SourceError } from '../core/errors.js';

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
  if (username !== undefined) url.username = username;
  if (password !== undefined) url.password = password;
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
    async connect(options) {
      const connection = new optionalPg.Client({
        connectionString: normalizeConnectionUrl(options.connectionUrl, options.username, options.password),
      });
      await connection.connect();
      return {
        async begin() { await connection.query('BEGIN'); },
        async execute(sql, parameters) { await connection.query(sql, [...parameters]); },
        async commit() { await connection.query('COMMIT'); },
        async rollback() { await connection.query('ROLLBACK'); },
        async close() { await connection.end(); },
      };
    },
  };
  return Object.freeze(provider);
}

function createMySqlProvider(dialect: JdbcDialect): JdbcSinkClientProvider {
  const provider: JdbcSinkClientProvider = {
    name: 'mysql',
    schemes: Object.freeze(['mysql', 'mariadb', 'singlestore', 'starrocks']),
    dialect,
    async connect(options) {
      const url = new URL(normalizeConnectionUrl(
        options.connectionUrl,
        options.username,
        options.password,
      ));
      const sslMode = url.searchParams.get('sslmode') ?? url.searchParams.get('ssl');
      const connectionOptions: ConnectionOptions = {
        host: url.hostname,
        port: url.port.length === 0 ? 3306 : Number(url.port),
        ...(url.username.length === 0 ? {} : { user: decodeURIComponent(url.username) }),
        ...(url.password.length === 0 ? {} : { password: decodeURIComponent(url.password) }),
        ...(url.pathname.length <= 1 ? {} : { database: decodeURIComponent(url.pathname.slice(1)) }),
        ...(sslMode === null || sslMode === 'false' || sslMode === 'disable' ? {} : { ssl: {} }),
      };
      const connection = await optionalMysql2Promise.createConnection(connectionOptions);
      return {
        async begin() { await connection.beginTransaction(); },
        async execute(sql, parameters) { await connection.query(sql, [...parameters]); },
        async commit() { await connection.commit(); },
        async rollback() { await connection.rollback(); },
        async close() { await connection.end(); },
      };
    },
  };
  return Object.freeze(provider);
}

function createSqlServerProvider(dialect: JdbcDialect): JdbcSinkClientProvider {
  const provider: JdbcSinkClientProvider = {
    name: 'sqlserver',
    schemes: Object.freeze(['sqlserver', 'mssql']),
    dialect,
    async connect(options) {
      const connection = parseSqlServerConnection(options);
      const pool = new optionalMssql.ConnectionPool(connection.config);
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
    async connect(options) {
      const parsed = parseOracleConnectionString(options.connectionUrl);
      const connection = await optionalOracledb.getConnection({
        connectString: parsed.connectString,
        ...(options.username === undefined && parsed.username === undefined ? {} : { user: options.username ?? parsed.username }),
        ...(options.password === undefined && parsed.password === undefined ? {} : { password: options.password ?? parsed.password }),
      });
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
