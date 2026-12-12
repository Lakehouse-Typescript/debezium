import type { MongoClientOptions } from 'mongodb';
import type { Configuration } from '../config/configuration.js';
import { ConnectDataError } from '../connect/data.js';

export const MongoDbAuthProviderClassName = Object.freeze({
  default: 'io.debezium.connector.mongodb.connection.DefaultMongoDbAuthProvider',
});

export interface MongoDbAuthProvider {
  init(configuration: Configuration): void;
  addAuthConfig(options: MongoClientOptions): void;
}

export type MongoDbAuthProviderFactory = () => MongoDbAuthProvider;

/** Resolves Java-compatible MongoDB auth provider names to host-registered implementations. */
export class MongoDbAuthProviderRegistry {
  private readonly factories = new Map<string, MongoDbAuthProviderFactory>();

  constructor() {
    this.register(
      MongoDbAuthProviderClassName.default,
      () => new DefaultMongoDbAuthProvider(),
      ['DefaultMongoDbAuthProvider', 'default'],
    );
  }

  register(name: string, factory: MongoDbAuthProviderFactory, aliases: readonly string[] = []): this {
    const names = [name, ...aliases];
    if (names.some((entry) => typeof entry !== 'string' || entry.trim().length === 0)) {
      throw new ConnectDataError('MongoDB auth provider names and aliases must be non-empty strings');
    }
    if (new Set(names).size !== names.length) {
      throw new ConnectDataError(`MongoDB auth provider ${name} repeats a name or alias`);
    }
    if (typeof factory !== 'function') {
      throw new ConnectDataError(`MongoDB auth provider ${name} must provide a factory`);
    }
    for (const entry of names) {
      if (this.factories.has(entry)) throw new ConnectDataError(`MongoDB auth provider ${entry} is already registered`);
    }
    for (const entry of names) this.factories.set(entry, factory);
    return this;
  }

  create(name: string, configuration: Configuration): MongoDbAuthProvider {
    const factory = this.factories.get(name.trim());
    if (factory === undefined) throw new ConnectDataError(`MongoDB auth provider ${name} is not registered`);
    const provider = factory();
    if (!isMongoDbAuthProvider(provider)) {
      throw new ConnectDataError(`MongoDB auth provider ${name} returned an invalid implementation`);
    }
    provider.init(configuration);
    return provider;
  }

  names(): readonly string[] {
    return Object.freeze([...this.factories.keys()].sort());
  }
}

export function createBuiltInMongoDbAuthProviderRegistry(): MongoDbAuthProviderRegistry {
  return new MongoDbAuthProviderRegistry();
}

class DefaultMongoDbAuthProvider implements MongoDbAuthProvider {
  private configuration: Configuration | null = null;

  init(configuration: Configuration): void {
    this.configuration = configuration;
  }

  addAuthConfig(options: MongoClientOptions): void {
    const configuration = this.configuration;
    if (configuration === null) throw new ConnectDataError('MongoDB default auth provider is not initialized');

    const connectionString = configuration.getString('mongodb.connection.string') ?? '';
    const uriHasCredentials = connectionStringHasCredentials(connectionString);
    const username = configuration.getString('mongodb.user');
    const password = configuration.getPassword('mongodb.password')?.value;
    const hasSeparateCredentials = username !== undefined || password !== undefined;
    if (hasSeparateCredentials && !uriHasCredentials && (username === undefined || password === undefined)) {
      throw new ConnectDataError('mongodb.user and mongodb.password must be configured together');
    }
    if (username === undefined || password === undefined || uriHasCredentials) return;

    options.auth = { username, password };
    if (!connectionStringHasOption(connectionString, 'authSource')) {
      options.authSource = configuration.getString('mongodb.authsource') ?? 'admin';
    }
  }
}

function isMongoDbAuthProvider(value: unknown): value is MongoDbAuthProvider {
  if (typeof value !== 'object' || value === null) return false;
  const provider = value as Partial<MongoDbAuthProvider>;
  return typeof provider.init === 'function' && typeof provider.addAuthConfig === 'function';
}

function connectionStringHasCredentials(connectionString: string): boolean {
  const schemeEnd = connectionString.indexOf('://');
  if (schemeEnd < 0) return false;
  const authority = connectionString.slice(schemeEnd + 3).split(/[/?#]/, 1)[0] ?? '';
  return authority.includes('@');
}

function connectionStringHasOption(connectionString: string, optionName: string): boolean {
  const queryStart = connectionString.indexOf('?');
  if (queryStart < 0) return false;
  const query = connectionString.slice(queryStart + 1).split('#', 1)[0] ?? '';
  const expected = optionName.toLowerCase();
  return [...new URLSearchParams(query).keys()].some((name) => name.toLowerCase() === expected);
}
