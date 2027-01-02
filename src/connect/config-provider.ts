/// <reference lib="esnext.disposable" preserve="true" />
import { readFile, readdir, realpath, stat } from 'node:fs/promises';
import { isAbsolute, relative, resolve, sep } from 'node:path';
import { ConnectDataError } from './data.js';
import type { ConnectorConfig } from './connector.js';

export const ConfigProviderClassName = Object.freeze({
  directory: 'org.apache.kafka.common.config.provider.DirectoryConfigProvider',
  env: 'org.apache.kafka.common.config.provider.EnvVarConfigProvider',
  file: 'org.apache.kafka.common.config.provider.FileConfigProvider',
});

export interface ConfigProvider {
  configure(properties: Readonly<Record<string, string>>): Promise<void> | void;
  get(path: string | null, keys: readonly string[]):
    Promise<ConfigProviderData> | ConfigProviderData;
  close?(): Promise<void> | void;
}

export interface ConfigProviderData {
  readonly values: Readonly<Record<string, string>>;
  /** Time in milliseconds before this path's configuration should be refreshed. */
  readonly ttl?: number;
}

export type ConfigProviderFactory = () => ConfigProvider;

export interface ResolvedConnectConfig {
  readonly config: ConnectorConfig;
  readonly ttls: ReadonlyMap<string, number>;
}

/** Registry for Java-compatible Kafka Connect configuration provider class names. */
export class ConfigProviderRegistry {
  private readonly factories = new Map<string, ConfigProviderFactory>();

  constructor() {
    this.register(ConfigProviderClassName.directory, () => new DirectoryConfigProvider(), ['DirectoryConfigProvider']);
    this.register(ConfigProviderClassName.env, () => new EnvVarConfigProvider(), ['EnvVarConfigProvider']);
    this.register(ConfigProviderClassName.file, () => new FileConfigProvider(), ['FileConfigProvider']);
  }

  register(name: string, factory: ConfigProviderFactory, aliases: readonly string[] = []): this {
    const names = [name, ...aliases];
    if (names.some((entry) => typeof entry !== 'string' || entry.trim().length === 0)) {
      throw new ConnectDataError('Config provider factory names and aliases must be non-empty strings');
    }
    if (new Set(names).size !== names.length) {
      throw new ConnectDataError(`Config provider factory ${name} repeats a name or alias`);
    }
    if (typeof factory !== 'function') throw new ConnectDataError(`Config provider factory ${name} must be a function`);
    for (const entry of names) {
      if (this.factories.has(entry)) throw new ConnectDataError(`Config provider factory ${entry} is already registered`);
    }
    for (const entry of names) this.factories.set(entry, factory);
    return this;
  }

  createTransformer(workerConfig: Readonly<Record<string, unknown>> = {}): ConfigProviderTransformer {
    return new ConfigProviderTransformer(workerConfig, this.factories);
  }

  names(): readonly string[] {
    return Object.freeze([...this.factories.keys()].sort());
  }
}

/** Resolves worker-configured provider references in connector and task configs. */
export class ConfigProviderTransformer {
  private readonly config: Readonly<Record<string, unknown>>;
  private readonly factories: ReadonlyMap<string, ConfigProviderFactory>;
  private providers: ReadonlyMap<string, ConfigProvider> | undefined;
  private initializeOperation: Promise<ReadonlyMap<string, ConfigProvider>> | undefined;
  private closeOperation: Promise<void> | undefined;
  private closed = false;

  constructor(
    workerConfig: Readonly<Record<string, unknown>>,
    factories: ReadonlyMap<string, ConfigProviderFactory>,
  ) {
    this.config = workerConfig;
    this.factories = factories;
  }

  async transform(config: ConnectorConfig): Promise<ConnectorConfig> {
    return (await this.transformWithMetadata(config)).config;
  }

  async transformWithMetadata(config: ConnectorConfig): Promise<ResolvedConnectConfig> {
    if (this.closed) throw new ConnectDataError('Config provider transformer is closed');
    const providers = await this.initialize();
    const references = new Map<string, Map<string, Set<string>>>();
    for (const value of Object.values(config)) {
      for (const match of value.matchAll(/\$\{([^{}]*)\}/g)) {
        const variable = parseConfigVariable(match[1]!);
        if (variable === null || !providers.has(variable.provider)) continue;
        let paths = references.get(variable.provider);
        if (paths === undefined) {
          paths = new Map();
          references.set(variable.provider, paths);
        }
        let keys = paths.get(variable.path);
        if (keys === undefined) {
          keys = new Set();
          paths.set(variable.path, keys);
        }
        keys.add(variable.key);
      }
    }

    const lookups = new Map<string, Map<string, Readonly<Record<string, string>>>>();
    const ttls = new Map<string, number>();
    await Promise.all([...references].flatMap(([providerName, paths]) => {
      const provider = providers.get(providerName)!;
      return [...paths].map(async ([path, keys]) => {
        const result = await provider.get(path, Object.freeze([...keys]));
        if (result.ttl !== undefined && Number.isSafeInteger(result.ttl) && result.ttl >= 0) {
          ttls.set(path, result.ttl);
        }
        let providerLookups = lookups.get(providerName);
        if (providerLookups === undefined) {
          providerLookups = new Map();
          lookups.set(providerName, providerLookups);
        }
        providerLookups.set(path, result.values);
      });
    }));

    const resolved: Record<string, string> = {};
    for (const [key, value] of Object.entries(config)) {
      resolved[key] = value.replace(/\$\{([^{}]*)\}/g, (reference, body: string) => {
        const variable = parseConfigVariable(body);
        if (variable === null) return reference;
        const values = lookups.get(variable.provider)?.get(variable.path);
        return values?.[variable.key] ?? reference;
      });
    }
    return Object.freeze({ config: Object.freeze(resolved), ttls: new Map(ttls) });
  }

  close(): Promise<void> {
    this.closed = true;
    this.closeOperation ??= this.closeProviders();
    return this.closeOperation;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  private async initialize(): Promise<ReadonlyMap<string, ConfigProvider>> {
    if (this.closed) throw new ConnectDataError('Config provider transformer is closed');
    if (this.providers !== undefined) return this.providers;
    this.initializeOperation ??= this.initializeProviders();
    return this.initializeOperation;
  }

  private async initializeProviders(): Promise<ReadonlyMap<string, ConfigProvider>> {
    const providerNames = configList(this.config['config.providers']);
    const providers = new Map<string, ConfigProvider>();
    try {
      for (const name of providerNames) {
        const prefix = `config.providers.${name}.`;
        const className = this.config[prefix + 'class'];
        if (typeof className !== 'string' || className.trim().length === 0) {
          throw new ConnectDataError(`Configuration ${prefix}class is required for config provider ${name}`);
        }
        const factory = this.factories.get(className.trim());
        if (factory === undefined) throw new ConnectDataError(`Config provider ${className} is not registered`);
        const provider = factory();
        if (typeof provider !== 'object' || provider === null ||
          typeof provider.configure !== 'function' || typeof provider.get !== 'function') {
          throw new ConnectDataError(`Config provider ${className} returned an invalid provider`);
        }
        providers.set(name, provider);
        const properties: Record<string, string> = {};
        const parameterPrefix = prefix + 'param.';
        for (const [key, value] of Object.entries(this.config)) {
          if (key.startsWith(parameterPrefix) && value !== undefined && value !== null) {
            properties[key.slice(parameterPrefix.length)] = String(value);
          }
        }
        await provider.configure(Object.freeze(properties));
      }
      this.providers = providers;
      return providers;
    } catch (error) {
      await closeProviders(providers.values());
      throw error;
    }
  }

  private async closeProviders(): Promise<void> {
    if (this.initializeOperation !== undefined) await this.initializeOperation.catch(() => undefined);
    if (this.providers !== undefined) await closeProviders(this.providers.values());
    this.providers = new Map();
  }
}

/** Loads values from environment variables, optionally constrained by a full-match allowlist. */
export class EnvVarConfigProvider implements ConfigProvider {
  private readonly environment: NodeJS.ProcessEnv;
  private allowlist = /[\s\S]*/;

  constructor(environment: NodeJS.ProcessEnv = process.env) {
    this.environment = environment;
  }

  configure(properties: Readonly<Record<string, string>>): void {
    const value = properties['allowlist.pattern'];
    if (value === undefined) return;
    try {
      this.allowlist = new RegExp(`^(?:${value})$`);
    } catch (error) {
      throw new ConnectDataError('Invalid EnvVarConfigProvider allowlist.pattern', { cause: error });
    }
  }

  get(path: string | null, keys: readonly string[]): ConfigProviderData {
    if (path !== null && path.length > 0) {
      throw new ConnectDataError(`Path is not supported for EnvVarConfigProvider: ${path}`);
    }
    const values: Record<string, string> = {};
    for (const key of keys) {
      this.allowlist.lastIndex = 0;
      const value = this.environment[key];
      if (value !== undefined && this.allowlist.test(key)) values[key] = value;
    }
    return Object.freeze({ values: Object.freeze(values) });
  }
}

/** Loads Java properties from a file path and returns the requested property keys. */
export class FileConfigProvider implements ConfigProvider {
  private readonly paths = new AllowedPaths();

  configure(properties: Readonly<Record<string, string>>): Promise<void> {
    return this.paths.configure(properties['allowed.paths']);
  }

  async get(path: string | null, keys: readonly string[]): Promise<ConfigProviderData> {
    if (path === null || path.length === 0) return Object.freeze({ values: Object.freeze({}) });
    const authorizedPath = await this.paths.authorize(path);
    if (authorizedPath === null) return Object.freeze({ values: Object.freeze({}) });
    const contents = await readFile(authorizedPath, 'utf8').catch((error: unknown) => {
      throw new ConnectDataError(`Could not read properties from file ${path}`, { cause: error });
    });
    const properties = parseJavaProperties(contents);
    const values: Record<string, string> = {};
    for (const key of keys) {
      const value = properties.get(key);
      if (value !== undefined) values[key] = value;
    }
    return Object.freeze({ values: Object.freeze(values) });
  }
}

/** Loads each requested filename from a configured directory as a UTF-8 value. */
export class DirectoryConfigProvider implements ConfigProvider {
  private readonly paths = new AllowedPaths();

  configure(properties: Readonly<Record<string, string>>): Promise<void> {
    return this.paths.configure(properties['allowed.paths']);
  }

  async get(path: string | null, keys: readonly string[]): Promise<ConfigProviderData> {
    if (path === null || path.length === 0) return Object.freeze({ values: Object.freeze({}) });
    const authorizedPath = await this.paths.authorize(path);
    if (authorizedPath === null) return Object.freeze({ values: Object.freeze({}) });
    const directory = await stat(authorizedPath).catch(() => null);
    if (directory === null || !directory.isDirectory()) return Object.freeze({ values: Object.freeze({}) });
    const names = new Set(await readdir(authorizedPath));
    const values: Record<string, string> = {};
    for (const key of keys) {
      if (!names.has(key)) continue;
      const filePath = resolve(authorizedPath, key);
      const file = await stat(filePath).catch(() => null);
      if (file !== null && file.isFile()) values[key] = await readFile(filePath, 'utf8');
    }
    return Object.freeze({ values: Object.freeze(values) });
  }
}

class AllowedPaths {
  private allowed: readonly string[] | null = null;

  async configure(value: string | undefined): Promise<void> {
    const paths = value?.split(',').map((path) => path.trim()).filter((path) => path.length > 0) ?? [];
    if (paths.length === 0) {
      this.allowed = null;
      return;
    }
    const resolved: string[] = [];
    for (const path of paths) {
      if (!isAbsolute(path)) throw new ConnectDataError(`Allowed config provider path ${path} must be absolute`);
      try {
        resolved.push(await realpath(path));
      } catch (error) {
        throw new ConnectDataError(`Allowed config provider path ${path} does not exist`, { cause: error });
      }
    }
    this.allowed = Object.freeze(resolved);
  }

  async authorize(path: string): Promise<string | null> {
    const candidate = resolve(path);
    if (this.allowed === null) return candidate;
    let actual: string;
    try {
      actual = await realpath(candidate);
    } catch {
      return null;
    }
    return this.allowed.some((root) => isWithinPath(root, actual)) ? actual : null;
  }
}

function isWithinPath(root: string, candidate: string): boolean {
  const path = relative(root, candidate);
  return path === '' || (path !== '..' && !path.startsWith(`..${sep}`) && !isAbsolute(path));
}

function parseConfigVariable(value: string): { provider: string; path: string; key: string } | null {
  const separator = value.indexOf(':');
  if (separator <= 0) return null;
  const lastSeparator = value.lastIndexOf(':');
  const provider = value.slice(0, separator);
  const path = lastSeparator === separator ? '' : value.slice(separator + 1, lastSeparator);
  const key = value.slice(lastSeparator + 1);
  if (provider.length === 0 || key.length === 0) return null;
  return { provider, path, key };
}

function configList(value: unknown): readonly string[] {
  if (value === undefined || value === null || value === '') return Object.freeze([]);
  const entries = (Array.isArray(value) ? value : String(value).split(','))
    .map((entry) => String(entry).trim()).filter((entry) => entry.length > 0);
  if (new Set(entries).size !== entries.length) throw new ConnectDataError('config.providers contains duplicate aliases');
  return Object.freeze(entries);
}

async function closeProviders(providers: Iterable<ConfigProvider>): Promise<void> {
  const errors: unknown[] = [];
  for (const provider of providers) {
    try {
      await provider.close?.();
    } catch (error) {
      errors.push(error);
    }
  }
  if (errors.length > 0) throw new AggregateError(errors, 'Could not close config providers');
}

function parseJavaProperties(contents: string): Map<string, string> {
  const logicalLines: string[] = [];
  let current = '';
  for (const line of contents.replace(/\r\n?/g, '\n').split('\n')) {
    if (current.length === 0 && /^\s*[#!]/.test(line)) continue;
    if (current.length === 0) current = line;
    else current += line.replace(/^\s+/, '');
    let trailingSlashes = 0;
    for (let index = current.length - 1; index >= 0 && current[index] === '\\'; index--) trailingSlashes++;
    if (trailingSlashes % 2 === 1) {
      current = current.slice(0, -1);
      continue;
    }
    logicalLines.push(current);
    current = '';
  }
  if (current.length > 0) logicalLines.push(current);

  const properties = new Map<string, string>();
  for (const logicalLine of logicalLines) {
    let start = 0;
    while (start < logicalLine.length && /\s/.test(logicalLine[start]!)) start++;
    if (start === logicalLine.length || logicalLine[start] === '#' || logicalLine[start] === '!') continue;
    let separator = start;
    let escaped = false;
    while (separator < logicalLine.length) {
      const character = logicalLine[separator]!;
      if (!escaped && (character === '=' || character === ':' || /\s/.test(character))) break;
      if (character === '\\' && !escaped) escaped = true;
      else escaped = false;
      separator++;
    }
    const rawKey = logicalLine.slice(start, separator);
    let valueStart = separator;
    while (valueStart < logicalLine.length && /\s/.test(logicalLine[valueStart]!)) valueStart++;
    if (logicalLine[valueStart] === '=' || logicalLine[valueStart] === ':') valueStart++;
    while (valueStart < logicalLine.length && /\s/.test(logicalLine[valueStart]!)) valueStart++;
    properties.set(unescapeProperty(rawKey), unescapeProperty(logicalLine.slice(valueStart)));
  }
  return properties;
}

function unescapeProperty(value: string): string {
  let decoded = '';
  for (let index = 0; index < value.length; index++) {
    const character = value[index]!;
    if (character !== '\\') {
      decoded += character;
      continue;
    }
    const escaped = value[++index];
    if (escaped === undefined) continue;
    switch (escaped) {
      case 't': decoded += '\t'; break;
      case 'n': decoded += '\n'; break;
      case 'r': decoded += '\r'; break;
      case 'f': decoded += '\f'; break;
      case 'u': {
        const digits = value.slice(index + 1, index + 5);
        if (!/^[\da-fA-F]{4}$/.test(digits)) {
          throw new ConnectDataError('Malformed Unicode escape in configuration properties');
        }
        decoded += String.fromCharCode(Number.parseInt(digits, 16));
        index += 4;
        break;
      }
      default: decoded += escaped;
    }
  }
  return decoded;
}
