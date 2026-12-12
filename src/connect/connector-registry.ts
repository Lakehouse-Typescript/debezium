import { ConnectDataError } from './data.js';
import type { SinkConnector } from './sink-connector.js';
import type { ConnectorConfig, SourceConnector } from './connector.js';

export type ConnectorKind = 'source' | 'sink';

interface ConnectorPluginRegistrationBase {
  readonly name: string;
  readonly aliases?: readonly string[];
  readonly version?: string;
}

export type ConnectorPluginRegistration = ConnectorPluginRegistrationBase & (
  | { readonly kind: 'source'; readonly create: (config?: ConnectorConfig) => SourceConnector }
  | { readonly kind: 'sink'; readonly create: (config?: ConnectorConfig) => SinkConnector }
);

export interface ConnectorPluginDescriptor {
  readonly name: string;
  readonly aliases: readonly string[];
  readonly kind: ConnectorKind;
  readonly version?: string;
}

export interface ConnectorPluginInstance {
  readonly descriptor: ConnectorPluginDescriptor;
  readonly connector: SourceConnector | SinkConnector;
}

export class ConnectorRegistry {
  private readonly plugins = new Map<string, ConnectorPluginRegistration>();

  constructor(registrations: readonly ConnectorPluginRegistration[] = []) {
    for (const registration of registrations) this.register(registration);
  }

  register(registration: ConnectorPluginRegistration): this {
    validateRegistration(registration);
    const aliases = Object.freeze([...(registration.aliases ?? [])]);
    const names = [registration.name, ...aliases];
    const uniqueNames = new Set(names);
    if (uniqueNames.size !== names.length) {
      throw new ConnectDataError(`Connector plugin ${registration.name} repeats one of its names or aliases`);
    }
    for (const name of names) {
      if (this.plugins.has(name)) throw new ConnectDataError(`Connector plugin name ${name} is already registered`);
    }

    const stored = Object.freeze({ ...registration, aliases });
    for (const name of names) this.plugins.set(name, stored);
    return this;
  }

  has(name: string): boolean {
    return this.plugins.has(name);
  }

  create(name: string, config?: ConnectorConfig): ConnectorPluginInstance {
    const registration = this.plugins.get(name);
    if (registration === undefined) throw new ConnectDataError(`Connector plugin ${name} is not registered`);
    const connector = registration.create(config);
    if (!isConnector(connector)) {
      throw new ConnectDataError(`Connector plugin ${registration.name} returned an invalid connector`);
    }
    return Object.freeze({
      descriptor: descriptorOf(registration),
      connector,
    });
  }

  list(): readonly ConnectorPluginDescriptor[] {
    const unique = new Set(this.plugins.values());
    return Object.freeze([...unique].map(descriptorOf));
  }
}

function validateRegistration(registration: ConnectorPluginRegistration): void {
  if (typeof registration !== 'object' || registration === null || Array.isArray(registration)) {
    throw new ConnectDataError('Connector plugin registration must be an object');
  }
  if (typeof registration.name !== 'string' || registration.name.trim().length === 0) {
    throw new ConnectDataError('Connector plugin name must be a non-empty string');
  }
  if (registration.version !== undefined && registration.version.trim().length === 0) {
    throw new ConnectDataError(`Connector plugin ${registration.name} version must be a non-empty string`);
  }
  if (registration.kind !== 'source' && registration.kind !== 'sink') {
    throw new ConnectDataError('Connector plugin kind must be source or sink');
  }
  if (typeof registration.create !== 'function') {
    throw new ConnectDataError(`Connector plugin ${registration.name} must provide a factory`);
  }
  if (registration.aliases !== undefined && !Array.isArray(registration.aliases)) {
    throw new ConnectDataError(`Connector plugin ${registration.name} aliases must be an array`);
  }
  for (const alias of registration.aliases ?? []) {
    if (typeof alias !== 'string' || alias.trim().length === 0) {
      throw new ConnectDataError(`Connector plugin ${registration.name} has an empty alias`);
    }
  }
}

function descriptorOf(registration: ConnectorPluginRegistration): ConnectorPluginDescriptor {
  return Object.freeze({
    name: registration.name,
    aliases: Object.freeze([...(registration.aliases ?? [])]),
    kind: registration.kind,
    ...(registration.version === undefined ? {} : { version: registration.version }),
  });
}

function isConnector(value: unknown): value is SourceConnector | SinkConnector {
  if (typeof value !== 'object' || value === null) return false;
  const connector = value as Partial<SourceConnector & SinkConnector>;
  return typeof connector.version === 'function' && typeof connector.taskFactory === 'function' &&
    typeof connector.start === 'function' && typeof connector.taskConfigs === 'function' &&
    typeof connector.stop === 'function';
}
