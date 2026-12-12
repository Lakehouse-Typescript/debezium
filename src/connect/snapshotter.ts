import { ConnectDataError } from './data.js';

export type SnapshotterProperties = Readonly<Record<string, unknown>>;

/** Controls snapshot and streaming decisions for a source connector. */
export interface Snapshotter {
  name(): string;
  configure(properties: SnapshotterProperties): void;
  shouldSnapshotData(offsetExists: boolean, snapshotInProgress: boolean): boolean;
  shouldSnapshotSchema(offsetExists: boolean, snapshotInProgress: boolean): boolean;
  shouldStream(): boolean;
  shouldSnapshotOnSchemaError(): boolean;
  shouldSnapshotOnDataError(): boolean;
  shouldStreamEventsStartingFromSnapshot?(): boolean;
  snapshotCompleted?(): void;
  snapshotAborted?(): void;
}

export type SnapshotterFactory = () => Snapshotter;

/** Resolves built-in and application supplied snapshot modes by their Java-compatible names. */
export class SnapshotterRegistry {
  private readonly factories = new Map<string, SnapshotterFactory>();

  register(name: string, factory: SnapshotterFactory, aliases: readonly string[] = []): this {
    const names = [name, ...aliases].map(normalizeName);
    if (names.some((candidate) => candidate.length === 0)) {
      throw new ConnectDataError('Snapshotter names and aliases must be non-empty strings');
    }
    if (new Set(names).size !== names.length) {
      throw new ConnectDataError(`Snapshotter ${name} repeats a name or alias`);
    }
    if (typeof factory !== 'function') throw new ConnectDataError(`Snapshotter ${name} must provide a factory`);
    for (const candidate of names) {
      if (this.factories.has(candidate)) throw new ConnectDataError(`Snapshotter ${candidate} is already registered`);
    }
    for (const candidate of names) this.factories.set(candidate, factory);
    return this;
  }

  create(name: string, properties: SnapshotterProperties = {}): Snapshotter {
    const normalizedName = normalizeName(name);
    const factory = this.factories.get(normalizedName);
    if (factory === undefined) throw new ConnectDataError(`Snapshotter ${name} is not registered`);
    const snapshotter = factory();
    if (!isSnapshotter(snapshotter)) throw new ConnectDataError(`Snapshotter ${name} returned an invalid implementation`);
    snapshotter.configure(Object.freeze({ ...properties }));
    return snapshotter;
  }

  createFromConfig(config: SnapshotterProperties): Snapshotter {
    const mode = readName(config['snapshot.mode']) ?? 'initial';
    const name = mode.toLowerCase() === 'custom'
      ? readName(config['snapshot.mode.custom.name'])
      : mode;
    if (name === null || name.length === 0) {
      throw new ConnectDataError('snapshot.mode.custom.name is required when snapshot.mode is custom');
    }
    return this.create(name, config);
  }

  names(): readonly string[] {
    return Object.freeze([...this.factories.keys()].sort());
  }
}

/** Creates the standard Debezium snapshot modes. */
export function createBuiltInSnapshotterRegistry(): SnapshotterRegistry {
  const registry = new SnapshotterRegistry();
  registry
    .register('always', () => new BuiltInSnapshotter('always'))
    .register('initial', () => new BuiltInSnapshotter('initial'))
    .register('initial_only', () => new BuiltInSnapshotter('initial_only'))
    .register('never', () => new BuiltInSnapshotter('never'))
    .register('no_data', () => new BuiltInSnapshotter('no_data'))
    .register('recovery', () => new BuiltInSnapshotter('recovery'))
    .register('when_needed', () => new BuiltInSnapshotter('when_needed'))
    .register('when_needed_no_data', () => new BuiltInSnapshotter('when_needed_no_data'))
    .register('configuration_based', () => new BuiltInSnapshotter('configuration_based'));
  return registry;
}

export function createSnapshotterForMode(
  mode: string,
  properties: SnapshotterProperties = {},
  registry: SnapshotterRegistry = createBuiltInSnapshotterRegistry(),
): Snapshotter {
  return registry.createFromConfig({ ...properties, 'snapshot.mode': mode });
}

class BuiltInSnapshotter implements Snapshotter {
  private properties: SnapshotterProperties = Object.freeze({});

  constructor(private readonly mode: BuiltInSnapshotMode) {}

  name(): string {
    return this.mode;
  }

  configure(properties: SnapshotterProperties): void {
    this.properties = properties;
  }

  shouldSnapshotData(offsetExists: boolean, snapshotInProgress: boolean): boolean {
    switch (this.mode) {
      case 'always': return true;
      case 'initial':
      case 'initial_only':
      case 'when_needed': return !offsetExists || snapshotInProgress;
      case 'when_needed_no_data':
      case 'never':
      case 'no_data':
      case 'recovery': return false;
      case 'configuration_based': return booleanSetting(this.properties, 'snapshot.mode.configuration.based.snapshot.data');
    }
  }

  shouldSnapshotSchema(offsetExists: boolean, snapshotInProgress: boolean): boolean {
    switch (this.mode) {
      case 'always': return true;
      case 'initial':
      case 'initial_only':
      case 'no_data':
      case 'when_needed':
      case 'when_needed_no_data': return !offsetExists || snapshotInProgress;
      case 'recovery': return true;
      case 'never': return false;
      case 'configuration_based': return booleanSetting(this.properties, 'snapshot.mode.configuration.based.snapshot.schema');
    }
  }

  shouldStream(): boolean {
    if (this.mode === 'initial_only') return false;
    if (this.mode === 'configuration_based') {
      return booleanSetting(this.properties, 'snapshot.mode.configuration.based.start.stream');
    }
    return true;
  }

  shouldSnapshotOnSchemaError(): boolean {
    return this.mode === 'recovery' || this.mode === 'configuration_based' &&
      booleanSetting(this.properties, 'snapshot.mode.configuration.based.snapshot.on.schema.error');
  }

  shouldSnapshotOnDataError(): boolean {
    return (this.mode === 'when_needed' || this.mode === 'when_needed_no_data') ||
      this.mode === 'configuration_based' &&
      booleanSetting(this.properties, 'snapshot.mode.configuration.based.snapshot.on.data.error');
  }

  shouldStreamEventsStartingFromSnapshot(): boolean {
    return this.mode !== 'recovery';
  }
}

type BuiltInSnapshotMode =
  | 'always'
  | 'configuration_based'
  | 'initial'
  | 'initial_only'
  | 'never'
  | 'no_data'
  | 'recovery'
  | 'when_needed'
  | 'when_needed_no_data';

function booleanSetting(properties: SnapshotterProperties, name: string): boolean {
  const value = properties[name];
  if (value === undefined) return false;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'string') {
    const normalized = value.trim().toLowerCase();
    if (normalized === 'true') return true;
    if (normalized === 'false') return false;
  }
  throw new ConnectDataError(`${name} must be a boolean`);
}

function normalizeName(name: string): string {
  if (typeof name !== 'string') throw new ConnectDataError('Snapshotter names must be strings');
  return name.trim().toLowerCase().replaceAll('-', '_');
}

function readName(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== 'string') throw new ConnectDataError('snapshot.mode must be a string');
  return value.trim();
}

function isSnapshotter(value: unknown): value is Snapshotter {
  if (typeof value !== 'object' || value === null) return false;
  const candidate = value as Partial<Snapshotter>;
  return typeof candidate.name === 'function' && typeof candidate.configure === 'function' &&
    typeof candidate.shouldSnapshotData === 'function' && typeof candidate.shouldSnapshotSchema === 'function' &&
    typeof candidate.shouldStream === 'function' && typeof candidate.shouldSnapshotOnSchemaError === 'function' &&
    typeof candidate.shouldSnapshotOnDataError === 'function';
}
