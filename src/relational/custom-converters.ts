import { createRequire } from 'node:module';
import { isAbsolute, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { ConnectDataError, Schema, SchemaBuilder } from '../connect/data.js';
import type {
  CustomConverter,
  CustomConverterFactory,
  CustomConverterFactoryRegistryOptions,
  CustomValueConverter,
  RelationalColumnMetadata,
} from './column-metadata.js';
import { relationalColumn } from './column-metadata.js';
import { registerBuiltInCustomConverterFactories } from './builtin-custom-converters.js';

interface ConverterDefinition {
  readonly schema: Schema;
  readonly converter: CustomValueConverter;
}

interface CachedDefinition {
  readonly fingerprint: string;
  readonly definition: ConverterDefinition | null;
}

/** Holds configured converters and caches their schema and value registrations by source column. */
export class CustomConverterRegistry {
  private readonly definitions = new Map<string, CachedDefinition>();

  constructor(private readonly converters: readonly CustomConverter[] = []) {
    for (const converter of converters) validateConverter(converter);
  }

  registerConverterFor(
    metadata: RelationalColumnMetadata,
    defaultValue: unknown = metadata.defaultValue,
  ): SchemaBuilder | undefined {
    const key = columnKey(metadata.dataCollection, metadata.name);
    const fingerprint = metadataFingerprint(metadata, defaultValue);
    const cached = this.definitions.get(key);
    if (cached?.fingerprint === fingerprint) {
      return cached.definition === null ? undefined : SchemaBuilder.from(cached.definition.schema);
    }

    let definition: ConverterDefinition | null = null;
    const field = relationalColumn({ ...metadata, defaultValue });
    for (const converter of this.converters) {
      const registration: { definition: ConverterDefinition | null } = { definition: null };
      converter.converterFor(field, {
        register(fieldSchema, valueConverter) {
          if (registration.definition !== null) {
            throw new ConnectDataError(`Custom converter registered more than once for ${metadata.dataCollection}.${metadata.name}`);
          }
          if (typeof valueConverter !== 'function') {
            throw new ConnectDataError(`Custom converter for ${metadata.dataCollection}.${metadata.name} must register a value function`);
          }
          const schema = fieldSchema instanceof Schema ? fieldSchema : fieldSchema.build();
          registration.definition = { schema, converter: valueConverter };
        },
      });
      if (registration.definition !== null) {
        definition = registration.definition;
        break;
      }
    }
    this.definitions.set(key, { fingerprint, definition });
    return definition === null ? undefined : SchemaBuilder.from(definition.schema);
  }

  getValueConverter(metadata: Pick<RelationalColumnMetadata, 'dataCollection' | 'name'>): CustomValueConverter | undefined {
    const definition = this.definitions.get(columnKey(metadata.dataCollection, metadata.name))?.definition;
    return definition?.converter;
  }

  getValueSchema(metadata: Pick<RelationalColumnMetadata, 'dataCollection' | 'name'>): Schema | undefined {
    const definition = this.definitions.get(columnKey(metadata.dataCollection, metadata.name))?.definition;
    return definition?.schema;
  }

  isEmpty(): boolean {
    return this.converters.length === 0;
  }

  instances(): readonly CustomConverter[] {
    return this.converters;
  }
}

/** Resolves Java-compatible converter aliases to registered TypeScript factories or ESM packages. */
export class CustomConverterFactoryRegistry {
  private readonly factories = new Map<string, CustomConverterFactory>();
  private readonly moduleSpecifierResolver: (specifier: string) => Promise<string>;

  constructor(options: CustomConverterFactoryRegistryOptions = {}) {
    this.moduleSpecifierResolver = options.moduleSpecifierResolver ?? resolveModuleSpecifier;
    registerBuiltInCustomConverterFactories(this);
  }

  register(name: string, factory: CustomConverterFactory, aliases: readonly string[] = []): this {
    const names = [name, ...aliases];
    if (names.some((entry) => typeof entry !== 'string' || entry.trim().length === 0)) {
      throw new ConnectDataError('Custom converter factory names and aliases must be non-empty strings');
    }
    if (new Set(names).size !== names.length) {
      throw new ConnectDataError(`Custom converter factory ${name} repeats a name or alias`);
    }
    if (typeof factory !== 'function') throw new ConnectDataError(`Custom converter factory ${name} must be a function`);
    for (const entry of names) {
      if (this.factories.has(entry)) throw new ConnectDataError(`Custom converter factory ${entry} is already registered`);
    }
    for (const entry of names) this.factories.set(entry, factory);
    return this;
  }

  async createFromConfig(config: Readonly<Record<string, unknown>>): Promise<CustomConverterRegistry> {
    const converterAliases = splitList(config.converters);
    const converters: CustomConverter[] = [];
    for (const alias of converterAliases) {
      // Debezium reads `<alias>.type`; earlier releases of this package only read the longer form.
      const prefix = [`custom.converter.${alias}.`, `${alias}.`].find((candidate) => Object.hasOwn(config, `${candidate}type`));
      const typeValue = prefix === undefined ? undefined : config[`${prefix}type`];
      if (prefix === undefined || typeof typeValue !== 'string' || typeValue.trim().length === 0) {
        throw new ConnectDataError(`Configuration ${alias}.type is required for converter ${alias}`);
      }
      const properties: Record<string, string> = {};
      for (const [key, value] of Object.entries(config)) {
        if (key.startsWith(prefix) && key !== prefix + 'type' && value !== undefined && value !== null) {
          properties[key.slice(prefix.length)] = String(value);
        }
      }
      const factory = this.factories.get(typeValue);
      const converter = factory === undefined
        ? await loadModuleConverter(typeValue, this.moduleSpecifierResolver)
        : factory();
      validateConverter(converter);
      converter.configure(Object.freeze(properties));
      converters.push(converter);
    }
    return new CustomConverterRegistry(Object.freeze(converters));
  }

  names(): readonly string[] {
    return Object.freeze([...this.factories.keys()].sort());
  }
}

export async function loadCustomConverterRegistry(
  config: Readonly<Record<string, unknown>>,
  factories: CustomConverterFactoryRegistry = new CustomConverterFactoryRegistry(),
): Promise<CustomConverterRegistry> {
  return factories.createFromConfig(config);
}

function validateConverter(value: unknown): asserts value is CustomConverter {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new ConnectDataError('Custom converter must be an object');
  }
  const converter = value as Partial<CustomConverter>;
  if (typeof converter.configure !== 'function' || typeof converter.converterFor !== 'function') {
    throw new ConnectDataError('Custom converter must provide configure() and converterFor() methods');
  }
}

function splitList(value: unknown): readonly string[] {
  if (value === undefined || value === null || value === '') return Object.freeze([]);
  const entries = (Array.isArray(value) ? value : String(value).split(','))
    .map((entry) => String(entry).trim())
    .filter((entry) => entry.length > 0);
  if (new Set(entries).size !== entries.length) throw new ConnectDataError('Configuration converters contains duplicate aliases');
  return Object.freeze(entries);
}

function columnKey(table: string, column: string): string {
  return `${table}.${column}`;
}

function metadataFingerprint(metadata: RelationalColumnMetadata, defaultValue: unknown): string {
  return JSON.stringify([
    metadata.dataCollection,
    metadata.name,
    metadata.jdbcType,
    metadata.nativeType,
    metadata.typeName,
    metadata.typeExpression,
    metadata.length,
    metadata.scale,
    metadata.optional,
    metadata.hasDefaultValue,
    stableValue(defaultValue),
    metadata.charsetName,
  ]);
}

function stableValue(value: unknown): unknown {
  if (typeof value === 'bigint') return `${value}n`;
  if (value instanceof Uint8Array) return Array.from(value);
  if (value instanceof Date) return value.toISOString();
  return value;
}

async function loadModuleConverter(
  specifier: string,
  resolveSpecifier: (specifier: string) => Promise<string>,
): Promise<CustomConverter> {
  let moduleUrl: string;
  try {
    moduleUrl = await resolveSpecifier(specifier);
  } catch (error) {
    throw new ConnectDataError(`Could not resolve custom converter module ${specifier}`, { cause: error });
  }
  let imported: Record<string, unknown>;
  try {
    imported = await import(moduleUrl) as Record<string, unknown>;
  } catch (error) {
    throw new ConnectDataError(`Could not load custom converter module ${specifier}`, { cause: error });
  }
  const implementation = imported.default ?? imported.CustomConverter;
  let converter: unknown;
  try {
    converter = typeof implementation === 'function'
      ? Reflect.construct(implementation as new () => unknown, [])
      : implementation;
  } catch (error) {
    throw new ConnectDataError(`Could not construct custom converter from ${specifier}`, { cause: error });
  }
  validateConverter(converter);
  return converter;
}

async function resolveModuleSpecifier(specifier: string): Promise<string> {
  if (specifier.startsWith('.') || isAbsolute(specifier)) {
    return pathToFileURL(isAbsolute(specifier) ? specifier : resolve(process.cwd(), specifier)).href;
  }
  try {
    const requireFromApplication = createRequire(resolve(process.cwd(), 'package.json'));
    return pathToFileURL(requireFromApplication.resolve(specifier)).href;
  } catch {
    return specifier;
  }
}
