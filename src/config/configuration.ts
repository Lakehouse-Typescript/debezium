export type ConfigType = 'boolean' | 'class' | 'double' | 'int' | 'list' | 'long' | 'password' | 'short' | 'string';

export type ConfigInputValue = string | number | bigint | boolean | readonly string[] | null;
export type ConfigValue = string | number | bigint | boolean | readonly string[] | Password | null;

export type ConfigValidator = (
  value: ConfigValue,
  values: Readonly<Record<string, ConfigValue>>,
) => string | undefined;

export interface ConfigFieldDefinition {
  readonly name: string;
  readonly type: ConfigType;
  readonly required?: boolean;
  readonly requiredWhen?: (values: Readonly<Record<string, ConfigValue>>) => boolean;
  readonly defaultValue?: ConfigInputValue;
  readonly documentation?: string;
  readonly group?: string;
  readonly importance?: 'high' | 'medium' | 'low';
  readonly sensitive?: boolean;
  readonly allowedValues?: readonly ConfigInputValue[];
  readonly validator?: ConfigValidator;
}

export interface ConfigFieldError {
  readonly name: string;
  readonly value?: unknown;
  readonly message: string;
}

export interface ConfigValidationResult {
  readonly values: Readonly<Record<string, ConfigValue>>;
  readonly errors: readonly ConfigFieldError[];
  readonly valid: boolean;
}

export interface ConfigDefinitionOptions {
  readonly componentName?: string;
  readonly allowUnknown?: boolean;
}

const INT16_MIN = -32_768;
const INT16_MAX = 32_767;
const INT32_MIN = -2_147_483_648;
const INT32_MAX = 2_147_483_647;
const INT64_MIN = -(1n << 63n);
const INT64_MAX = (1n << 63n) - 1n;

export class Password {
  constructor(readonly value: string) {
    Object.freeze(this);
  }

  toString(): string {
    return '[hidden]';
  }

  toJSON(): string {
    return '[hidden]';
  }
}

export class Configuration {
  private constructor(
    readonly raw: Readonly<Record<string, string>>,
    private readonly values: Readonly<Record<string, ConfigValue>>,
    private readonly sensitiveNames: ReadonlySet<string>,
  ) {}

  static fromValidation(
    raw: Readonly<Record<string, string>>,
    values: Readonly<Record<string, ConfigValue>>,
    fields: readonly ConfigFieldDefinition[],
  ): Configuration {
    const sensitiveNames = new Set([
      ...fields
        .filter((field) => field.sensitive || field.type === 'password' || isSensitiveConfigName(field.name))
        .map((field) => field.name),
      ...Object.keys(raw).filter(isSensitiveConfigName),
    ]);
    return new Configuration(Object.freeze({ ...raw }), Object.freeze({ ...values }), sensitiveNames);
  }

  hasKey(name: string): boolean {
    return Object.hasOwn(this.values, name);
  }

  get(name: string): ConfigValue | undefined {
    return this.values[name];
  }

  getString(name: string): string | undefined {
    return this.expect(name, 'string');
  }

  getBoolean(name: string): boolean | undefined {
    return this.expect(name, 'boolean');
  }

  getShort(name: string): number | undefined {
    return this.expect(name, 'short');
  }

  getInt(name: string): number | undefined {
    return this.expect(name, 'int');
  }

  getLong(name: string): bigint | undefined {
    return this.expect(name, 'long');
  }

  getDouble(name: string): number | undefined {
    return this.expect(name, 'double');
  }

  getList(name: string): readonly string[] | undefined {
    return this.expect(name, 'list');
  }

  getPassword(name: string): Password | undefined {
    return this.expect(name, 'password');
  }

  toObject(options: { readonly redactSensitive?: boolean } = {}): Readonly<Record<string, ConfigValue>> {
    if (options.redactSensitive === false) return Object.freeze({ ...this.values });
    const redacted: Record<string, ConfigValue> = {};
    for (const [name, value] of Object.entries(this.values)) {
      redacted[name] = this.sensitiveNames.has(name) ? '[hidden]' : value;
    }
    return Object.freeze(redacted);
  }

  toJSON(): Readonly<{ raw: Readonly<Record<string, string>>; values: Readonly<Record<string, ConfigValue>> }> {
    const raw: Record<string, string> = {};
    for (const [name, value] of Object.entries(this.raw)) {
      raw[name] = this.sensitiveNames.has(name) ? '[hidden]' : value;
    }
    return Object.freeze({ raw: Object.freeze(raw), values: this.toObject() });
  }

  private expect<T extends ConfigValue>(name: string, type: ConfigType): T | undefined {
    const value = this.values[name];
    if (value === undefined || value === null) return undefined;
    if (!matchesType(type, value)) {
      throw new TypeError(`Configuration ${name} is not a ${type} value`);
    }
    return value as T;
  }
}

export class ConfigValidationError extends TypeError {
  readonly errors: readonly ConfigFieldError[];

  constructor(errors: readonly ConfigFieldError[], componentName?: string) {
    const prefix = componentName === undefined ? 'Configuration is invalid' : `Configuration for ${componentName} is invalid`;
    super(`${prefix}: ${errors.map(({ name, message }) => `${name}: ${message}`).join('; ')}`);
    this.name = new.target.name;
    this.errors = Object.freeze([...errors]);
  }
}

export class ConfigDefinition {
  private readonly byName: ReadonlyMap<string, ConfigFieldDefinition>;
  readonly componentName: string | undefined;
  readonly allowUnknown: boolean;

  constructor(fields: readonly ConfigFieldDefinition[], options: ConfigDefinitionOptions = {}) {
    this.componentName = options.componentName;
    this.allowUnknown = options.allowUnknown ?? true;
    const byName = new Map<string, ConfigFieldDefinition>();
    for (const field of fields) {
      validateFieldDefinition(field);
      if (byName.has(field.name)) throw new TypeError(`Configuration field ${field.name} is defined more than once`);
      if (field.defaultValue !== undefined) parseValue(field.type, field.defaultValue);
      for (const value of field.allowedValues ?? []) parseValue(field.type, value);
      byName.set(field.name, Object.freeze({
        ...field,
        ...(field.allowedValues === undefined ? {} : { allowedValues: Object.freeze([...field.allowedValues]) }),
      }));
    }
    this.byName = byName;
  }

  all(): readonly ConfigFieldDefinition[] {
    return Object.freeze([...this.byName.values()]);
  }

  field(name: string): ConfigFieldDefinition | undefined {
    return this.byName.get(name);
  }

  validate(input: Readonly<Record<string, ConfigInputValue | undefined>>): ConfigValidationResult {
    if (!isRecord(input)) throw new TypeError('Configuration must be an object');
    const raw: Record<string, string> = {};
    for (const [name, value] of Object.entries(input)) {
      if (value !== undefined && value !== null) raw[name] = rawValue(value);
    }

    const errors: ConfigFieldError[] = [];
    const values: Record<string, ConfigValue> = {};
    for (const field of this.byName.values()) {
      const supplied = Object.hasOwn(input, field.name) && input[field.name] !== undefined;
      const rawValueForField = supplied ? input[field.name] : field.defaultValue;
      if (rawValueForField === undefined || rawValueForField === null) {
        if (field.required === true) errors.push({ name: field.name, message: 'A value is required' });
        continue;
      }

      try {
        const value = parseValue(field.type, rawValueForField);
        values[field.name] = value;
        if (field.allowedValues !== undefined && !field.allowedValues.some((allowed) => equalConfigValues(value, parseValue(field.type, allowed)))) {
          const message = field.sensitive || field.type === 'password' || isSensitiveConfigName(field.name)
            ? 'Must be one of the allowed values'
            : `Must be one of ${field.allowedValues.map(displayValue).join(', ')}`;
          errors.push({ name: field.name, value: fieldErrorValue(field, rawValueForField), message });
        }
      } catch (error) {
        errors.push({ name: field.name, value: fieldErrorValue(field, rawValueForField), message: error instanceof Error ? error.message : String(error) });
      }
    }

    if (!this.allowUnknown) {
      for (const name of Object.keys(input)) {
        if (!this.byName.has(name)) errors.push({ name, message: 'Unknown configuration field' });
      }
    } else {
      for (const [name, value] of Object.entries(input)) {
        if (!this.byName.has(name) && value !== undefined) values[name] = value === null ? null : rawValue(value);
      }
    }

    const readonlyValues = Object.freeze({ ...values });
    for (const field of this.byName.values()) {
      if (field.requiredWhen !== undefined && values[field.name] == null) {
        try {
          if (field.requiredWhen(readonlyValues)) errors.push({ name: field.name, message: 'A value is required' });
        } catch (error) {
          errors.push({ name: field.name, message: error instanceof Error ? error.message : String(error) });
        }
      }
      const value = values[field.name];
      if (value === undefined || field.validator === undefined) continue;
      try {
        const message = field.validator(value, readonlyValues);
        if (message !== undefined) errors.push({ name: field.name, value: fieldErrorValue(field, value), message });
      } catch (error) {
        errors.push({ name: field.name, value: fieldErrorValue(field, value), message: error instanceof Error ? error.message : String(error) });
      }
    }

    return Object.freeze({ values: readonlyValues, errors: Object.freeze(errors), valid: errors.length === 0 });
  }

  parse(input: Readonly<Record<string, ConfigInputValue | undefined>>): Configuration {
    const validation = this.validate(input);
    if (!validation.valid) throw new ConfigValidationError(validation.errors, this.componentName);
    const raw: Record<string, string> = {};
    for (const [name, value] of Object.entries(input)) {
      if (value !== undefined && value !== null) raw[name] = rawValue(value);
    }
    return Configuration.fromValidation(raw, validation.values, this.all());
  }
}

export const ConfigValidators = Object.freeze({
  nonEmptyString(value: ConfigValue): string | undefined {
    return typeof value === 'string' && value.trim().length > 0 ? undefined : 'Must be a non-empty string';
  },
  oneOf(...allowed: readonly ConfigValue[]): ConfigValidator {
    return (value) => allowed.some((candidate) => equalConfigValues(value, candidate))
      ? undefined
      : `Must be one of ${allowed.map(displayValue).join(', ')}`;
  },
  range(options: { readonly min?: number | bigint; readonly max?: number | bigint }): ConfigValidator {
    return (value) => {
      if (typeof value !== 'number' && typeof value !== 'bigint') return 'Must be numeric';
      const below = options.min !== undefined && value < options.min;
      const above = options.max !== undefined && value > options.max;
      if (!below && !above) return undefined;
      return `Must be ${options.min === undefined ? '' : `at least ${options.min}`}${options.min !== undefined && options.max !== undefined ? ' and ' : ''}${options.max === undefined ? '' : `at most ${options.max}`}`;
    };
  },
  pattern(pattern: RegExp, message = 'Does not match the required format'): ConfigValidator {
    return (value) => {
      if (typeof value !== 'string') return 'Must be a string';
      pattern.lastIndex = 0;
      return pattern.test(value) ? undefined : message;
    };
  },
});

export function isSensitiveConfigName(name: string): boolean {
  return /(?:^|[._-])(password|passwd|pass|secret|token|credential|private[-_.]?key)(?:$|[._-])/i.test(name);
}

function validateFieldDefinition(field: ConfigFieldDefinition): void {
  if (typeof field !== 'object' || field === null || Array.isArray(field)) throw new TypeError('Configuration field definition must be an object');
  if (typeof field.name !== 'string' || field.name.trim().length === 0) throw new TypeError('Configuration field name must be a non-empty string');
  if (field.name !== field.name.trim()) throw new TypeError('Configuration field name cannot start or end with whitespace');
  if (!['boolean', 'class', 'double', 'int', 'list', 'long', 'password', 'short', 'string'].includes(field.type)) {
    throw new TypeError(`Unsupported configuration type ${String(field.type)}`);
  }
}

function parseValue(type: ConfigType, value: ConfigInputValue): ConfigValue {
  if (value === null) return null;
  switch (type) {
    case 'string':
    case 'class':
      if (typeof value === 'string') return value;
      throw new TypeError('Must be a string');
    case 'password':
      if (typeof value === 'string') return new Password(value);
      throw new TypeError('Must be a string');
    case 'boolean':
      if (typeof value === 'boolean') return value;
      if (typeof value === 'string' && /^(true|false)$/i.test(value.trim())) return value.trim().toLowerCase() === 'true';
      throw new TypeError('Must be true or false');
    case 'short':
      return parseInteger(value, INT16_MIN, INT16_MAX, 'short');
    case 'int':
      return parseInteger(value, INT32_MIN, INT32_MAX, 'integer');
    case 'long':
      return parseLong(value);
    case 'double':
      return parseDouble(value);
    case 'list':
      if (Array.isArray(value)) return Object.freeze(value.map((item) => item.trim()));
      if (typeof value !== 'string') throw new TypeError('Must be a comma-separated list');
      return Object.freeze(parseCsvList(value));
  }
}

function parseInteger(value: ConfigInputValue, min: number, max: number, label: string): number {
  const parsed = typeof value === 'number' ? value : typeof value === 'string' && /^[-+]?\d+$/.test(value.trim()) ? Number(value.trim()) : NaN;
  if (!Number.isSafeInteger(parsed) || parsed < min || parsed > max) throw new TypeError(`Must be a ${label} between ${min} and ${max}`);
  return parsed;
}

function parseLong(value: ConfigInputValue): bigint {
  if (typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'bigint') throw new TypeError('Must be a 64-bit integer');
  if (typeof value === 'number' && !Number.isSafeInteger(value)) throw new TypeError('Must be a safe 64-bit integer input');
  let parsed: bigint;
  try {
    parsed = BigInt(value);
  } catch {
    throw new TypeError('Must be a 64-bit integer');
  }
  if (parsed < INT64_MIN || parsed > INT64_MAX) throw new TypeError('Must fit in a signed 64-bit integer');
  return parsed;
}

function parseDouble(value: ConfigInputValue): number {
  const parsed = typeof value === 'number' ? value : typeof value === 'string' && value.trim().length > 0 ? Number(value) : NaN;
  if (!Number.isFinite(parsed)) throw new TypeError('Must be a finite number');
  return parsed;
}

function parseCsvList(value: string): string[] {
  if (value.length === 0) return [];
  const values: string[] = [];
  let item = '';
  let quoted = false;
  for (let index = 0; index < value.length; index++) {
    const character = value[index]!;
    if (character === '"') {
      if (quoted && value[index + 1] === '"') {
        item += '"';
        index++;
      } else {
        quoted = !quoted;
      }
    } else if (character === ',' && !quoted) {
      values.push(item.trim());
      item = '';
    } else {
      item += character;
    }
  }
  if (quoted) throw new TypeError('List contains an unterminated quoted value');
  values.push(item.trim());
  return values;
}

function rawValue(value: Exclude<ConfigInputValue, null>): string {
  return Array.isArray(value) ? value.join(',') : String(value);
}

function matchesType(type: ConfigType, value: ConfigValue): boolean {
  switch (type) {
    case 'boolean': return typeof value === 'boolean';
    case 'short':
    case 'int':
    case 'double': return typeof value === 'number';
    case 'long': return typeof value === 'bigint';
    case 'list': return Array.isArray(value);
    case 'password': return value instanceof Password;
    case 'class':
    case 'string': return typeof value === 'string';
  }
}

function equalConfigValues(left: ConfigValue, right: ConfigValue): boolean {
  if (left instanceof Password) return right instanceof Password && left.value === right.value;
  if (right instanceof Password) return false;
  if (Array.isArray(left) && Array.isArray(right)) return left.length === right.length && left.every((item, index) => item === right[index]);
  return left === right;
}

function displayValue(value: unknown): string {
  if (value instanceof Password) return '[hidden]';
  if (typeof value === 'string') return JSON.stringify(value);
  return String(value);
}

function valueForError(value: ConfigValue): unknown {
  return value instanceof Password ? '[hidden]' : value;
}

function fieldErrorValue(field: ConfigFieldDefinition, value: unknown): unknown {
  return field.sensitive === true || field.type === 'password' || isSensitiveConfigName(field.name)
    ? '[hidden]'
    : valueForError(value as ConfigValue);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function isConfigValidationError(error: unknown): error is ConfigValidationError {
  return error instanceof ConfigValidationError;
}
