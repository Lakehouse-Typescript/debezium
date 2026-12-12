import {
  ConfigDefinition,
  ConfigValidationError,
  isSensitiveConfigName,
  type ConfigFieldError,
  type ConfigValidationResult,
} from '../config/configuration.js';
import type { ConnectorConfig, ConnectorConfigError } from './connector.js';

export interface ConnectorConfigValidator {
  configDefinition?(): ConfigDefinition;
  validate?(config: ConnectorConfig): Promise<readonly ConnectorConfigError[]> | readonly ConnectorConfigError[];
}

export interface ConnectorConfigValidation {
  readonly definition?: ConfigDefinition;
  readonly result?: ConfigValidationResult;
  readonly errors: readonly ConfigFieldError[];
}

export async function connectorConfigValidation(
  connector: ConnectorConfigValidator,
  config: ConnectorConfig,
): Promise<ConnectorConfigValidation> {
  const definition = connector.configDefinition?.();
  const result = definition?.validate(config);
  const errors: ConfigFieldError[] = result?.errors.map((error) => ({ ...error })) ?? [];
  const connectorErrors = await connector.validate?.(config);
  for (const error of connectorErrors ?? []) {
    const field = definition?.field(error.name);
    const includeValue = field !== undefined && field.sensitive !== true && field.type !== 'password' &&
      !isSensitiveConfigName(error.name) && error.value !== undefined;
    errors.push({
      name: error.name,
      message: error.message,
      ...(includeValue ? { value: error.value } : {}),
    });
  }
  return Object.freeze({
    ...(definition === undefined ? {} : { definition }),
    ...(result === undefined ? {} : { result }),
    errors: Object.freeze(errors),
  });
}

export async function validateConnectorConfig(
  connector: ConnectorConfigValidator,
  config: ConnectorConfig,
): Promise<void> {
  const validation = await connectorConfigValidation(connector, config);
  if (validation.errors.length > 0) {
    throw new ConfigValidationError(validation.errors, validation.definition?.componentName);
  }
}
