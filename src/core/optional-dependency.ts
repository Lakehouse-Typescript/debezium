import { createRequire } from 'node:module';
import { ConfigurationError } from './errors.js';

const require = createRequire(import.meta.url);

/** Loads a service client only when its connector is used. */
export function optionalDependency<T extends object>(specifier: string): T {
  let dependency: T | undefined;
  return new Proxy({} as T, {
    get(_target, property) {
      if (dependency === undefined) {
        try {
          require.resolve(specifier);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== 'MODULE_NOT_FOUND') throw error;
          const packageName = specifier.startsWith('@')
            ? specifier.split('/').slice(0, 2).join('/')
            : specifier.split('/')[0]!;
          throw new ConfigurationError(`Install ${packageName} to use this connector`, { cause: error });
        }
        dependency = require(specifier) as T;
      }
      return Reflect.get(dependency, property, dependency);
    },
  });
}
