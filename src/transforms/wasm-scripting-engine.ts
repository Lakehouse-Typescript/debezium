import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { ConnectDataError, Schema, Struct } from '../connect/data.js';
import type { ScriptBindings, ScriptingEngine } from './content-based-router.js';

const MAX_MEMORY_PAGES = 65_536;
const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** Evaluates Debezium's file-backed WebAssembly scripting ABI. */
export function createWasmExpressionEngine(language: string, expression: string): ScriptingEngine {
  const engineName = language.startsWith('wasm.') ? language.slice('wasm.'.length) : language;
  if (engineName !== 'chicory' && engineName !== 'chicory-interpreter') {
    throw new ConnectDataError(`Wasm engine ${language} is not registered`);
  }

  const wasmModule = loadModule(expression);
  const memory = new WebAssembly.Memory({ initial: 2, maximum: MAX_MEMORY_PAGES });
  const objects: unknown[] = [];
  let instance: WebAssembly.Instance | undefined;

  const requiredInstance = (): WebAssembly.Instance => {
    if (instance === undefined) throw new ConnectDataError('Wasm module is not initialized');
    return instance;
  };
  const exportedFunction = (name: string): ((...args: number[]) => number | bigint | void) => {
    const value = requiredInstance().exports[name];
    if (typeof value !== 'function') throw new ConnectDataError(`Wasm module must export ${name}`);
    return value as (...args: number[]) => number | bigint | void;
  };
  const free = (pointer: number): void => {
    exportedFunction('free')(pointer);
  };
  const malloc = (size: number): number => {
    const result = exportedFunction('malloc')(size);
    if (typeof result !== 'number' || !Number.isSafeInteger(result) || result < 0) {
      throw new ConnectDataError('Wasm module returned an invalid memory pointer');
    }
    return result;
  };
  const register = (value: unknown): number => {
    objects.push(value);
    return objects.length - 1;
  };
  const objectAt = (reference: number): unknown => {
    if (!Number.isSafeInteger(reference) || reference < 0 || reference >= objects.length) {
      throw new ConnectDataError(`Wasm module used invalid object reference ${reference}`);
    }
    return objects[reference];
  };
  const imports = {
    memory,
    get: (objectReference: number, fieldNamePointer: number): number => {
      let fieldName: string;
      try {
        fieldName = readCString(memory, fieldNamePointer);
      } finally {
        free(fieldNamePointer);
      }
      const path = fieldName.split('.');
      if (path.some((part) => part.length === 0)) throw new ConnectDataError('Wasm module requested an empty field path');
      let value = objectAt(objectReference);
      for (const field of path) value = resolveField(value, field);
      return register(value === undefined ? null : value);
    },
    getArrayElem: (objectReference: number, index: number): number => {
      const value = objectAt(objectReference);
      if (!Array.isArray(value)) throw new ConnectDataError('Wasm module requested an element from a non-array value');
      if (!Number.isSafeInteger(index) || index < 0 || index >= value.length) {
        throw new ConnectDataError(`Wasm module requested array index ${index} outside the array`);
      }
      const element = value[index];
      return register(element === undefined ? null : element);
    },
    getArraySize: (objectReference: number): number => {
      const value = objectAt(objectReference);
      if (!Array.isArray(value)) throw new ConnectDataError('Wasm module requested the size of a non-array value');
      return value.length;
    },
    getString: (objectReference: number): number => {
      const value = objectAt(objectReference);
      if (typeof value !== 'string') throw new ConnectDataError(`Wasm module expected a string, received ${valueType(value)}`);
      return writeCString(memory, malloc, value);
    },
    getSchemaName: (objectReference: number): number => {
      const value = objectAt(objectReference);
      if (!(value instanceof Schema) || value.name === undefined) {
        throw new ConnectDataError('Wasm module expected a named schema');
      }
      return writeCString(memory, malloc, value.name);
    },
    getSchemaType: (objectReference: number): number => {
      const value = objectAt(objectReference);
      if (!(value instanceof Schema)) throw new ConnectDataError('Wasm module expected a schema');
      return writeCString(memory, malloc, value.type);
    },
    getBool: (objectReference: number): number => {
      const value = objectAt(objectReference);
      if (typeof value !== 'boolean') throw new ConnectDataError(`Wasm module expected a boolean, received ${valueType(value)}`);
      return value ? 1 : 0;
    },
    getBytes: (objectReference: number): number => {
      const value = objectAt(objectReference);
      if (!(value instanceof Uint8Array)) throw new ConnectDataError(`Wasm module expected bytes, received ${valueType(value)}`);
      return writeCString(memory, malloc, decoder.decode(value));
    },
    getFloat32: (objectReference: number): number => numericValue(objectAt(objectReference), 'float32'),
    getFloat64: (objectReference: number): number => numericValue(objectAt(objectReference), 'float64'),
    getInt8: (objectReference: number): number => integerValue(objectAt(objectReference), -128, 127, 'int8'),
    getInt16: (objectReference: number): number => integerValue(objectAt(objectReference), -32_768, 32_767, 'int16'),
    getInt32: (objectReference: number): number => integerValue(objectAt(objectReference), -2_147_483_648, 2_147_483_647, 'int32'),
    getInt64: (objectReference: number): bigint => {
      const value = objectAt(objectReference);
      if (typeof value === 'bigint') return value;
      if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
      throw new ConnectDataError(`Wasm module expected an int64, received ${valueType(value)}`);
    },
    isNull: (objectReference: number): number => objectAt(objectReference) === null ? 1 : 0,
    setBool: (pointer: number): number => {
      let value: boolean;
      try {
        value = readByte(memory, pointer) === 1;
      } finally {
        free(pointer);
      }
      return register(value);
    },
    setString: (pointer: number): number => {
      let value: string;
      try {
        value = readCString(memory, pointer);
      } finally {
        free(pointer);
      }
      return register(value);
    },
    setNull: (): number => register(null),
  };

  try {
    instance = new WebAssembly.Instance(wasmModule, { env: imports });
  } catch (error) {
    throw new ConnectDataError(`Could not initialize Wasm module ${expression}: ${errorMessage(error)}`, { cause: error });
  }
  exportedFunction('malloc');
  exportedFunction('free');
  exportedFunction('process');

  return Object.freeze({
    evaluate(bindings: ScriptBindings): unknown {
      objects.length = 0;
      const rootReference = register(bindings);
      try {
        const result = exportedFunction('process')(rootReference);
        if (typeof result !== 'number' || !Number.isSafeInteger(result)) {
          throw new ConnectDataError('Wasm process export returned an invalid object reference');
        }
        return objectAt(result);
      } catch (error) {
        if (error instanceof ConnectDataError) throw error;
        throw new ConnectDataError(`Could not evaluate Wasm module ${expression}: ${errorMessage(error)}`, { cause: error });
      } finally {
        objects.length = 0;
      }
    },
  });
}

function loadModule(expression: string): WebAssembly.Module {
  let url: URL;
  try {
    url = new URL(expression);
  } catch (error) {
    throw new ConnectDataError(`Wasm expression must be a file URI: ${expression}`, { cause: error });
  }
  if (url.protocol !== 'file:') throw new ConnectDataError(`Wasm expression must be a file URI: ${expression}`);

  let bytes: Buffer;
  try {
    bytes = readFileSync(fileURLToPath(url));
  } catch (error) {
    throw new ConnectDataError(`Could not read Wasm module ${expression}: ${errorMessage(error)}`, { cause: error });
  }
  try {
    const wasmBytes = new Uint8Array(new ArrayBuffer(bytes.byteLength));
    wasmBytes.set(bytes);
    return new WebAssembly.Module(wasmBytes);
  } catch (error) {
    throw new ConnectDataError(`Could not compile Wasm module ${expression}: ${errorMessage(error)}`, { cause: error });
  }
}

function resolveField(value: unknown, field: string): unknown {
  if (value === null || value === undefined) {
    throw new ConnectDataError(`Wasm module accessed field ${field} on null`);
  }
  if (value instanceof Schema) {
    const schemaField = value.field(field);
    if (schemaField === undefined) throw new ConnectDataError(`Schema has no field ${field}`);
    return schemaField.schema;
  }
  if (value instanceof Struct) return value.get(field);
  if (value instanceof Map) return value.get(field) ?? null;
  if (typeof value === 'object' && Object.hasOwn(value, field)) {
    return (value as Record<string, unknown>)[field] ?? null;
  }
  return null;
}

function writeCString(memory: WebAssembly.Memory, malloc: (size: number) => number, value: string): number {
  const bytes = encoder.encode(value);
  const pointer = malloc(bytes.length + 1);
  const view = new Uint8Array(memory.buffer);
  if (pointer + bytes.length >= view.length) throw new ConnectDataError('Wasm module allocated a string outside its memory');
  view.set(bytes, pointer);
  view[pointer + bytes.length] = 0;
  return pointer;
}

function readCString(memory: WebAssembly.Memory, pointer: number): string {
  const view = new Uint8Array(memory.buffer);
  validatePointer(pointer, view.length);
  let end = pointer;
  while (end < view.length && view[end] !== 0) end += 1;
  if (end === view.length) throw new ConnectDataError('Wasm string is missing its null terminator');
  return decoder.decode(view.subarray(pointer, end));
}

function readByte(memory: WebAssembly.Memory, pointer: number): number {
  const view = new Uint8Array(memory.buffer);
  validatePointer(pointer, view.length);
  return view[pointer]!;
}

function validatePointer(pointer: number, memoryLength: number): void {
  if (!Number.isSafeInteger(pointer) || pointer < 0 || pointer >= memoryLength) {
    throw new ConnectDataError(`Wasm module used invalid memory pointer ${pointer}`);
  }
}

function numericValue(value: unknown, type: 'float32' | 'float64'): number {
  if (typeof value !== 'number') throw new ConnectDataError(`Wasm module expected a ${type}, received ${valueType(value)}`);
  return value;
}

function integerValue(value: unknown, minimum: number, maximum: number, type: string): number {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < minimum || value > maximum) {
    throw new ConnectDataError(`Wasm module expected an in-range ${type}, received ${valueType(value)}`);
  }
  return value;
}

function valueType(value: unknown): string {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'array';
  return typeof value;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
