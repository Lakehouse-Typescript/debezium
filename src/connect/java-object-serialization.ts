import { ConnectDataError } from '../connect/data.js';

const STREAM_MAGIC = 0xaced;
const STREAM_VERSION = 5;
const BASE_WIRE_HANDLE = 0x7e0000;
const TC_NULL = 0x70;
const TC_REFERENCE = 0x71;
const TC_CLASSDESC = 0x72;
const TC_OBJECT = 0x73;
const TC_STRING = 0x74;
const TC_ARRAY = 0x75;
const TC_CLASS = 0x76;
const TC_BLOCKDATA = 0x77;
const TC_ENDBLOCKDATA = 0x78;
const TC_RESET = 0x79;
const TC_BLOCKDATALONG = 0x7a;
const TC_EXCEPTION = 0x7b;
const TC_LONGSTRING = 0x7c;
const SC_WRITE_METHOD = 0x01;
const SC_SERIALIZABLE = 0x02;
const SC_EXTERNALIZABLE = 0x04;

interface JavaField {
  readonly name: string;
  readonly type: string;
  readonly className: string | null;
}

interface JavaClassDescriptor {
  readonly name: string;
  flags: number;
  fields: readonly JavaField[];
  superClass: JavaClassDescriptor | null;
}

interface JavaObject {
  readonly kind: 'object';
  readonly descriptor: JavaClassDescriptor;
  readonly fields: Map<string, unknown>;
}

interface JavaArray {
  readonly kind: 'array';
  readonly descriptor: JavaClassDescriptor;
  readonly values: readonly unknown[] | Buffer;
}

/** Reads Java's persisted key arrays so offsets resume across implementations. */
export function decodeJavaSerializedKeyArray(serialized: string): readonly unknown[] | null {
  const bytes = Buffer.from(serialized, 'hex');
  if (bytes.length === 0 || bytes.toString('hex') !== serialized.toLowerCase()) {
    throw new ConnectDataError('Java incremental snapshot key is not valid hexadecimal data');
  }
  const reader = new JavaObjectStreamReader(bytes);
  const value = reader.readRoot();
  if (value === null) return null;
  if (!isJavaArray(value) || !value.descriptor.name.startsWith('[L')) {
    throw new ConnectDataError('Java incremental snapshot key must contain an object array');
  }
  return Object.freeze((value.values as readonly unknown[]).map(decodeJavaValue));
}

function isJavaArray(value: unknown): value is JavaArray {
  return typeof value === 'object' && value !== null && 'kind' in value && value.kind === 'array';
}

class JavaObjectStreamReader {
  private offset = 0;
  private readonly handles: unknown[] = [];

  constructor(private readonly bytes: Buffer) {
    if (this.readUInt16() !== STREAM_MAGIC || this.readUInt16() !== STREAM_VERSION) {
      throw new ConnectDataError('Java incremental snapshot key has an invalid stream header');
    }
  }

  readRoot(): unknown {
    const value = this.readContent();
    if (this.offset !== this.bytes.length) {
      throw new ConnectDataError('Java incremental snapshot key contains trailing data');
    }
    return value;
  }

  private readContent(): unknown {
    const type = this.readUInt8();
    switch (type) {
      case TC_NULL:
        return null;
      case TC_REFERENCE:
        return this.readHandle();
      case TC_STRING:
        return this.addHandle(this.readModifiedUtf(this.readUInt16()));
      case TC_LONGSTRING: {
        const length = this.readBigUInt64();
        if (length > BigInt(Number.MAX_SAFE_INTEGER)) throw this.invalid('string length is too large');
        return this.addHandle(this.readModifiedUtf(Number(length)));
      }
      case TC_ARRAY:
        return this.readArray();
      case TC_OBJECT:
        return this.readObject();
      case TC_CLASS: {
        const descriptor = this.readClassDescriptor();
        if (descriptor === null) throw this.invalid('class descriptor is missing');
        return this.addHandle({ kind: 'class', descriptor });
      }
      case TC_RESET:
        this.handles.length = 0;
        return this.readContent();
      case TC_EXCEPTION:
        throw this.invalid('the Java stream records an exception');
      case TC_BLOCKDATA:
      case TC_BLOCKDATALONG:
      case TC_ENDBLOCKDATA:
        throw this.invalid('unexpected custom serialization data');
      default:
        throw this.invalid(`unsupported stream token 0x${type.toString(16)}`);
    }
  }

  private readClassDescriptor(): JavaClassDescriptor | null {
    const type = this.readUInt8();
    if (type === TC_NULL) return null;
    if (type === TC_REFERENCE) {
      const descriptor = this.readHandle();
      if (typeof descriptor !== 'object' || descriptor === null || !('name' in descriptor)) {
        throw this.invalid('class descriptor reference is invalid');
      }
      return descriptor as JavaClassDescriptor;
    }
    if (type !== TC_CLASSDESC) throw this.invalid(`unsupported class descriptor token 0x${type.toString(16)}`);

    const descriptor: JavaClassDescriptor = {
      name: this.readModifiedUtf(this.readUInt16()),
      flags: 0,
      fields: [],
      superClass: null,
    };
    this.readBigInt64();
    this.addHandle(descriptor);
    descriptor.flags = this.readUInt8();
    const fieldCount = this.readUInt16();
    const fields: JavaField[] = [];
    for (let index = 0; index < fieldCount; index++) {
      const fieldType = String.fromCharCode(this.readUInt8());
      const name = this.readModifiedUtf(this.readUInt16());
      let className: string | null = null;
      if (fieldType === 'L' || fieldType === '[') {
        const fieldClassName = this.readContent();
        if (typeof fieldClassName !== 'string') throw this.invalid(`field ${name} has an invalid class descriptor`);
        className = fieldClassName;
      }
      fields.push(Object.freeze({ name, type: fieldType, className }));
    }
    this.skipCustomData();
    descriptor.fields = Object.freeze(fields);
    descriptor.superClass = this.readClassDescriptor();
    return descriptor;
  }

  private readArray(): JavaArray {
    const descriptor = this.readClassDescriptor();
    if (descriptor === null) throw this.invalid('array class descriptor is missing');
    const length = this.readInt32();
    if (length < 0 || length > 10_000_000) throw this.invalid('array length is invalid');
    if (descriptor.name === '[B') {
      const array: JavaArray = { kind: 'array', descriptor, values: this.readBytes(length) };
      return this.addHandle(array);
    }
    const primitiveType = descriptor.name[1];
    if (primitiveType !== 'L' && primitiveType !== '[') {
      const values: unknown[] = [];
      const array: JavaArray = { kind: 'array', descriptor, values };
      this.addHandle(array);
      for (let index = 0; index < length; index++) values.push(this.readPrimitive(primitiveType!));
      return array;
    }
    const values: unknown[] = [];
    const array: JavaArray = { kind: 'array', descriptor, values };
    this.addHandle(array);
    for (let index = 0; index < length; index++) values.push(this.readContent());
    return array;
  }

  private readObject(): JavaObject {
    const descriptor = this.readClassDescriptor();
    if (descriptor === null) throw this.invalid('object class descriptor is missing');
    if ((descriptor.flags & SC_EXTERNALIZABLE) !== 0) throw this.invalid(`externalizable class ${descriptor.name} is unsupported`);
    const object: JavaObject = { kind: 'object', descriptor, fields: new Map() };
    this.addHandle(object);
    for (const current of this.classHierarchy(descriptor)) {
      if ((current.flags & SC_SERIALIZABLE) === 0) continue;
      for (const field of current.fields) object.fields.set(`${current.name}.${field.name}`, this.readField(field.type));
      if ((current.flags & SC_WRITE_METHOD) !== 0) this.skipCustomData();
    }
    return object;
  }

  private readField(type: string): unknown {
    if (type === 'L' || type === '[') return this.readContent();
    return this.readPrimitive(type);
  }

  private readPrimitive(type: string): unknown {
    switch (type) {
      case 'B': return this.readInt8();
      case 'C': return String.fromCharCode(this.readUInt16());
      case 'D': return this.readDouble();
      case 'F': return this.readFloat();
      case 'I': return this.readInt32();
      case 'J': return this.readBigInt64();
      case 'S': return this.readInt16();
      case 'Z': return this.readUInt8() !== 0;
      default: throw this.invalid(`unsupported primitive type ${type}`);
    }
  }

  private skipCustomData(): void {
    while (true) {
      const type = this.peekUInt8();
      if (type === TC_ENDBLOCKDATA) {
        this.readUInt8();
        return;
      }
      if (type === TC_BLOCKDATA) {
        this.readUInt8();
        this.readBytes(this.readUInt8());
        continue;
      }
      if (type === TC_BLOCKDATALONG) {
        this.readUInt8();
        const length = this.readInt32();
        if (length < 0) throw this.invalid('custom data block length is invalid');
        this.readBytes(length);
        continue;
      }
      this.readContent();
    }
  }

  private classHierarchy(descriptor: JavaClassDescriptor): readonly JavaClassDescriptor[] {
    const hierarchy: JavaClassDescriptor[] = [];
    let current: JavaClassDescriptor | null = descriptor;
    while (current !== null) {
      hierarchy.unshift(current);
      current = current.superClass;
    }
    return hierarchy;
  }

  private readHandle(): unknown {
    const handle = this.readInt32() - BASE_WIRE_HANDLE;
    if (handle < 0 || handle >= this.handles.length) throw this.invalid('object reference handle is invalid');
    return this.handles[handle];
  }

  private addHandle<T>(value: T): T {
    this.handles.push(value);
    return value;
  }

  private readModifiedUtf(length: number): string {
    const bytes = this.readBytes(length);
    const characters: number[] = [];
    for (let index = 0; index < bytes.length;) {
      const first = bytes[index++]!;
      if ((first & 0x80) === 0) {
        characters.push(first);
      } else if ((first & 0xe0) === 0xc0) {
        const second = bytes[index++];
        if (second === undefined || (second & 0xc0) !== 0x80) throw this.invalid('modified UTF-8 data is invalid');
        characters.push(((first & 0x1f) << 6) | (second & 0x3f));
      } else if ((first & 0xf0) === 0xe0) {
        const second = bytes[index++];
        const third = bytes[index++];
        if (second === undefined || third === undefined || (second & 0xc0) !== 0x80 || (third & 0xc0) !== 0x80) {
          throw this.invalid('modified UTF-8 data is invalid');
        }
        characters.push(((first & 0x0f) << 12) | ((second & 0x3f) << 6) | (third & 0x3f));
      } else {
        throw this.invalid('modified UTF-8 data is invalid');
      }
    }
    let result = '';
    for (let index = 0; index < characters.length; index += 8_192) {
      result += String.fromCharCode(...characters.slice(index, index + 8_192));
    }
    return result;
  }

  private peekUInt8(): number {
    this.ensureAvailable(1);
    return this.bytes[this.offset]!;
  }

  private readUInt8(): number {
    this.ensureAvailable(1);
    return this.bytes.readUInt8(this.offset++);
  }

  private readInt8(): number {
    this.ensureAvailable(1);
    return this.bytes.readInt8(this.offset++);
  }

  private readUInt16(): number {
    this.ensureAvailable(2);
    const value = this.bytes.readUInt16BE(this.offset);
    this.offset += 2;
    return value;
  }

  private readInt16(): number {
    this.ensureAvailable(2);
    const value = this.bytes.readInt16BE(this.offset);
    this.offset += 2;
    return value;
  }

  private readInt32(): number {
    this.ensureAvailable(4);
    const value = this.bytes.readInt32BE(this.offset);
    this.offset += 4;
    return value;
  }

  private readBigInt64(): bigint {
    this.ensureAvailable(8);
    const value = this.bytes.readBigInt64BE(this.offset);
    this.offset += 8;
    return value;
  }

  private readBigUInt64(): bigint {
    this.ensureAvailable(8);
    const value = this.bytes.readBigUInt64BE(this.offset);
    this.offset += 8;
    return value;
  }

  private readFloat(): number {
    this.ensureAvailable(4);
    const value = this.bytes.readFloatBE(this.offset);
    this.offset += 4;
    return value;
  }

  private readDouble(): number {
    this.ensureAvailable(8);
    const value = this.bytes.readDoubleBE(this.offset);
    this.offset += 8;
    return value;
  }

  private readBytes(length: number): Buffer {
    if (!Number.isSafeInteger(length) || length < 0) throw this.invalid('byte length is invalid');
    this.ensureAvailable(length);
    const value = this.bytes.subarray(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  private ensureAvailable(length: number): void {
    if (this.offset + length > this.bytes.length) throw this.invalid('stream ended unexpectedly');
  }

  private invalid(reason: string): ConnectDataError {
    return new ConnectDataError(`Java incremental snapshot key ${reason}`);
  }
}

function decodeJavaValue(value: unknown): unknown {
  if (typeof value !== 'object' || value === null) return value;
  if ('kind' in value && value.kind === 'array') {
    const array = value as JavaArray;
    if (array.descriptor.name === '[B') return Buffer.from(array.values as Buffer);
    return Object.freeze((array.values as readonly unknown[]).map(decodeJavaValue));
  }
  if (!('kind' in value) || value.kind !== 'object') {
    throw new ConnectDataError('Java incremental snapshot key contains an unsupported value');
  }
  const object = value as JavaObject;
  const name = object.descriptor.name;
  const field = (className: string, fieldName: string): unknown => object.fields.get(`${className}.${fieldName}`);
  switch (name) {
    case 'java.lang.Boolean': return field(name, 'value');
    case 'java.lang.Byte':
    case 'java.lang.Short':
    case 'java.lang.Integer':
      return field(name, 'value');
    case 'java.lang.Long':
      return field(name, 'value');
    case 'java.lang.Float':
    case 'java.lang.Double':
      return field(name, 'value');
    case 'java.lang.Character':
      return field(name, 'value');
    case 'java.math.BigInteger':
      return decodeBigInteger(object);
    case 'java.math.BigDecimal': {
      const integer = field(name, 'intVal');
      const scale = field(name, 'scale');
      if (typeof integer !== 'object' || integer === null || typeof scale !== 'number') {
        throw new ConnectDataError('Java BigDecimal snapshot key is invalid');
      }
      return decimalString(decodeBigInteger(integer as JavaObject), scale);
    }
    case 'java.util.Date':
    case 'java.sql.Date':
    case 'java.sql.Time':
    case 'java.sql.Timestamp': {
      const milliseconds = object.fields.get('java.util.Date.fastTime');
      if (typeof milliseconds !== 'bigint') throw new ConnectDataError(`Java ${name} snapshot key is invalid`);
      return new Date(Number(milliseconds));
    }
    case 'java.util.UUID': {
      const high = field(name, 'mostSigBits');
      const low = field(name, 'leastSigBits');
      if (typeof high !== 'bigint' || typeof low !== 'bigint') {
        throw new ConnectDataError('Java UUID snapshot key is invalid');
      }
      return formatUuid(high, low);
    }
    default:
      throw new ConnectDataError(`Java incremental snapshot key type '${name}' is unsupported`);
  }
}

function decodeBigInteger(object: JavaObject): bigint {
  const signum = object.fields.get('java.math.BigInteger.signum');
  const magnitude = object.fields.get('java.math.BigInteger.mag');
  if (typeof signum !== 'number' || typeof magnitude !== 'object' || magnitude === null ||
    !('kind' in magnitude) || magnitude.kind !== 'array') {
    throw new ConnectDataError('Java BigInteger snapshot key is invalid');
  }
  const words = (magnitude as JavaArray).values;
  if (!Array.isArray(words)) throw new ConnectDataError('Java BigInteger snapshot key is invalid');
  let value = 0n;
  for (const word of words) value = (value << 32n) | BigInt(Number(word) >>> 0);
  return BigInt(signum) * value;
}

function decimalString(unscaled: bigint, scale: number): string {
  const negative = unscaled < 0n;
  const digits = (negative ? -unscaled : unscaled).toString();
  if (scale <= 0) return `${negative ? '-' : ''}${digits}${'0'.repeat(-scale)}`;
  if (digits.length <= scale) {
    return `${negative ? '-' : ''}0.${'0'.repeat(scale - digits.length)}${digits}`;
  }
  return `${negative ? '-' : ''}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

function formatUuid(high: bigint, low: bigint): string {
  const hex = `${toUnsignedHex(high, 16)}${toUnsignedHex(low, 16)}`;
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function toUnsignedHex(value: bigint, width: number): string {
  return BigInt.asUintN(64, value).toString(16).padStart(width, '0');
}
