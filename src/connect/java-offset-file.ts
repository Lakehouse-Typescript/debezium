import { ConnectDataError } from './data.js';

const STREAM_MAGIC = 0xaced;
const STREAM_VERSION = 5;
const BASE_WIRE_HANDLE = 0x7e0000;
const TC_NULL = 0x70;
const TC_REFERENCE = 0x71;
const TC_CLASSDESC = 0x72;
const TC_OBJECT = 0x73;
const TC_STRING = 0x74;
const TC_ARRAY = 0x75;
const TC_BLOCKDATA = 0x77;
const TC_ENDBLOCKDATA = 0x78;
const TC_RESET = 0x79;
const TC_BLOCKDATALONG = 0x7a;
const SC_WRITE_METHOD = 0x01;
const SC_SERIALIZABLE = 0x02;
const HASH_MAP_SERIAL_VERSION_UID = 362498820763181265n;
const BYTE_ARRAY_SERIAL_VERSION_UID = -5984413125824719648n;
const MAX_ENTRY_COUNT = 10_000_000;

export interface JavaSerializedByteMapEntry {
  readonly key: Buffer | null;
  readonly value: Buffer | null;
}

interface JavaField {
  readonly name: string;
  readonly type: string;
}

interface JavaClassDescriptor {
  readonly name: string;
  readonly flags: number;
  readonly fields: readonly JavaField[];
  readonly superClass: JavaClassDescriptor | null;
}

interface JavaByteArray {
  readonly kind: 'byte-array';
  readonly descriptor: JavaClassDescriptor;
  readonly value: Buffer;
}

/** Reads the byte-array map written by Kafka Connect's FileOffsetBackingStore. */
export function decodeJavaSerializedByteMap(serialized: Uint8Array): readonly JavaSerializedByteMapEntry[] {
  return new JavaByteMapReader(Buffer.from(serialized)).readRoot();
}

/** Writes the HashMap<byte[], byte[]> shape used by Kafka Connect's file offset store. */
export function encodeJavaSerializedByteMap(entries: readonly JavaSerializedByteMapEntry[]): Buffer {
  if (entries.length > MAX_ENTRY_COUNT) throw new ConnectDataError('Java offset map contains too many entries');
  const chunks: Buffer[] = [];
  let nextHandle = BASE_WIRE_HANDLE;
  const write = (...values: number[]): void => { chunks.push(Buffer.from(values)); };
  const writeUInt16 = (value: number): void => {
    const buffer = Buffer.allocUnsafe(2);
    buffer.writeUInt16BE(value);
    chunks.push(buffer);
  };
  const writeInt32 = (value: number): void => {
    const buffer = Buffer.allocUnsafe(4);
    buffer.writeInt32BE(value);
    chunks.push(buffer);
  };
  const writeBigInt64 = (value: bigint): void => {
    const buffer = Buffer.allocUnsafe(8);
    buffer.writeBigInt64BE(value);
    chunks.push(buffer);
  };
  const writeUtf = (value: string): void => {
    const buffer = Buffer.from(value, 'utf8');
    if (buffer.length > 0xffff) throw new ConnectDataError('Java serialization class name is too long');
    writeUInt16(buffer.length);
    chunks.push(buffer);
  };

  write(0xac, 0xed, 0x00, STREAM_VERSION, TC_OBJECT, TC_CLASSDESC);
  writeUtf('java.util.HashMap');
  writeBigInt64(HASH_MAP_SERIAL_VERSION_UID);
  nextHandle++;
  write(0x03);
  writeUInt16(2);
  write(0x46);
  writeUtf('loadFactor');
  write(0x49);
  writeUtf('threshold');
  write(TC_ENDBLOCKDATA, TC_NULL);
  nextHandle++;

  const capacity = tableCapacity(entries.length);
  const threshold = entries.length === 0 ? 0 : Math.floor(capacity * 0.75);
  const loadFactor = Buffer.allocUnsafe(4);
  loadFactor.writeFloatBE(0.75);
  chunks.push(loadFactor);
  writeInt32(threshold);
  write(TC_BLOCKDATA, 8);
  writeInt32(capacity);
  writeInt32(entries.length);

  let byteArrayDescriptorHandle: number | undefined;
  for (const entry of entries) {
    writeByteArray(entry.key);
    writeByteArray(entry.value);
  }
  write(TC_ENDBLOCKDATA);
  return Buffer.concat(chunks);

  function writeByteArray(value: Buffer | null): void {
    if (value === null) {
      write(TC_NULL);
      return;
    }
    if (value.length > 0x7fffffff) throw new ConnectDataError('Java offset value is too large');
    write(TC_ARRAY);
    if (byteArrayDescriptorHandle === undefined) {
      write(TC_CLASSDESC);
      writeUtf('[B');
      writeBigInt64(BYTE_ARRAY_SERIAL_VERSION_UID);
      byteArrayDescriptorHandle = nextHandle++;
      write(SC_SERIALIZABLE);
      writeUInt16(0);
      write(TC_ENDBLOCKDATA, TC_NULL);
      nextHandle++;
    } else {
      write(TC_REFERENCE);
      writeInt32(byteArrayDescriptorHandle);
    }
    writeInt32(value.length);
    chunks.push(value);
    nextHandle++;
  }
}

class JavaByteMapReader {
  private offset = 0;
  private readonly handles: unknown[] = [];

  constructor(private readonly bytes: Buffer) {
    if (this.readUInt16() !== STREAM_MAGIC || this.readUInt16() !== STREAM_VERSION) {
      throw new ConnectDataError('Kafka Connect offset file has an invalid Java serialization header');
    }
  }

  readRoot(): readonly JavaSerializedByteMapEntry[] {
    const token = this.readUInt8();
    if (token !== TC_OBJECT) throw this.invalid('root value must be a HashMap');
    const descriptor = this.readClassDescriptor();
    if (descriptor?.name !== 'java.util.HashMap') throw this.invalid('root value must be a HashMap');
    if ((descriptor.flags & (SC_SERIALIZABLE | SC_WRITE_METHOD)) !== (SC_SERIALIZABLE | SC_WRITE_METHOD)) {
      throw this.invalid('HashMap serialization flags are invalid');
    }
    if (descriptor.fields.length !== 2 || descriptor.fields[0]?.name !== 'loadFactor' ||
      descriptor.fields[0].type !== 'F' || descriptor.fields[1]?.name !== 'threshold' ||
      descriptor.fields[1].type !== 'I') {
      throw this.invalid('HashMap persistent fields are invalid');
    }

    const object: { readonly kind: 'hash-map' } = Object.freeze({ kind: 'hash-map' });
    this.addHandle(object);
    this.readFloat();
    this.readInt32();
    const block = this.readBlockData();
    if (block.length !== 8) throw this.invalid('HashMap metadata block is invalid');
    const capacity = block.readInt32BE(0);
    const count = block.readInt32BE(4);
    if (capacity < 0 || count < 0 || count > MAX_ENTRY_COUNT) throw this.invalid('HashMap entry count is invalid');

    const entries: JavaSerializedByteMapEntry[] = [];
    for (let index = 0; index < count; index++) {
      const key = this.readContent();
      const value = this.readContent();
      if (key !== null && !isJavaByteArray(key)) throw this.invalid('HashMap key is not a byte array');
      if (value !== null && !isJavaByteArray(value)) throw this.invalid('HashMap value is not a byte array');
      entries.push(Object.freeze({
        key: key === null ? null : Buffer.from(key.value),
        value: value === null ? null : Buffer.from(value.value),
      }));
    }
    if (this.readUInt8() !== TC_ENDBLOCKDATA) throw this.invalid('HashMap custom data terminator is missing');
    if (this.offset !== this.bytes.length) throw this.invalid('offset file contains trailing serialization data');
    return Object.freeze(entries);
  }

  private readClassDescriptor(): JavaClassDescriptor | null {
    const token = this.readUInt8();
    if (token === TC_NULL) return null;
    if (token === TC_REFERENCE) {
      const value = this.readHandle();
      if (!isJavaClassDescriptor(value)) throw this.invalid('class descriptor reference is invalid');
      return value;
    }
    if (token !== TC_CLASSDESC) throw this.invalid(`unsupported class descriptor token 0x${token.toString(16)}`);

    const name = this.readUtf();
    this.readBigInt64();
    const descriptor: {
      name: string;
      flags: number;
      fields: readonly JavaField[];
      superClass: JavaClassDescriptor | null;
    } = { name, flags: 0, fields: [], superClass: null };
    this.addHandle(descriptor);
    descriptor.flags = this.readUInt8();
    const fieldCount = this.readUInt16();
    const fields: JavaField[] = [];
    for (let index = 0; index < fieldCount; index++) {
      const type = String.fromCharCode(this.readUInt8());
      const fieldName = this.readUtf();
      if (type === 'L' || type === '[') this.readTypeString();
      fields.push(Object.freeze({ name: fieldName, type }));
    }
    descriptor.fields = Object.freeze(fields);
    this.skipClassAnnotations();
    descriptor.superClass = this.readClassDescriptor();
    return descriptor;
  }

  private readTypeString(): string | null {
    const token = this.readUInt8();
    if (token === TC_NULL) return null;
    if (token === TC_REFERENCE) {
      const value = this.readHandle();
      if (typeof value !== 'string') throw this.invalid('field type reference is invalid');
      return value;
    }
    if (token === TC_STRING) return this.addHandle(this.readUtf());
    throw this.invalid(`unsupported field type token 0x${token.toString(16)}`);
  }

  private skipClassAnnotations(): void {
    while (true) {
      const token = this.peekUInt8();
      if (token === TC_ENDBLOCKDATA) {
        this.readUInt8();
        return;
      }
      if (token === TC_BLOCKDATA || token === TC_BLOCKDATALONG) {
        this.readBlockData();
        continue;
      }
      throw this.invalid('custom class descriptor annotations are unsupported');
    }
  }

  private readContent(): JavaByteArray | null {
    const token = this.readUInt8();
    if (token === TC_NULL) return null;
    if (token === TC_REFERENCE) {
      const value = this.readHandle();
      if (value === null || isJavaByteArray(value)) return value;
      throw this.invalid('object reference is not a byte array');
    }
    if (token === TC_RESET) {
      this.handles.length = 0;
      return this.readContent();
    }
    if (token !== TC_ARRAY) throw this.invalid(`unsupported object token 0x${token.toString(16)}`);
    const descriptor = this.readClassDescriptor();
    if (descriptor?.name !== '[B') throw this.invalid('array value is not a byte array');
    const length = this.readInt32();
    if (length < 0 || length > this.bytes.length - this.offset) throw this.invalid('byte array length is invalid');
    const value = Buffer.from(this.readBytes(length));
    return this.addHandle({ kind: 'byte-array', descriptor, value });
  }

  private readBlockData(): Buffer {
    const token = this.readUInt8();
    let length: number;
    if (token === TC_BLOCKDATA) length = this.readUInt8();
    else if (token === TC_BLOCKDATALONG) length = this.readInt32();
    else throw this.invalid(`unsupported block data token 0x${token.toString(16)}`);
    if (length < 0) throw this.invalid('block data length is invalid');
    return this.readBytes(length);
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

  private readUtf(): string {
    const length = this.readUInt16();
    const value = this.readBytes(length).toString('utf8');
    if (value.includes('\uFFFD')) throw this.invalid('class descriptor text is invalid');
    return value;
  }

  private readUInt8(): number {
    this.ensureAvailable(1);
    return this.bytes.readUInt8(this.offset++);
  }

  private peekUInt8(): number {
    this.ensureAvailable(1);
    return this.bytes.readUInt8(this.offset);
  }

  private readUInt16(): number {
    this.ensureAvailable(2);
    const value = this.bytes.readUInt16BE(this.offset);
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

  private readFloat(): number {
    this.ensureAvailable(4);
    const value = this.bytes.readFloatBE(this.offset);
    this.offset += 4;
    return value;
  }

  private readBytes(length: number): Buffer {
    this.ensureAvailable(length);
    const value = this.bytes.subarray(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  private ensureAvailable(length: number): void {
    if (length < 0 || this.offset + length > this.bytes.length) throw this.invalid('serialized data is truncated');
  }

  private invalid(message: string): ConnectDataError {
    return new ConnectDataError(`Kafka Connect offset file has invalid Java serialization: ${message}`);
  }
}

function isJavaByteArray(value: unknown): value is JavaByteArray {
  return typeof value === 'object' && value !== null && 'kind' in value && value.kind === 'byte-array';
}

function isJavaClassDescriptor(value: unknown): value is JavaClassDescriptor {
  return typeof value === 'object' && value !== null && 'name' in value &&
    'flags' in value && 'fields' in value && 'superClass' in value;
}

function tableCapacity(size: number): number {
  let capacity = 16;
  while (capacity * 0.75 < size) {
    if (capacity >= 1 << 30) throw new ConnectDataError('Java offset map exceeds the supported capacity');
    capacity *= 2;
  }
  return capacity;
}
