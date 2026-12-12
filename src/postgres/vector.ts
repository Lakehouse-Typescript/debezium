export type PgVectorKind = 'vector' | 'halfvec' | 'sparsevec';

const DECIMAL_PATTERN = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/;

export function postgresPgvectorTextValue(kind: PgVectorKind, value: string): unknown | null {
  if (kind === 'sparsevec') return sparseVectorTextValue(value);

  const match = /^\[([\s\S]*)\]$/.exec(value.trim());
  const body = match?.[1]?.trim();
  if (body === undefined || body.length === 0) return null;

  const elements = body.split(',').map(parseFiniteNumber);
  return elements.some((element) => element === null) ? null : elements;
}

export function postgresPgvectorBinaryValue(kind: PgVectorKind, value: Buffer): unknown | null {
  if (kind === 'sparsevec') return sparseVectorBinaryValue(value);

  if (value.length < 4) return null;
  const dimensions = value.readInt16BE(0);
  const unused = value.readInt16BE(2);
  const elementBytes = kind === 'vector' ? 4 : 2;
  if (dimensions < 1 || unused !== 0 || value.length !== 4 + dimensions * elementBytes) return null;

  const elements: number[] = [];
  for (let index = 0; index < dimensions; index++) {
    const offset = 4 + index * elementBytes;
    const element = kind === 'vector'
      ? value.readFloatBE(offset)
      : halfToNumber(value.readUInt16BE(offset));
    if (!Number.isFinite(element)) return null;
    elements.push(element);
  }
  return elements;
}

function sparseVectorTextValue(value: string): unknown | null {
  const match = /^\{([^}]*)\}\s*\/\s*(\d+)$/.exec(value.trim());
  const body = match?.[1];
  const dimensions = Number(match?.[2]);
  if (body === undefined || !Number.isSafeInteger(dimensions) || dimensions < 1) return null;

  const vector = Object.create(null) as Record<string, number>;
  const entries = body.trim();
  if (entries.length > 0) {
    const seen = new Set<number>();
    for (const entry of entries.split(',')) {
      const item = /^\s*(\d+)\s*:\s*(.*?)\s*$/.exec(entry);
      const index = Number(item?.[1]);
      const elementText = item?.[2];
      const element = elementText === undefined ? null : parseFiniteNumber(elementText);
      if (
        !Number.isSafeInteger(index) || index < 1 || index > dimensions ||
        element === null || element === 0 || seen.has(index)
      ) return null;
      seen.add(index);
      vector[index] = element;
    }
    if (seen.size > dimensions) return null;
  }

  return { dimensions, vector };
}

function sparseVectorBinaryValue(value: Buffer): unknown | null {
  if (value.length < 12) return null;
  const dimensions = value.readInt32BE(0);
  const elementCount = value.readInt32BE(4);
  const unused = value.readInt32BE(8);
  if (
    dimensions < 1 || elementCount < 0 || elementCount > dimensions || unused !== 0 ||
    value.length !== 12 + elementCount * 8
  ) return null;

  const indices: number[] = [];
  let previousIndex = -1;
  let offset = 12;
  for (let index = 0; index < elementCount; index++) {
    const itemIndex = value.readInt32BE(offset);
    offset += 4;
    if (itemIndex < 0 || itemIndex >= dimensions || itemIndex <= previousIndex) return null;
    previousIndex = itemIndex;
    indices.push(itemIndex);
  }

  const vector = Object.create(null) as Record<string, number>;
  for (const index of indices) {
    const element = value.readFloatBE(offset);
    offset += 4;
    if (!Number.isFinite(element) || element === 0) return null;
    vector[index + 1] = element;
  }

  return { dimensions, vector };
}

function parseFiniteNumber(value: string): number | null {
  const normalized = value.trim();
  if (!DECIMAL_PATTERN.test(normalized)) return null;
  const parsed = Number(normalized);
  return Number.isFinite(parsed) ? parsed : null;
}

function halfToNumber(value: number): number {
  const sign = (value & 0x8000) === 0 ? 1 : -1;
  const exponent = (value >> 10) & 0x1f;
  const fraction = value & 0x03ff;
  if (exponent === 0) return sign * 2 ** -14 * (fraction / 1024);
  if (exponent === 0x1f) return fraction === 0 ? sign * Infinity : Number.NaN;
  return sign * 2 ** (exponent - 15) * (1 + fraction / 1024);
}
