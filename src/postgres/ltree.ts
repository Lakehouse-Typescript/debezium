export function postgresLtreeBinaryValue(value: Buffer): string | null {
  if (value.length === 0 || value[0] !== 1) return null;
  return value.subarray(1).toString('utf8');
}
