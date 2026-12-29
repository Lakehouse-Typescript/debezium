// Some connectors must supply a schema-compatible value for a column the source
// omitted. Keep that distinction on the image without changing its wire values.
const unavailable = new WeakMap<object, Set<string>>();

export function markUnavailableColumn(row: object, name: string): void {
  let columns = unavailable.get(row);
  if (!columns) {
    columns = new Set();
    unavailable.set(row, columns);
  }
  columns.add(name);
}

export function isUnavailableColumn(row: object, name: string): boolean {
  return unavailable.get(row)?.has(name) ?? false;
}
