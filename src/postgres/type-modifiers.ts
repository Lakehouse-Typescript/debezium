export function temporalPrecision(typeModifier: number): number {
  return typeModifier < 0 ? 6 : Math.max(0, Math.min(6, typeModifier));
}
