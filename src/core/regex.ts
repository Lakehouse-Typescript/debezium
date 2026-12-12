export function compileWholeValueRegex(pattern: string): RegExp {
  return new RegExp(`^(?:${pattern})(?![\\s\\S])`);
}
