import { resolvePostgresDomain, type PostgresColumnDetails } from './record-schema-metadata.js';
import { createPostgresTextParser, type PostgresTypeMappings } from './pgoutput.js';
import type { NormalizedPostgresConnectorOptions } from './config.js';

const NUMERIC_TYPES = new Set([20, 21, 23, 700, 701, 1700]);
const TEXT_TYPES = new Set([25, 1042, 1043]);

/** Text that stands in for a default PostgreSQL computes on insert, such as now() or nextval(). */
const COMPUTED_DEFAULTS = new Map<number, string>([
  [16, 'f'],
  [20, '0'],
  [21, '0'],
  [23, '0'],
  [700, '0'],
  [701, '0'],
  [1700, '0'],
  [25, ''],
  [1042, ''],
  [1043, ''],
  [1082, '1970-01-01'],
  [1083, '00:00:00'],
  [1114, '1970-01-01 00:00:00'],
  [1184, '1970-01-01 00:00:00+00'],
  [1266, '00:00:00+00'],
  [2950, '00000000-0000-0000-0000-000000000000'],
]);

/** Types whose literal defaults are published in the schema. Debezium omits the others as well. */
const LITERAL_TYPES = new Set([...COMPUTED_DEFAULTS.keys(), 114, 1186, 1560, 1562, 3802]);

/** Turns a column's catalog default into the value to publish as the schema default. */
export function postgresColumnDefault(
  expression: string | null,
  nativeType: number,
  nativeTypeModifier: number,
  mappings: PostgresTypeMappings,
  options: NormalizedPostgresConnectorOptions,
): Pick<PostgresColumnDetails, 'hasDefaultValue' | 'defaultValue'> {
  if (expression === null) return { hasDefaultValue: false };
  const { type, modifier } = resolvePostgresDomain(nativeType, nativeTypeModifier, mappings);
  const isEnum = mappings.enumTypeOids?.has(type) === true;
  // A decimal without a declared scale is published as a struct, which cannot carry a default.
  if ((!isEnum && !LITERAL_TYPES.has(type)) || (type === 1700 && modifier < 4 && options.decimalHandlingMode === 'precise')) {
    return { hasDefaultValue: false };
  }
  const literal = postgresLiteral(expression);
  if (literal === null) return { hasDefaultValue: false };
  if (literal !== undefined && isEnum) return { hasDefaultValue: true, defaultValue: literal };
  const text = literal ?? COMPUTED_DEFAULTS.get(type);
  if (text === undefined || (NUMERIC_TYPES.has(type) && !/^[+-]?(?:\d|\.\d)/u.test(text))) {
    return { hasDefaultValue: false };
  }
  return {
    hasDefaultValue: true,
    defaultValue: TEXT_TYPES.has(type) ? text : createPostgresTextParser(type, modifier, mappings, options)(text),
  };
}

/**
 * Reads the literal out of an expression printed by pg_get_expr.
 * Returns null for NULL and undefined when PostgreSQL has to compute the value.
 */
export function postgresLiteral(expression: string): string | null | undefined {
  let source = expression.trim();
  while (true) {
    const inner = /^\((.*)\)$/su.exec(source)?.[1];
    if (inner !== undefined && isBalanced(inner)) {
      source = inner.trim();
      continue;
    }
    // pg_get_expr prints casts as `value::type`, where the type may be quoted, qualified or have a modifier.
    const cast = /^(.*)::(?:"(?:[^"]|"")+"|[a-z_][\w$]*)(?:\.(?:"(?:[^"]|"")+"|[a-z_][\w$]*))?(?: [a-z ]+)?(?:\([\d, ]+\))?(?: with(?:out)? time zone)?(?:\[\])*$/isu
      .exec(source)?.[1];
    if (cast === undefined || !isBalanced(cast)) break;
    source = cast.trim();
  }
  if (/^null$/iu.test(source)) return null;
  if (/^true$/iu.test(source)) return 't';
  if (/^false$/iu.test(source)) return 'f';
  if (/^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/iu.test(source)) return source;
  const quoted = /^(E|B)?'((?:[^']|'')*)'$/su.exec(source);
  if (quoted === null) return undefined;
  const text = quoted[2]!.replaceAll("''", "'");
  return quoted[1] === 'E' ? text.replaceAll('\\\\', '\\') : text;
}

/** Whether every parenthesis and quote opened in the text is also closed in it. */
function isBalanced(source: string): boolean {
  let depth = 0;
  let quote: string | null = null;
  for (const character of source) {
    if (quote !== null) {
      if (character === quote) quote = null;
    } else if (character === "'" || character === '"') {
      quote = character;
    } else if (character === '(') {
      depth++;
    } else if (character === ')' && --depth < 0) {
      return false;
    }
  }
  return depth === 0 && quote === null;
}
