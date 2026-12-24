import { ConnectDataError } from '../connect/data.js';
import type { ConnectRecord } from '../connect/record.js';
import type { Transformation } from '../connect/transforms.js';

export class RegexRouter<R extends ConnectRecord<R>> implements Transformation<R> {
  private pattern: RegExp | null = null;
  private replacement = '';

  constructor(config: Readonly<Record<string, unknown>> = {}) {
    this.configure(config);
  }

  configure(config: Readonly<Record<string, unknown>>): void {
    const pattern = config['regex'];
    const replacement = config['replacement'];
    if (typeof pattern !== 'string') throw new ConnectDataError('regex must be a string');
    if (typeof replacement !== 'string') throw new ConnectDataError('replacement must be a string');
    try {
      this.pattern = compileJavaFullMatch(pattern);
    } catch (error) {
      throw new ConnectDataError(`regex is invalid: ${pattern}`, { cause: error });
    }
    this.replacement = replacement;
  }

  apply(record: R): R {
    if (record.topic === null) throw new ConnectDataError('RegexRouter requires a record topic');
    const pattern = this.pattern;
    if (pattern === null) throw new ConnectDataError('RegexRouter has not been configured');
    const match = pattern.exec(record.topic);
    if (match === null) return record;
    const topic = applyJavaRegexReplacement(match, this.replacement);
    return record.newRecord(
      topic,
      record.kafkaPartition,
      record.keySchema,
      record.key,
      record.valueSchema,
      record.value,
      record.timestamp,
      record.headers,
    );
  }

  close(): void {}
}

/** Compiles a Java pattern so that it matches like Matcher.matches(), which tries every alternative against the whole input. */
export function compileJavaFullMatch(pattern: string): RegExp {
  const inlineFlags = /^\(\?([is]+)\)/.exec(pattern);
  const source = inlineFlags === null ? pattern : pattern.slice(inlineFlags[0].length);
  const flags = inlineFlags === null ? '' : [...new Set(inlineFlags[1])].join('');
  new RegExp(source, flags);
  return new RegExp(`^(?:${source})$`, flags);
}

export function applyJavaRegexReplacement(
  match: RegExpExecArray,
  replacement: string,
  transformerName = 'RegexRouter',
): string {
  let result = '';
  for (let index = 0; index < replacement.length; index++) {
    const character = replacement[index]!;
    if (character === '\\') {
      const escaped = replacement[index + 1];
      if (escaped === undefined) throw new ConnectDataError(`${transformerName} replacement ends with an escape character`);
      result += escaped;
      index++;
      continue;
    }
    if (character !== '$') {
      result += character;
      continue;
    }

    const next = replacement[index + 1];
    if (next === '{') {
      const end = replacement.indexOf('}', index + 2);
      if (end < 0) throw new ConnectDataError(`${transformerName} replacement contains an unterminated named group`);
      const name = replacement.slice(index + 2, end);
      if (name.length === 0) throw new ConnectDataError(`${transformerName} replacement contains an empty named group`);
      const groups = match.groups ?? {};
      if (!Object.hasOwn(groups, name)) throw new ConnectDataError(`${transformerName} replacement references unknown group ${name}`);
      result += groups[name] ?? '';
      index = end;
      continue;
    }

    if (next === undefined || !/\d/.test(next)) {
      throw new ConnectDataError(`${transformerName} replacement must escape literal dollar signs`);
    }
    let groupIndex = Number(next);
    if (groupIndex > match.length - 1) {
      throw new ConnectDataError(`${transformerName} replacement references unknown group ${groupIndex}`);
    }
    index++;
    while (index + 1 < replacement.length && /\d/.test(replacement[index + 1]!)) {
      const candidate = groupIndex * 10 + Number(replacement[index + 1]);
      if (candidate > match.length - 1) break;
      groupIndex = candidate;
      index++;
    }
    result += match[groupIndex] ?? '';
  }
  return result;
}
