import { Buffer } from 'node:buffer';
import { SourceError } from '../core/errors.js';
import { formatOracleDateTime, parseOracleDateTime } from './temporal.js';

/** Marks a column whose value LogMiner could not reconstruct as SQL. */
export const UNSUPPORTED_REDO_VALUE: unique symbol = Symbol('unsupported Oracle redo value');

export type OracleRedoValue =
  | null
  | string
  | boolean
  | Uint8Array
  | Readonly<Record<string, bigint>>
  | typeof UNSUPPORTED_REDO_VALUE;

export interface OracleRedoStatement {
  /** Values assigned by the statement: the VALUES list of an insert or the SET clause of an update. */
  readonly assigned: ReadonlyMap<string, OracleRedoValue>;
  /** Values the row held before an update or delete, taken from the WHERE clause. */
  readonly matched: ReadonlyMap<string, OracleRedoValue>;
}

/** Parses the reconstructed DML that LogMiner returns in V$LOGMNR_CONTENTS.SQL_REDO. */
export function parseOracleRedoSql(sql: string): OracleRedoStatement {
  return new RedoSqlParser(sql).parse();
}

class RedoSqlParser {
  private position = 0;

  constructor(private readonly sql: string) {}

  parse(): OracleRedoStatement {
    const assigned = new Map<string, OracleRedoValue>();
    const matched = new Map<string, OracleRedoValue>();
    if (this.acceptWord('INSERT')) {
      this.expectWord('INTO');
      this.tableName();
      this.expect('(');
      const names: string[] = [];
      do names.push(this.identifier()); while (this.accept(','));
      this.expect(')');
      this.expectWord('VALUES');
      this.expect('(');
      const values: OracleRedoValue[] = [];
      do values.push(this.expression()); while (this.accept(','));
      this.expect(')');
      if (names.length !== values.length) this.fail(`lists ${names.length} columns but ${values.length} values`);
      names.forEach((name, index) => assigned.set(name, values[index]!));
    } else if (this.acceptWord('UPDATE')) {
      this.tableName();
      this.expectWord('SET');
      do {
        const name = this.identifier();
        this.expect('=');
        assigned.set(name, this.expression());
      } while (this.accept(','));
      this.whereClause(matched);
    } else if (this.acceptWord('DELETE')) {
      this.expectWord('FROM');
      this.tableName();
      this.whereClause(matched);
    } else {
      this.fail('is not an insert, update, or delete statement');
    }
    this.accept(';');
    this.skipWhitespace();
    if (this.position < this.sql.length) this.fail('has unexpected trailing text');
    return Object.freeze({ assigned, matched });
  }

  private whereClause(matched: Map<string, OracleRedoValue>): void {
    if (!this.acceptWord('WHERE')) return;
    do {
      const name = this.identifier();
      if (this.acceptWord('IS')) {
        this.expectWord('NULL');
        matched.set(name, null);
      } else {
        this.expect('=');
        matched.set(name, this.expression());
      }
    } while (this.acceptWord('AND'));
  }

  private tableName(): void {
    do this.identifier(); while (this.accept('.'));
  }

  private identifier(): string {
    this.skipWhitespace();
    if (this.sql[this.position] === '"') return this.quoted('"');
    const word = this.word();
    if (word === null) this.fail('is missing an identifier');
    return word.toUpperCase();
  }

  private expression(): OracleRedoValue {
    let value = this.operand();
    while (this.accept('||')) {
      const next = this.operand();
      if (value === UNSUPPORTED_REDO_VALUE || next === UNSUPPORTED_REDO_VALUE) value = UNSUPPORTED_REDO_VALUE;
      else if (value instanceof Uint8Array && next instanceof Uint8Array) value = Buffer.concat([value, next]);
      else if ((value === null || typeof value === 'string') && (next === null || typeof next === 'string')) {
        value = value === null ? next : value + (next ?? '');
      } else value = UNSUPPORTED_REDO_VALUE;
    }
    return value;
  }

  private operand(): OracleRedoValue {
    this.skipWhitespace();
    if (this.sql[this.position] === "'") return this.quoted("'");
    const number = /[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?[fFdD]?/y;
    number.lastIndex = this.position;
    const numeric = number.exec(this.sql);
    if (numeric !== null) {
      this.position = number.lastIndex;
      return numeric[0].replace(/[fFdD]$/, '');
    }
    const word = this.word();
    if (word === null) this.fail('is missing a value');
    const name = word.toUpperCase();
    if (name === 'NULL') return null;
    if (name === 'TRUE' || name === 'FALSE') return name === 'TRUE';
    if (name === 'N' && this.sql[this.position] === "'") return this.quoted("'");
    if (!this.accept('(')) {
      // LogMiner writes the bare words "Unsupported Type" for columns it cannot reconstruct.
      if (name === 'UNSUPPORTED') this.acceptWord('TYPE');
      return UNSUPPORTED_REDO_VALUE;
    }
    const args: OracleRedoValue[] = [];
    if (!this.accept(')')) {
      do args.push(this.expression()); while (this.accept(','));
      this.expect(')');
    }
    return this.call(name, args);
  }

  private call(name: string, args: readonly OracleRedoValue[]): OracleRedoValue {
    const [value, format] = args;
    if (value === null) return null;
    if (typeof value !== 'string') return UNSUPPORTED_REDO_VALUE;
    switch (name) {
      case 'HEXTORAW':
        if (!/^(?:[0-9a-f]{2})*$/i.test(value)) this.fail('contains an invalid HEXTORAW literal');
        return Buffer.from(value, 'hex');
      case 'UNISTR':
        return value.replace(/\\(?:\\|\+([0-9a-f]{6})|([0-9a-f]{4}))/gi, (_match, codePoint?: string, codeUnit?: string) =>
          codePoint !== undefined ? String.fromCodePoint(Number.parseInt(codePoint, 16))
            : codeUnit !== undefined ? String.fromCharCode(Number.parseInt(codeUnit, 16)) : '\\');
      case 'TO_DATE':
      case 'TO_TIMESTAMP':
      case 'TO_TIMESTAMP_TZ':
      case 'TO_TIMESTAMP_LTZ':
      case 'TO_TIMESTAMP_ITZ': {
        const parsed = parseOracleDateTime(value, typeof format === 'string' ? format : undefined);
        if (parsed === null) this.fail(`contains an unreadable ${name} literal '${value}'`);
        return formatOracleDateTime(parsed);
      }
      case 'TO_YMINTERVAL': {
        const match = /^\s*([+-]?)(\d+)-(\d+)\s*$/.exec(value);
        if (match === null) this.fail(`contains an unreadable TO_YMINTERVAL literal '${value}'`);
        const sign = match[1] === '-' ? -1n : 1n;
        return Object.freeze({ years: sign * BigInt(match[2]!), months: sign * BigInt(match[3]!) });
      }
      case 'TO_DSINTERVAL': {
        const match = /^\s*([+-]?)(\d+)\s+(\d+):(\d+):(\d+)(?:\.(\d{1,9}))?\s*$/.exec(value);
        if (match === null) this.fail(`contains an unreadable TO_DSINTERVAL literal '${value}'`);
        const sign = match[1] === '-' ? -1n : 1n;
        return Object.freeze({
          days: sign * BigInt(match[2]!),
          hours: sign * BigInt(match[3]!),
          minutes: sign * BigInt(match[4]!),
          seconds: sign * BigInt(match[5]!),
          fseconds: sign * BigInt((match[6] ?? '').padEnd(9, '0')),
        });
      }
      case 'CHR': return String.fromCodePoint(Number(value));
      case 'TO_NUMBER':
      case 'TO_BINARY_FLOAT':
      case 'TO_BINARY_DOUBLE':
      case 'TO_CHAR':
      case 'TO_NCHAR':
      case 'TO_CLOB':
      case 'TO_NCLOB': return value;
      default: return UNSUPPORTED_REDO_VALUE;
    }
  }

  private quoted(quote: '"' | "'"): string {
    let value = '';
    let start = this.position + 1;
    while (true) {
      const end = this.sql.indexOf(quote, start);
      if (end < 0) this.fail('contains an unterminated quoted value');
      value += this.sql.slice(start, end);
      if (this.sql[end + 1] !== quote) {
        this.position = end + 1;
        return value;
      }
      value += quote;
      start = end + 2;
    }
  }

  private word(): string | null {
    const pattern = /[A-Za-z_][\w$#.]*/y;
    this.skipWhitespace();
    pattern.lastIndex = this.position;
    const match = pattern.exec(this.sql);
    if (match === null) return null;
    this.position = pattern.lastIndex;
    return match[0];
  }

  private acceptWord(expected: string): boolean {
    const start = this.position;
    if (this.word()?.toUpperCase() === expected) return true;
    this.position = start;
    return false;
  }

  private expectWord(expected: string): void {
    if (!this.acceptWord(expected)) this.fail(`is missing ${expected}`);
  }

  private accept(symbol: string): boolean {
    this.skipWhitespace();
    if (!this.sql.startsWith(symbol, this.position)) return false;
    this.position += symbol.length;
    return true;
  }

  private expect(symbol: string): void {
    if (!this.accept(symbol)) this.fail(`is missing '${symbol}'`);
  }

  private skipWhitespace(): void {
    while (/\s/.test(this.sql[this.position] ?? '')) this.position++;
  }

  private fail(reason: string): never {
    throw new SourceError(`Oracle SQL_REDO ${reason} at character ${this.position}`);
  }
}
