import { ConnectDataError } from '../connect/data.js';

type Part = { readonly kind: 'literal'; readonly value: string } |
  { readonly kind: 'token'; readonly symbol: string; readonly count: number };
type TokenPart = Extract<Part, { readonly kind: 'token' }>;
type Zone = 'UTC' | 'local';

const SHORT_MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const LONG_MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
const SHORT_DAYS = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
const LONG_DAYS = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
const PATTERN_LETTERS = new Set('GyYMwWDdFEuaHkKhmsSzZX'.split(''));

/** Java SimpleDateFormat-compatible timestamp patterns for the Kafka Connect SMTs. */
export class JavaSimpleDateFormat {
  private readonly parts: readonly Part[];

  constructor(readonly pattern: string, private readonly zone: Zone) {
    if (typeof pattern !== 'string' || pattern.length === 0) {
      throw new ConnectDataError('Timestamp format must be a non-empty SimpleDateFormat pattern');
    }
    this.parts = tokenize(pattern);
  }

  format(date: Date): string {
    if (!(date instanceof Date) || !Number.isFinite(date.getTime())) {
      throw new ConnectDataError('Cannot format an invalid timestamp');
    }
    const parts = dateParts(date, this.zone);
    return this.parts.map((part) => part.kind === 'literal'
      ? part.value
      : formatToken(part.symbol, part.count, date, parts, this.zone)).join('');
  }

  parse(value: string): Date {
    if (typeof value !== 'string') throw new ConnectDataError('Timestamp string must be a string');
    const captures: TokenPart[] = [];
    let expression = '^';
    this.parts.forEach((part, index) => {
      if (part.kind === 'literal') {
        expression += escapeRegExp(part.value);
        return;
      }
      // Like Java, a number that touches the next number has exactly as many digits as pattern letters.
      const next = this.parts[index + 1];
      const adjacent = next?.kind === 'token' && isNumeric(part) && isNumeric(next);
      expression += `[ \\t]*${adjacent ? `(\\d{${part.count}})` : capturePattern(part.symbol, part.count)}`;
      captures.push(part);
    });
    const match = new RegExp(expression, 'i').exec(value);
    if (match === null) throw new ConnectDataError(`Timestamp ${value} does not match format ${this.pattern}`);

    const fields: ParsedFields = { year: 1970, month: 1, day: 1, hour: 0, minute: 0, second: 0, millisecond: 0 };
    let offsetMinutes: number | null = null;
    let weekOfYear: number | undefined;
    let weekOfMonth: number | undefined;
    let dayOfWeek: number | undefined;
    let dayOfYear: number | undefined;
    let pm = false;
    let hour12 = false;
    for (let i = 0; i < captures.length; i++) {
      const part = captures[i]!;
      const raw = match[i + 1]!;
      switch (part.symbol) {
        case 'G': break;
        case 'y':
        case 'Y': {
          let year = Number(raw);
          if (part.count <= 2 && raw.length === 2) {
            const currentYear = new Date().getUTCFullYear();
            const pivot = currentYear - 80;
            const century = Math.floor(pivot / 100) * 100;
            year = century + year;
            if (year < pivot) year += 100;
          }
          fields.year = year;
          break;
        }
        case 'M':
        case 'L':
          fields.month = part.count >= 3 ? parseMonth(raw) : Number(raw);
          break;
        case 'd': fields.day = Number(raw); break;
        case 'D': dayOfYear = Number(raw); break;
        case 'w': weekOfYear = Number(raw); break;
        case 'W': weekOfMonth = Number(raw); break;
        case 'F': fields.day = 1 + (Number(raw) - 1) * 7; break;
        case 'E': dayOfWeek = parseWeekday(raw); break;
        case 'u': dayOfWeek = Number(raw) % 7; break;
        case 'a': pm = raw.toLowerCase().startsWith('p'); hour12 = true; break;
        case 'H': fields.hour = Number(raw); break;
        case 'k': fields.hour = Number(raw) % 24; break;
        case 'K': fields.hour = Number(raw); hour12 = true; break;
        case 'h': fields.hour = Number(raw) % 12; hour12 = true; break;
        case 'm': fields.minute = Number(raw); break;
        case 's': fields.second = Number(raw); break;
        case 'S': fields.millisecond = Number(raw); break;
        case 'z':
        case 'Z':
        case 'X': offsetMinutes = parseOffset(raw);
          break;
      }
    }
    if (hour12 && pm) fields.hour += 12;

    let date: Date;
    if (dayOfYear !== undefined) {
      date = makeDate({ ...fields, month: 1, day: dayOfYear }, 'UTC');
    } else if (weekOfYear !== undefined) {
      const first = makeDate({ ...fields, month: 1, day: 1, hour: 0, minute: 0, second: 0, millisecond: 0 }, 'UTC');
      const firstDay = first.getUTCDay();
      const weekday = dayOfWeek ?? 0;
      const days = -firstDay + (weekOfYear - 1) * 7 + weekday;
      date = new Date(first.getTime() + days * 86_400_000);
      date.setUTCHours(fields.hour, fields.minute, fields.second, fields.millisecond);
    } else if (weekOfMonth !== undefined) {
      const first = makeDate({ ...fields, day: 1, hour: 0, minute: 0, second: 0, millisecond: 0 }, 'UTC');
      const weekday = dayOfWeek ?? 0;
      const days = -first.getUTCDay() + (weekOfMonth - 1) * 7 + weekday;
      date = new Date(first.getTime() + days * 86_400_000);
      date.setUTCHours(fields.hour, fields.minute, fields.second, fields.millisecond);
    } else {
      date = makeDate(fields, 'UTC');
    }
    if (offsetMinutes !== null) date = new Date(date.getTime() - offsetMinutes * 60_000);
    if (!Number.isFinite(date.getTime())) throw new ConnectDataError(`Timestamp ${value} is outside the supported date range`);
    return date;
  }
}

interface DateParts {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly weekday: number;
  readonly hour: number;
  readonly minute: number;
  readonly second: number;
  readonly millisecond: number;
  readonly offsetMinutes: number;
}

interface ParsedFields {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  second: number;
  millisecond: number;
}

function tokenize(pattern: string): readonly Part[] {
  const parts: Part[] = [];
  let literal = '';
  let quoted = false;
  for (let i = 0; i < pattern.length;) {
    const char = pattern[i]!;
    if (char === "'") {
      if (pattern[i + 1] === "'") {
        literal += "'";
        i += 2;
        continue;
      }
      quoted = !quoted;
      i++;
      continue;
    }
    if (quoted || !/[A-Za-z]/.test(char)) {
      literal += char;
      i++;
      continue;
    }
    if (!PATTERN_LETTERS.has(char)) throw new ConnectDataError(`Unsupported SimpleDateFormat pattern letter ${char}`);
    if (literal.length > 0) {
      parts.push(Object.freeze({ kind: 'literal', value: literal }));
      literal = '';
    }
    let end = i + 1;
    while (pattern[end] === char) end++;
    const count = end - i;
    if ((char === 'X' && count > 3) || ('GyYQqEuaSz'.includes(char) && count > 5)) {
      throw new ConnectDataError(`Invalid width ${count} for SimpleDateFormat pattern letter ${char}`);
    }
    parts.push(Object.freeze({ kind: 'token', symbol: char, count }));
    i = end;
  }
  if (quoted) throw new ConnectDataError('Unterminated quote in timestamp format');
  if (literal.length > 0) parts.push(Object.freeze({ kind: 'literal', value: literal }));
  return Object.freeze(parts);
}

function formatToken(symbol: string, count: number, date: Date, p: DateParts, zone: Zone): string {
  switch (symbol) {
    case 'G': return p.year <= 0 ? (count >= 4 ? 'Before Christ' : 'BC') : (count >= 4 ? 'Anno Domini' : 'AD');
    case 'y': {
      const year = p.year <= 0 ? 1 - p.year : p.year;
      const shown = count === 2 ? year % 100 : year;
      return pad(shown, count);
    }
    case 'Y': {
      const year = weekYear(p);
      return pad(count === 2 ? year % 100 : year, count);
    }
    case 'M':
    case 'L': return count === 1 ? String(p.month) : count === 2 ? pad(p.month, 2)
      : count === 3 ? SHORT_MONTHS[p.month - 1]! : count === 4 ? LONG_MONTHS[p.month - 1]! : LONG_MONTHS[p.month - 1]![0]!;
    case 'w': return pad(weekYear(p) > p.year ? 1 : weekNumber(dayOfYear(date, zone), p.weekday), count);
    case 'W': return pad(weekNumber(p.day, p.weekday), count);
    case 'D': return pad(dayOfYear(date, zone), count);
    case 'd': return pad(p.day, count);
    case 'F': return pad(Math.floor((p.day - 1) / 7) + 1, count);
    case 'E': return count >= 5 ? LONG_DAYS[p.weekday]![0]! : count === 4 ? LONG_DAYS[p.weekday]! : SHORT_DAYS[p.weekday]!;
    case 'u': return String(p.weekday === 0 ? 7 : p.weekday);
    case 'a': return p.hour < 12 ? 'AM' : 'PM';
    case 'H': return pad(p.hour, count);
    case 'k': return pad(p.hour === 0 ? 24 : p.hour, count);
    case 'K': return pad(p.hour % 12, count);
    case 'h': return pad(p.hour % 12 || 12, count);
    case 'm': return pad(p.minute, count);
    case 's': return pad(p.second, count);
    case 'S': return pad(p.millisecond, count);
    case 'z': return zone === 'UTC' ? 'UTC' : timeZoneName(date);
    case 'Z': return formatOffset(p.offsetMinutes, false, 1);
    case 'X': return formatOffset(p.offsetMinutes, true, count);
    default: throw new ConnectDataError(`Unsupported SimpleDateFormat pattern letter ${symbol}`);
  }
}

function dateParts(date: Date, zone: Zone): DateParts {
  const utc = zone === 'UTC';
  const year = utc ? date.getUTCFullYear() : date.getFullYear();
  const month = (utc ? date.getUTCMonth() : date.getMonth()) + 1;
  const weekday = utc ? date.getUTCDay() : date.getDay();
  return {
    year,
    month,
    day: utc ? date.getUTCDate() : date.getDate(),
    weekday,
    hour: utc ? date.getUTCHours() : date.getHours(),
    minute: utc ? date.getUTCMinutes() : date.getMinutes(),
    second: utc ? date.getUTCSeconds() : date.getSeconds(),
    millisecond: utc ? date.getUTCMilliseconds() : date.getMilliseconds(),
    offsetMinutes: utc ? 0 : -date.getTimezoneOffset(),
  };
}

function isNumeric(part: TokenPart): boolean {
  return !'GEazZX'.includes(part.symbol) && !('ML'.includes(part.symbol) && part.count >= 3);
}

function capturePattern(symbol: string, count: number): string {
  switch (symbol) {
    case 'G': return '(AD|BC|Anno Domini|Before Christ)';
    case 'M':
    case 'L': return count >= 3 ? '([A-Za-z.]+)' : '(\\d{1,2})(?!\\d)';
    case 'E': return '([A-Za-z.]+)';
    case 'a': return '(AM|PM)';
    case 'z': return '((?:GMT)?(?:Z|[+-]\\d{1,2}(?::?\\d{2})?)|[A-Za-z_]+(?:/[A-Za-z_]+)*)';
    case 'Z': return '(Z|[+-]\\d{4})';
    case 'X': return count === 1 ? '(Z|[+-]\\d{2})(?!:?(?!00)\\d)'
      : count === 2 ? '(Z|[+-]\\d{4})' : '(Z|[+-]\\d{2}:\\d{2})';
    case 'y':
    case 'Y': return '([+-]?\\d{1,6})(?!\\d)';
    default: return '(\\d{1,3})(?!\\d)';
  }
}

function makeDate(fields: ParsedFields, zone: Zone): Date {
  const date = new Date(0);
  if (zone === 'UTC') {
    date.setUTCFullYear(fields.year, fields.month - 1, fields.day);
    date.setUTCHours(fields.hour, fields.minute, fields.second, fields.millisecond);
  } else {
    date.setFullYear(fields.year, fields.month - 1, fields.day);
    date.setHours(fields.hour, fields.minute, fields.second, fields.millisecond);
  }
  return date;
}

function parseMonth(value: string): number {
  const normalized = value.replace(/\.$/, '').toLowerCase();
  const index = [...LONG_MONTHS, ...SHORT_MONTHS].findIndex((month) => month.toLowerCase().startsWith(normalized));
  if (index < 0) throw new ConnectDataError(`Unknown month name ${value}`);
  return index < 12 ? index + 1 : index - 11;
}

function parseWeekday(value: string): number {
  const normalized = value.replace(/\.$/, '').toLowerCase();
  const index = [...LONG_DAYS, ...SHORT_DAYS].findIndex((day) => day.toLowerCase().startsWith(normalized));
  if (index < 0) throw new ConnectDataError(`Unknown weekday name ${value}`);
  return index < 7 ? index : index - 7;
}

function parseOffset(value: string): number {
  if (value === 'Z' || value === 'UTC' || value === 'GMT') return 0;
  const match = /(?:GMT)?([+-])(\d{1,2}):?(\d{2})?$/.exec(value);
  if (match === null) throw new ConnectDataError(`Invalid timestamp timezone ${value}`);
  const minutes = Number(match[2]) * 60 + Number(match[3] ?? 0);
  return (match[1] === '-' ? -1 : 1) * minutes;
}

function formatOffset(minutesEast: number, iso: boolean, width: number): string {
  if (iso && minutesEast === 0) return 'Z';
  const sign = minutesEast < 0 ? '-' : '+';
  const absolute = Math.abs(minutesEast);
  const hours = pad(Math.floor(absolute / 60), 2);
  const minutes = pad(absolute % 60, 2);
  if (iso && width === 1) return `${sign}${hours}`;
  return iso && width === 3 ? `${sign}${hours}:${minutes}` : `${sign}${hours}${minutes}`;
}

function timeZoneName(date: Date): string {
  return new Intl.DateTimeFormat('en-US', { timeZoneName: 'short' }).formatToParts(date)
    .find((part) => part.type === 'timeZoneName')?.value ?? 'GMT';
}

function dayOfYear(date: Date, zone: Zone): number {
  const year = zone === 'UTC' ? date.getUTCFullYear() : date.getFullYear();
  const start = makeDate({ year, month: 1, day: 1, hour: 0, minute: 0, second: 0, millisecond: 0 }, zone);
  return Math.floor((date.getTime() - start.getTime()) / 86_400_000) + 1;
}

/** Counts weeks that start on Sunday, where the week with the first day of the period is week 1. */
function weekNumber(dayOfPeriod: number, weekday: number): number {
  return Math.floor((dayOfPeriod - 1 - weekday + 6) / 7) + 1;
}

function weekYear(p: DateParts): number {
  return p.month === 12 && p.day - p.weekday + 6 > 31 ? p.year + 1 : p.year;
}

function pad(value: number, width: number): string {
  return String(value).padStart(width, '0');
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}
