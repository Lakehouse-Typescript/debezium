/** Oracle date-time fields. The year follows Oracle numbering, where -1 is 1 BC and there is no year 0. */
export interface OracleDateTime {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour: number;
  readonly minute: number;
  readonly second: number;
  readonly nanos: number;
  readonly offsetMinutes: number | null;
}

export const ORACLE_DATE_FORMAT = 'SYYYY-MM-DD"T"HH24:MI:SS';
export const ORACLE_TIMESTAMP_FORMAT = 'SYYYY-MM-DD"T"HH24:MI:SS.FF9';
export const ORACLE_TIMESTAMP_TZ_FORMAT = 'SYYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM';

const DATE_TIME =
  /^\s*([+-]?)(\d{1,6})-(\d{1,2})-(\d{1,2})(?:[T ]\s*(\d{1,2}):(\d{1,2})(?::(\d{1,2})(?:\.(\d{1,9}))?)?)?\s*(?:(Z|UTC|GMT)|([+-])(\d{1,2})(?::?(\d{2}))?)?\s*$/i;
const FORMAT_TOKEN =
  /"[^"]*"|SYYYY|YYYY|RRRR|MONTH|HH24|HH12|FF\d?|TZH|TZM|MON|A\.M\.|P\.M\.|A\.D\.|B\.C\.|HH|MI|MM|DD|SS|RR|YY|AM|PM|AD|BC|FM|FX|X|[\s\S]/gi;
const MONTHS = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];
const NANOS_PER_SECOND = 1_000_000_000n;

/** Drops the punctuation-free type arguments Oracle adds to names such as `TIMESTAMP(6) WITH TIME ZONE`. */
export function oracleBaseTypeName(typeName: string): string {
  return typeName.replace(/\([^)]*\)/g, ' ').replace(/\s+/g, ' ').trim().toUpperCase();
}

export function isOracleTemporalType(typeName: string): boolean {
  const baseName = oracleBaseTypeName(typeName);
  return baseName === 'DATE' || baseName === 'TIMESTAMP' || baseName === 'TIMESTAMP WITH TIME ZONE' ||
    baseName === 'TIMESTAMP WITH LOCAL TIME ZONE';
}

export function parseOracleDateTime(text: string, format?: string): OracleDateTime | null {
  if (format !== undefined && !/^\s*S?YYYY-MM-DD(?:"?[T ]"?HH24:MI:SS(?:\.FF\d?)?)?\s*(?:TZH:TZM)?\s*$/i.test(format)) {
    return parseWithFormat(text, format);
  }
  const match = DATE_TIME.exec(text);
  if (match === null) return null;
  const offset = match[10] === undefined
    ? match[9] === undefined ? null : 0
    : (Number(match[11]) * 60 + Number(match[12] ?? 0)) * (match[10] === '-' ? -1 : 1);
  return dateTime(
    Number(match[2]) * (match[1] === '-' ? -1 : 1), Number(match[3]), Number(match[4]),
    Number(match[5] ?? 0), Number(match[6] ?? 0), Number(match[7] ?? 0),
    Number((match[8] ?? '').padEnd(9, '0')), offset,
  );
}

/** Formats fields as `YYYY-MM-DDTHH:MM:SS.fffffffff`, followed by the offset when there is one. */
export function formatOracleDateTime(value: OracleDateTime): string {
  const local = `${value.year < 0 ? '-' : ''}${pad(Math.abs(value.year), 4)}-${pad(value.month, 2)}-${pad(value.day, 2)}` +
    `T${pad(value.hour, 2)}:${pad(value.minute, 2)}:${pad(value.second, 2)}.${pad(value.nanos, 9)}`;
  return value.offsetMinutes === null ? local : `${local}${formatOffset(value.offsetMinutes, '+00:00')}`;
}

export function oracleZonedTimestamp(value: OracleDateTime): string {
  const year = astronomicalYear(value.year);
  const fraction = value.nanos === 0 ? '' : `.${pad(value.nanos, 9).replace(/0+$/, '')}`;
  return `${year < 0 ? '-' : year > 9999 ? '+' : ''}${pad(Math.abs(year), 4)}-${pad(value.month, 2)}-${pad(value.day, 2)}` +
    `T${pad(value.hour, 2)}:${pad(value.minute, 2)}:${pad(value.second, 2)}${fraction}${formatOffset(value.offsetMinutes ?? 0, 'Z')}`;
}

export function oracleEpochNanos(value: OracleDateTime): bigint {
  const seconds = BigInt(daysFromCivil(astronomicalYear(value.year), value.month, value.day)) * 86_400n +
    BigInt(value.hour * 3_600 + value.minute * 60 + value.second - (value.offsetMinutes ?? 0) * 60);
  return seconds * NANOS_PER_SECOND + BigInt(value.nanos);
}

export function oracleDateTimeFromEpochNanos(epochNanos: bigint, offsetMinutes: number | null = null): OracleDateTime {
  const localNanos = epochNanos + BigInt(offsetMinutes ?? 0) * 60n * NANOS_PER_SECOND;
  const nanos = ((localNanos % NANOS_PER_SECOND) + NANOS_PER_SECOND) % NANOS_PER_SECOND;
  const seconds = (localNanos - nanos) / NANOS_PER_SECOND;
  const secondOfDay = Number(((seconds % 86_400n) + 86_400n) % 86_400n);
  const { year, month, day } = civilFromDays(Number((seconds - BigInt(secondOfDay)) / 86_400n));
  return Object.freeze({
    year: year <= 0 ? year - 1 : year,
    month,
    day,
    hour: Math.floor(secondOfDay / 3_600),
    minute: Math.floor(secondOfDay / 60) % 60,
    second: secondOfDay % 60,
    nanos: Number(nanos),
    offsetMinutes,
  });
}

function parseWithFormat(text: string, format: string): OracleDateTime | null {
  let rest = text.trimStart();
  let year = 1970;
  let month = 1;
  let day = 1;
  let hour = 0;
  let minute = 0;
  let second = 0;
  let nanos = 0;
  let offsetHours: number | null = null;
  let offsetMinutes = 0;
  let negativeOffset = false;
  let afternoon: boolean | null = null;
  let beforeChrist = false;
  const read = (pattern: RegExp): string | null => {
    const match = pattern.exec(rest);
    if (match === null) return null;
    rest = rest.slice(match[0].length);
    return match[1] ?? match[0];
  };
  for (const token of format.match(FORMAT_TOKEN) ?? []) {
    const name = token.toUpperCase();
    let value: string | null = '';
    switch (name) {
      case 'SYYYY':
      case 'YYYY':
      case 'RRRR':
        value = read(/^\s*([+-]?\d{1,4})/);
        year = Number(value);
        break;
      case 'RR':
      case 'YY': {
        value = read(/^\s*(\d{2,4})/);
        const parsed = Number(value);
        const century = Math.floor(new Date().getUTCFullYear() / 100) * 100;
        year = value !== null && value.length > 2 ? parsed : century + parsed - (name === 'RR' && parsed >= 50 ? 100 : 0);
        break;
      }
      case 'MM': value = read(/^\s*(\d{1,2})/); month = Number(value); break;
      case 'MON':
      case 'MONTH': {
        value = read(/^\s*([A-Za-z]+)\s*/);
        month = MONTHS.indexOf((value ?? '').slice(0, 3).toUpperCase()) + 1;
        if (month === 0) return null;
        break;
      }
      case 'DD': value = read(/^\s*(\d{1,2})/); day = Number(value); break;
      case 'HH24':
      case 'HH12':
      case 'HH': value = read(/^\s*(\d{1,2})/); hour = Number(value); break;
      case 'MI': value = read(/^(\d{1,2})/); minute = Number(value); break;
      case 'SS': value = read(/^(\d{1,2})/); second = Number(value); break;
      case 'TZH': {
        value = read(/^\s*([+-]?\d{1,2})/);
        negativeOffset = value?.startsWith('-') ?? false;
        offsetHours = Math.abs(Number(value));
        break;
      }
      case 'TZM': value = read(/^(\d{2})/); offsetMinutes = Number(value); break;
      case 'AM':
      case 'PM':
      case 'A.M.':
      case 'P.M.': value = read(/^\s*([AP]\.?M\.?)/i); afternoon = value?.toUpperCase().startsWith('P') ?? null; break;
      case 'AD':
      case 'BC':
      case 'A.D.':
      case 'B.C.': value = read(/^\s*([AB]\.?[DC]\.?)/i); beforeChrist = value?.toUpperCase().startsWith('B') ?? false; break;
      case 'X': value = read(/^[.,]/); break;
      case 'FM':
      case 'FX': break;
      default:
        if (name.startsWith('FF')) {
          value = read(/^(\d{1,9})/);
          nanos = Number((value ?? '').padEnd(9, '0'));
        } else {
          const literal = token.startsWith('"') ? token.slice(1, -1) : token;
          if (rest.startsWith(literal)) rest = rest.slice(literal.length);
          else if (literal.trim().length > 0 && rest.trim().length > 0) return null;
        }
    }
    if (value === null) return null;
  }
  if (rest.trim().length > 0) return null;
  if (afternoon !== null) hour = hour % 12 + (afternoon ? 12 : 0);
  const offset = offsetHours === null ? null : (offsetHours * 60 + offsetMinutes) * (negativeOffset ? -1 : 1);
  return dateTime(beforeChrist ? -year : year, month, day, hour, minute, second, nanos, offset);
}

function dateTime(
  year: number,
  month: number,
  day: number,
  hour: number,
  minute: number,
  second: number,
  nanos: number,
  offsetMinutes: number | null,
): OracleDateTime | null {
  if (year === 0 || month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) return null;
  return Object.freeze({ year, month, day, hour, minute, second, nanos, offsetMinutes });
}

function formatOffset(offsetMinutes: number, utc: string): string {
  if (offsetMinutes === 0) return utc;
  const absolute = Math.abs(offsetMinutes);
  return `${offsetMinutes < 0 ? '-' : '+'}${pad(Math.floor(absolute / 60), 2)}:${pad(absolute % 60, 2)}`;
}

function astronomicalYear(year: number): number {
  return year < 0 ? year + 1 : year;
}

// Date.UTC maps years 0 through 99 to 1900-1999, so the civil calendar conversion is done here.
function daysFromCivil(year: number, month: number, day: number): number {
  const shifted = month <= 2 ? year - 1 : year;
  const era = Math.floor(shifted / 400);
  const yearOfEra = shifted - era * 400;
  const dayOfYear = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const dayOfEra = yearOfEra * 365 + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100) + dayOfYear;
  return era * 146_097 + dayOfEra - 719_468;
}

function civilFromDays(days: number): { readonly year: number; readonly month: number; readonly day: number } {
  const shifted = days + 719_468;
  const era = Math.floor(shifted / 146_097);
  const dayOfEra = shifted - era * 146_097;
  const yearOfEra = Math.floor((dayOfEra - Math.floor(dayOfEra / 1_460) + Math.floor(dayOfEra / 36_524) -
    Math.floor(dayOfEra / 146_096)) / 365);
  const dayOfYear = dayOfEra - (365 * yearOfEra + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100));
  const monthIndex = Math.floor((5 * dayOfYear + 2) / 153);
  const month = monthIndex + (monthIndex < 10 ? 3 : -9);
  return {
    year: yearOfEra + era * 400 + (month <= 2 ? 1 : 0),
    month,
    day: dayOfYear - Math.floor((153 * monthIndex + 2) / 5) + 1,
  };
}

function pad(value: number, width: number): string {
  return String(value).padStart(width, '0');
}
