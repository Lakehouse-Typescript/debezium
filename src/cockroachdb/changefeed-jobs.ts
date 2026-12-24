import { ConnectDataError } from '../connect/data.js';
import type { CockroachTableId } from './changefeed.js';

export interface CockroachChangefeedJob {
  readonly job_id: string | number;
  readonly status: string;
  readonly description: string | null;
}

export function findReusableCockroachChangefeed(
  jobs: readonly CockroachChangefeedJob[],
  tables: readonly CockroachTableId[],
  topicPrefix: string,
): CockroachChangefeedJob | null {
  const matching = jobs.filter((job) => job.description !== null &&
    descriptionTopicPrefix(job.description) === topicPrefix &&
    tables.some((table) => descriptionCapturesTable(job.description!, table)));
  return matching.find((job) => job.status !== 'running') ?? matching[0] ?? null;
}

export function assertReusableCockroachChangefeed(
  job: CockroachChangefeedJob,
  table: CockroachTableId,
  topicPrefix: string,
  includeDiff: boolean,
): void {
  const description = job.description ?? '';
  if (job.status !== 'running') {
    throw new ConnectDataError(
      `CockroachDB changefeed job ${job.job_id} for ${table.database}.${table.schema}.${table.table} ` +
      `uses topic prefix '${topicPrefix}' and has status '${job.status}'; resume or cancel it before ` +
      'starting the connector to avoid duplicate changefeed output',
    );
  }
  if (!changefeedUsesEnrichedEnvelope(description)) {
    throw new ConnectDataError(
      `CockroachDB changefeed job ${job.job_id} uses topic prefix '${topicPrefix}' without ` +
      "envelope='enriched'; recreate it with the enriched envelope or choose a different topic prefix",
    );
  }
  if (includeDiff && !changefeedHasDiffOption(description)) {
    throw new ConnectDataError(
      `CockroachDB changefeed job ${job.job_id} uses topic prefix '${topicPrefix}' without the diff option; ` +
      'recreate it with diff enabled or disable cockroachdb.changefeed.include.diff',
    );
  }
}

/** Returns the cursor that a changefeed job was created with. */
export function descriptionCursor(description: string | null): string | null {
  return /[(,\s]cursor\s*=\s*'([^']+)'/.exec(description ?? '')?.[1] ?? null;
}

function descriptionTopicPrefix(description: string): string | null {
  const encoded = /[?&]topic_prefix=([^&'"\s]*)/.exec(description)?.[1];
  if (encoded === undefined) return null;
  try { return decodeURIComponent(encoded); } catch { return encoded; }
}

export function descriptionCapturesTable(description: string, table: CockroachTableId): boolean {
  const expected = [table.database, table.schema, table.table];
  return parseChangefeedTableComponents(description).some((captured) => qualifiedSuffixMatches(captured, expected));
}

function parseChangefeedTableComponents(description: string): string[][] {
  const forIndex = description.indexOf(' FOR ');
  const intoIndex = description.indexOf(' INTO ');
  if (forIndex < 0 || intoIndex <= forIndex) return [];
  return splitOutsideQuotes(description.slice(forIndex + 5, intoIndex), ',')
    .map((token) => token.trim().replace(/^TABLE\s+/i, '').trim())
    .filter((token) => token.length > 0)
    .map(parseQualifiedIdentifier);
}

function splitOutsideQuotes(value: string, delimiter: string): string[] {
  const tokens: string[] = [];
  let token = '';
  let quoted = false;
  for (let index = 0; index < value.length; index++) {
    const character = value[index]!;
    if (character === '"') {
      token += character;
      if (quoted && value[index + 1] === '"') token += value[++index]!;
      else quoted = !quoted;
    } else if (character === delimiter && !quoted) {
      tokens.push(token);
      token = '';
    } else {
      token += character;
    }
  }
  tokens.push(token);
  return tokens;
}

function parseQualifiedIdentifier(identifier: string): string[] {
  return splitOutsideQuotes(identifier, '.')
    .map((component) => {
      const trimmed = component.trim();
      if (trimmed.length >= 2 && trimmed.startsWith('"') && trimmed.endsWith('"')) {
        return trimmed.slice(1, -1).replaceAll('""', '"');
      }
      return trimmed;
    });
}

function qualifiedSuffixMatches(first: readonly string[], second: readonly string[]): boolean {
  const shared = Math.min(first.length, second.length);
  for (let offset = 1; offset <= shared; offset++) {
    if (first[first.length - offset] !== second[second.length - offset]) return false;
  }
  return shared > 0;
}

function changefeedHasDiffOption(description: string): boolean {
  const optionsStart = description.indexOf('WITH OPTIONS (');
  if (optionsStart < 0) return false;
  const options = description.slice(optionsStart + 'WITH OPTIONS ('.length);
  const close = options.lastIndexOf(')');
  return options.slice(0, close < 0 ? undefined : close)
    .split(',')
    .some((option) => option.trim() === 'diff');
}

function changefeedUsesEnrichedEnvelope(description: string): boolean {
  return description.replace(/\s+/g, '').includes("envelope='enriched'");
}
