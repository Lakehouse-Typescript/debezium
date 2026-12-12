import { compileWholeValueRegex } from '../core/regex.js';

export function createLogicalMessagePrefixMatcher(
  messagePrefixIncludeList: readonly string[],
  messagePrefixExcludeList: readonly string[],
): (prefix: string) => boolean {
  const includes = messagePrefixIncludeList.map(compileWholeValueRegex);
  const excludes = messagePrefixExcludeList.map(compileWholeValueRegex);
  return (prefix) => (includes.length === 0 || includes.some((pattern) => pattern.test(prefix))) &&
    !excludes.some((pattern) => pattern.test(prefix));
}
