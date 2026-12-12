import { ConnectDataError } from '../connect/data.js';
import type { Document } from 'mongodb';

type FieldRule = Readonly<{
  namespacePattern: RegExp;
  fieldNodes: readonly string[];
  action: 'exclude' | 'rename';
  newFieldName?: string;
}>;

/** Applies MongoDB field exclusions and renames to change event values. */
export class MongoFieldSelector {
  private constructor(private readonly rules: readonly FieldRule[]) {}

  static create(excludeList?: string, renameList?: string): MongoFieldSelector {
    const rules = [
      ...parseRules(excludeList, 'exclude'),
      ...parseRules(renameList, 'rename'),
    ];
    return new MongoFieldSelector(Object.freeze(rules));
  }

  transformDocument(namespace: string, document: Document): Document {
    const transformed = cloneDocument(document);
    for (const rule of this.matchingRules(namespace)) {
      modifyDocumentPath(transformed, rule, 0);
    }
    return transformed;
  }

  transformUpdatedFields(namespace: string, updatedFields: Document): Document {
    const transformed = cloneDocument(updatedFields);
    for (const rule of this.matchingRules(namespace)) {
      modifyUpdatedFields(transformed, rule);
    }
    return transformed;
  }

  transformFieldPath(namespace: string, fieldPath: string): string | null {
    const fieldNodes = excludeNumericItems(fieldPath.split('.'));
    for (const rule of this.matchingRules(namespace)) {
      if (!isPrefix(fieldNodes, rule.fieldNodes)) continue;
      if (rule.action === 'exclude') return null;
      return renameFieldPath(fieldPath, rule);
    }
    return fieldPath;
  }

  private matchingRules(namespace: string): readonly FieldRule[] {
    return this.rules.filter((rule) => rule.namespacePattern.test(namespace));
  }
}

function parseRules(value: string | undefined, action: FieldRule['action']): FieldRule[] {
  if (value === undefined || value.trim().length === 0) return [];
  return value.trim().split(',').map((item) => {
    const selector = item.trim();
    if (selector.length === 0) throw new ConnectDataError('MongoDB field selector contains an empty entry');
    const colon = selector.indexOf(':');
    if (action === 'rename' && (colon <= 0 || colon !== selector.lastIndexOf(':') || colon === selector.length - 1)) {
      throw new ConnectDataError(`Invalid MongoDB field rename selector ${selector}`);
    }
    if (action === 'exclude' && colon !== -1) {
      throw new ConnectDataError(`Invalid MongoDB field exclusion selector ${selector}`);
    }
    const fieldName = action === 'rename' ? selector.slice(0, colon) : selector;
    const newFieldName = action === 'rename' ? selector.slice(colon + 1) : undefined;
    const nodes = fieldName.split('.');
    if (nodes.length < 3 || nodes.some((node) => node.length === 0)) {
      throw new ConnectDataError(`Invalid MongoDB field selector ${selector}`);
    }
    const namespacePattern = new RegExp(
      `^(?:${nodes[0]!.replaceAll('*', '.*')}\\.${nodes[1]!.replaceAll('*', '.*')})$`,
      'i',
    );
    return Object.freeze({
      namespacePattern,
      fieldNodes: Object.freeze(nodes.slice(2)),
      action,
      ...(newFieldName === undefined ? {} : { newFieldName }),
    });
  });
}

function modifyDocumentPath(document: unknown, rule: FieldRule, index: number): void {
  if (Array.isArray(document)) {
    for (const item of document) modifyDocumentPath(item, rule, index);
    return;
  }
  if (!isDocument(document)) return;
  const field = rule.fieldNodes[index]!;
  if (index === rule.fieldNodes.length - 1) {
    if (!Object.hasOwn(document, field)) return;
    if (rule.action === 'exclude') {
      delete document[field];
      return;
    }
    const renamed = rule.newFieldName!;
    if (renamed === field) return;
    if (Object.hasOwn(document, renamed)) {
      throw new ConnectDataError(`MongoDB field rename target ${renamed} already exists`);
    }
    document[renamed] = document[field];
    delete document[field];
    return;
  }
  modifyDocumentPath(document[field], rule, index + 1);
}

function modifyUpdatedFields(document: Document, rule: FieldRule): void {
  const directPath = rule.fieldNodes.join('.');
  if (Object.hasOwn(document, directPath)) {
    modifyUpdatedFieldEntry(document, directPath, rule);
    return;
  }

  const removals: string[] = [];
  const additions: Array<readonly [string, unknown]> = [];
  for (const [originKey, value] of Object.entries(document)) {
    const originNodes = originKey.split('.');
    const keyNodes = excludeNumericItems(originNodes);
    if (keyNodes.length > rule.fieldNodes.length) {
      if (!isPrefix(rule.fieldNodes, keyNodes)) continue;
      if (rule.action === 'exclude') {
        removals.push(originKey);
      } else {
        const renamed = renameFieldPath(originKey, rule);
        if (renamed !== originKey) {
          removals.push(originKey);
          additions.push([renamed, value]);
        }
      }
    } else if (keyNodes.length < rule.fieldNodes.length) {
      if (isPrefix(keyNodes, rule.fieldNodes)) {
        modifyDocumentPath(value, rule, keyNodes.length);
      }
    } else if (isPrefix(keyNodes, rule.fieldNodes) && isPrefix(rule.fieldNodes, keyNodes)) {
      modifyUpdatedFieldEntry(document, originKey, rule);
    }
  }
  for (const key of removals) delete document[key];
  for (const [key, value] of additions) {
    if (Object.hasOwn(document, key)) throw new ConnectDataError(`MongoDB field rename target ${key} already exists`);
    document[key] = value;
  }
}

function modifyUpdatedFieldEntry(document: Document, key: string, rule: FieldRule): void {
  if (rule.action === 'exclude') {
    delete document[key];
    return;
  }
  const renamed = renameFieldPath(key, rule);
  if (renamed === key) return;
  if (Object.hasOwn(document, renamed)) {
    throw new ConnectDataError(`MongoDB field rename target ${renamed} already exists`);
  }
  document[renamed] = document[key];
  delete document[key];
}

function renameFieldPath(path: string, rule: FieldRule): string {
  const nodes = path.split('.');
  let fieldIndex = 0;
  return nodes.map((node) => {
    if (isNumeric(node)) return node;
    const result = fieldIndex === rule.fieldNodes.length - 1 ? rule.newFieldName! : node;
    fieldIndex++;
    return result;
  }).join('.');
}

function excludeNumericItems(nodes: readonly string[]): string[] {
  let previousNumeric = false;
  for (const node of nodes) {
    const numeric = isNumeric(node);
    if (numeric && previousNumeric) return [...nodes];
    previousNumeric = numeric;
  }
  return nodes.filter((node) => !isNumeric(node));
}

function isNumeric(value: string): boolean {
  return /^\d+$/.test(value);
}

function isPrefix(prefix: readonly string[], value: readonly string[]): boolean {
  return prefix.length <= value.length && prefix.every((node, index) => value[index] === node);
}

function cloneDocument(document: Document): Document {
  return cloneValue(document) as Document;
}

function cloneValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(cloneValue);
  if (!isDocument(value)) return value;
  const clone = Object.create(Object.getPrototypeOf(value)) as Document;
  for (const [key, nested] of Object.entries(value)) clone[key] = cloneValue(nested);
  return clone;
}

function isDocument(value: unknown): value is Document {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value) as object | null;
  return prototype === Object.prototype || prototype === null;
}
