type TsQueryNode =
  | { readonly kind: 'value'; readonly text: string; readonly weight: number; readonly prefix: boolean }
  | { readonly kind: 'not'; readonly value: TsQueryNode }
  | {
      readonly kind: 'operator';
      readonly operator: 2 | 3 | 4;
      readonly distance: number;
      readonly left: TsQueryNode;
      readonly right: TsQueryNode;
    };

const TSQUERY_PRIORITIES = new Map<number, number>([
  [1, 4],
  [2, 2],
  [3, 1],
  [4, 3],
]);
const TSQUERY_WEIGHTS = [
  { bit: 0x8, label: 'A' },
  { bit: 0x4, label: 'B' },
  { bit: 0x2, label: 'C' },
  { bit: 0x1, label: 'D' },
] as const;

export function postgresTsqueryBinaryValue(value: Buffer): string | null {
  if (value.length < 4) return null;

  const nodeCount = value.readUInt32BE(0);
  if (nodeCount > Math.floor((value.length - 4) / 2)) return null;

  let offset = 4;
  let nodesRead = 0;

  const readNode = (depth: number): TsQueryNode | null => {
    if (depth > 512 || nodesRead >= nodeCount || offset >= value.length) return null;
    nodesRead++;
    const kind = value[offset++];
    if (kind === 1) {
      if (offset + 2 > value.length) return null;
      const weight = value[offset++];
      const prefix = value[offset++];
      if (weight === undefined || weight > 0x0f || prefix === undefined) return null;
      const operandEnd = value.indexOf(0, offset);
      if (operandEnd <= offset) return null;
      const text = value.subarray(offset, operandEnd).toString('utf8');
      offset = operandEnd + 1;
      return { kind: 'value', text, weight, prefix: prefix !== 0 };
    }

    if (kind !== 2 || offset >= value.length) return null;
    const operator = value[offset++];
    if (operator === 1) {
      const child = readNode(depth + 1);
      return child === null ? null : { kind: 'not', value: child };
    }
    if (operator !== 2 && operator !== 3 && operator !== 4) return null;

    let distance = 0;
    if (operator === 4) {
      if (offset + 2 > value.length) return null;
      distance = value.readUInt16BE(offset);
      offset += 2;
      if (distance > 16_384) return null;
    }

    const right = readNode(depth + 1);
    const left = readNode(depth + 1);
    if (right === null || left === null) return null;
    return { kind: 'operator', operator, distance, left, right };
  };

  if (nodeCount === 0) return value.length === 4 ? '' : null;
  const root = readNode(0);
  if (root === null || nodesRead !== nodeCount || offset !== value.length) return null;
  return renderTsQueryNode(root);
}

function renderTsQueryNode(
  node: TsQueryNode,
  parentPriority: number = -1,
  rightPhraseOperator: boolean = false,
): string {
  if (node.kind === 'value') {
    const escaped = node.text.replaceAll('\\', '\\\\').replaceAll("'", "''");
    const weight = TSQUERY_WEIGHTS
      .filter(({ bit }) => (node.weight & bit) !== 0)
      .map(({ label }) => label)
      .join('');
    const modifiers = weight.length === 0 && !node.prefix
      ? ''
      : `:${weight}${node.prefix ? '*' : ''}`;
    return `'${escaped}'${modifiers}`;
  }

  if (node.kind === 'not') {
    const priority = TSQUERY_PRIORITIES.get(1)!;
    const rendered = `!${renderTsQueryNode(node.value, priority)}`;
    return priority < parentPriority ? `( ${rendered} )` : rendered;
  }

  const priority = TSQUERY_PRIORITIES.get(node.operator)!;
  const parenthesize = priority < parentPriority || (node.operator === 4 && rightPhraseOperator);
  const left = renderTsQueryNode(node.left, priority);
  const right = renderTsQueryNode(node.right, priority, node.operator === 4);
  const operator = node.operator === 2
    ? '&'
    : node.operator === 3
      ? '|'
      : node.distance === 1
        ? '<->'
        : `<${node.distance}>`;
  const rendered = `${left} ${operator} ${right}`;
  return parenthesize ? `( ${rendered} )` : rendered;
}
