export function postgresTsvectorBinaryValue(value: Buffer): string | null {
  if (value.length < 4) return null;

  const lexemeCount = value.readUInt32BE(0);
  if (lexemeCount > Math.floor((value.length - 4) / 3)) return null;

  const lexemes: string[] = [];
  let offset = 4;
  for (let index = 0; index < lexemeCount; index++) {
    const lexemeEnd = value.indexOf(0, offset);
    if (lexemeEnd <= offset || lexemeEnd < 0) return null;

    const lexeme = value.subarray(offset, lexemeEnd).toString('utf8');
    offset = lexemeEnd + 1;
    if (offset + 2 > value.length) return null;

    const positionCount = value.readUInt16BE(offset);
    offset += 2;
    if (positionCount > 256 || offset + positionCount * 2 > value.length) return null;

    const positions: string[] = [];
    let previousPosition = 0;
    for (let positionIndex = 0; positionIndex < positionCount; positionIndex++) {
      const encodedPosition = value.readUInt16BE(offset);
      offset += 2;
      const position = encodedPosition & 0x3fff;
      if (position === 0 || position <= previousPosition) return null;
      previousPosition = position;

      const weight = encodedPosition >> 14;
      positions.push(`${position}${['', 'C', 'B', 'A'][weight]}`);
    }

    const escapedLexeme = lexeme.replaceAll('\\', '\\\\').replaceAll("'", "''");
    lexemes.push(`'${escapedLexeme}'${positions.length === 0 ? '' : `:${positions.join(',')}`}`);
  }

  return offset === value.length ? lexemes.join(' ') : null;
}
