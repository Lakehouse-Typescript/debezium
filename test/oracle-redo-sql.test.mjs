import assert from 'node:assert/strict';
import test from 'node:test';
import { UNSUPPORTED_REDO_VALUE, parseOracleRedoSql } from '../dist/oracle/redo-sql.js';

const parse = (sql) => {
  const { assigned, matched } = parseOracleRedoSql(sql);
  return { assigned: Object.fromEntries(assigned), matched: Object.fromEntries(matched) };
};

const value = (expression) => parse(`insert into "S"."T"("C") values (${expression});`).assigned.C;

test('Oracle SQL_REDO parsing keeps SQL syntax inside quoted values', () => {
  const text = `it's; a "b", c and "ID" = '1' where ) IS NULL || --x`;
  const quoted = `'${text.replaceAll("'", "''")}'`;
  assert.deepEqual(parse(
    `update "S"."T; where" set "A" = ${quoted}, "b ""c""" = NULL where "ID" = '1' and "A" IS NULL and "Z" = ${quoted} and ROWID = 'AAA';`,
  ), {
    assigned: { A: text, 'b "c"': null },
    matched: { ID: '1', A: null, Z: text, ROWID: 'AAA' },
  });
  assert.deepEqual(parse(`delete from "S"."T" where "A" = '''' and "B" = ' ' and ROWID = 'AAA'`).matched, {
    A: "'", B: ' ', ROWID: 'AAA',
  });
});

test('Oracle SQL_REDO parsing tells the NULL keyword from the text NULL', () => {
  assert.deepEqual(parse(`insert into "S"."T"("A","B","C") values (NULL,'NULL','');`).assigned, { A: null, B: 'NULL', C: '' });
});

test('Oracle SQL_REDO parsing reads numbers and typed literals', () => {
  for (const number of ['-1', '.5', '-.5', '1.50', '1E+30', '-1.2e-7', '123456789012345678901234567890']) {
    assert.equal(value(`'${number}'`), number);
    assert.equal(value(number), number);
  }
  assert.equal(value(`TO_BINARY_DOUBLE('-1.5E+300')`), '-1.5E+300');
  assert.deepEqual(value(`HEXTORAW('00ff7F')`), Buffer.from([0, 255, 127]));
  assert.deepEqual(value(`HEXTORAW('00ff') || HEXTORAW('01')`), Buffer.from([0, 255, 1]));
  assert.equal(value(`UNISTR('\\00e9\\d83d\\de00 \\\\ ''x''') || 'y' || CHR(10)`), "é😀 \\ 'x'y\n");
  assert.deepEqual(value(`TO_YMINTERVAL('-01-02')`), { years: -1n, months: -2n });
  assert.deepEqual(value(`TO_DSINTERVAL('-01 02:03:04.5')`), {
    days: -1n, hours: -2n, minutes: -3n, seconds: -4n, fseconds: -500_000_000n,
  });
});

test('Oracle SQL_REDO parsing reads dates in any session format and era', () => {
  for (const [expression, expected] of [
    [`TO_DATE('-0044-03-15T10:11:12', 'SYYYY-MM-DD"T"HH24:MI:SS')`, '-0044-03-15T10:11:12.000000000'],
    [`TO_DATE(' 2026-12-23 00:00:00', 'SYYYY-MM-DD HH24:MI:SS')`, '2026-12-23T00:00:00.000000000'],
    [`TO_DATE('10-jan-2012 13:34:43', 'dd-mon-yyyy hh24:mi:ss')`, '2012-01-10T13:34:43.000000000'],
    [`TO_DATE('23-DEC-26', 'DD-MON-RR')`, '2026-12-23T00:00:00.000000000'],
    [`TO_DATE('31-DEC-99', 'DD-MON-RR')`, '1999-12-31T00:00:00.000000000'],
    [`TO_DATE('0044-03-15 BC', 'YYYY-MM-DD BC')`, '-0044-03-15T00:00:00.000000000'],
    [`TO_TIMESTAMP(' 9999-12-31T23:59:59.123456789')`, '9999-12-31T23:59:59.123456789'],
    [`TO_TIMESTAMP('23-DEC-26 12.05.06.5 AM', 'DD-MON-RR HH.MI.SSXFF AM')`, '2026-12-23T00:05:06.500000000'],
    [`TO_TIMESTAMP_TZ('2026-12-23T01:02:03.120000 -05:30')`, '2026-12-23T01:02:03.120000000-05:30'],
    [`TO_TIMESTAMP_TZ('2026-12-23 01:02:03.1 +00:00', 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM')`, '2026-12-23T01:02:03.100000000+00:00'],
  ]) assert.equal(value(expression), expected, expression);
});

test('Oracle SQL_REDO parsing marks values that LogMiner could not reconstruct', () => {
  for (const expression of ['EMPTY_CLOB()', 'EMPTY_BLOB()', 'Unsupported Type', `XMLType('<a/>')`]) {
    assert.equal(value(expression), UNSUPPORTED_REDO_VALUE, expression);
  }
  for (const sql of [`insert into "S"."T"("A") values ('unterminated`, `insert into "S"."T"("A","B") values ('1');`, 'Unsupported',
    `update "S"."T" set "A" = '1' where "B" = '2' garbage`]) {
    assert.throws(() => parseOracleRedoSql(sql), /Oracle SQL_REDO/, sql);
  }
});
