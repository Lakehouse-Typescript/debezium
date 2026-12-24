import type { SchemaChangeColumn, SchemaChangeTable } from '../connect/schema-change.js';
import {
  binlogColumn,
  charsetMaxBytes,
  isCharacterType,
  largeObjectBytes,
  largeObjectType,
  mysqlDataTypeName,
} from './table-schema.js';

export interface BinlogTableName {
  readonly database: string;
  readonly name: string;
}

export type BinlogDdlChange =
  | { readonly kind: 'database'; readonly type: 'CREATE' | 'ALTER' | 'DROP'; readonly database: string }
  | {
      readonly kind: 'table';
      readonly type: 'CREATE' | 'ALTER' | 'DROP' | 'TRUNCATE';
      readonly database: string;
      readonly name: string;
      readonly previous?: BinlogTableName;
      /** False when the new definition could not be derived from the statement and has to be read from the server. */
      readonly resolved: boolean;
    };

export interface BinlogTableCatalogOptions {
  readonly includeComments: boolean;
  /** Mirrors lower_case_table_names=1, where the server compares and stores names in lower case. */
  readonly lowerCaseNames?: boolean;
  /** Mirrors explicit_defaults_for_timestamp. */
  readonly explicitTimestampDefaults?: boolean;
  readonly serverCharset?: string;
}

type TokenKind = 'word' | 'name' | 'string' | 'number' | 'symbol';

interface DdlToken {
  readonly kind: TokenKind;
  readonly text: string;
}

/** Raised for syntax this parser does not know; the caller then falls back to the server's current definition. */
class UnsupportedDdlError extends Error {
  constructor(what: string) {
    super(`Unsupported DDL: ${what}`);
    this.name = 'UnsupportedDdlError';
  }
}

/**
 * Tracks table definitions by applying the DDL statements of the binlog to them.
 *
 * Rows in the binlog carry values by position, so they have to be read with the definition the table had when they
 * were written. The server only knows its current one, which differs while a connector catches up.
 */
export class BinlogTableCatalog {
  private readonly tables = new Map<string, SchemaChangeTable>();
  private readonly databaseCharsets = new Map<string, string>();

  constructor(private readonly options: BinlogTableCatalogOptions) {}

  get(database: string, name: string): SchemaChangeTable | undefined {
    return this.tables.get(tableKey(database, name));
  }

  set(table: SchemaChangeTable): void {
    this.tables.set(tableKey(table.database, table.name), table);
  }

  delete(database: string, name: string): void {
    this.tables.delete(tableKey(database, name));
  }

  clear(): void {
    this.tables.clear();
  }

  setDatabaseCharset(database: string, charset: string): void {
    this.databaseCharsets.set(database, charset);
  }

  /** The tables of a database, for a statement that drops all of them. */
  tablesOf(database: string): readonly SchemaChangeTable[] {
    return [...this.tables.values()].filter((table) => table.database === database);
  }

  /** Applies one statement and reports what it changed. */
  apply(sql: string, defaultDatabase: string): readonly BinlogDdlChange[] {
    const parser = new DdlParser(tokenizeDdl(sql), defaultDatabase, this.options.lowerCaseNames ?? false);
    const command = parser.peekWord();
    if (command === 'CREATE') return this.applyCreate(parser);
    if (command === 'ALTER') return this.applyAlter(parser);
    if (command === 'DROP') return this.applyDrop(parser);
    if (command === 'RENAME') return this.applyRename(parser);
    if (command === 'TRUNCATE') {
      parser.next();
      parser.accept('TABLE');
      const target = parser.tableName();
      return [{ kind: 'table', type: 'TRUNCATE', ...target, resolved: true }];
    }
    return [];
  }

  private applyCreate(parser: DdlParser): readonly BinlogDdlChange[] {
    parser.next();
    const replace = parser.accept('OR') && parser.accept('REPLACE');
    if (parser.accept('TEMPORARY')) return [];
    if (parser.accept('DATABASE') || parser.accept('SCHEMA')) {
      const exists = parser.acceptIfNotExists();
      const database = parser.name();
      const charset = parser.databaseCharset();
      if (!exists || !this.databaseCharsets.has(database)) {
        this.databaseCharsets.set(database, charset ?? this.options.serverCharset ?? 'utf8mb4');
      }
      return [{ kind: 'database', type: 'CREATE', database }];
    }
    if (!parser.accept('TABLE')) return [];
    const ifNotExists = parser.acceptIfNotExists();
    const target = parser.tableName();
    // The server logs CREATE TABLE IF NOT EXISTS even when the table exists and nothing happens.
    if (ifNotExists && !replace && this.get(target.database, target.name) !== undefined) return [];
    const resolved = this.derive(target, () => this.createdTable(parser, target));
    return [{ kind: 'table', type: 'CREATE', ...target, resolved }];
  }

  private createdTable(parser: DdlParser, target: BinlogTableName): SchemaChangeTable {
    const nestedLike = parser.isSymbol('(') && parser.wordAt(1) === 'LIKE';
    if (nestedLike) parser.next();
    if (parser.accept('LIKE')) {
      const source = parser.tableName();
      const table = this.get(source.database, source.name);
      if (table === undefined) throw new UnsupportedDdlError(`unknown table ${source.database}.${source.name}`);
      return Object.freeze({ ...table, ...target });
    }
    parser.expectSymbol('(');
    const body = parser.position;
    parser.skipParentheses();
    const tableOptions = parser.tableOptions();
    if (tableOptions.fromQuery) throw new UnsupportedDdlError('CREATE TABLE ... SELECT');
    const charset = tableOptions.charset ?? this.databaseCharsets.get(target.database) ??
      this.options.serverCharset ?? 'utf8mb4';

    parser.position = body;
    const context = this.columnContext(charset);
    const columns: ParsedColumn[] = [];
    let primaryKey: readonly string[] = [];
    do {
      const key = parser.primaryKeyDefinition();
      if (key !== null) {
        primaryKey = key;
      } else if (parser.isTableConstraint()) {
        parser.skipDefinition();
      } else {
        columns.push(parser.columnDefinition(context, parser.name()));
      }
    } while (parser.acceptSymbol(','));
    parser.expectSymbol(')');
    return buildTable(target, columns, primaryKey, charset, this.options.includeComments ? tableOptions.comment ?? '' : null);
  }

  private applyAlter(parser: DdlParser): readonly BinlogDdlChange[] {
    parser.next();
    while (parser.accept('ONLINE') || parser.accept('OFFLINE') || parser.accept('IGNORE'));
    if (parser.accept('DATABASE') || parser.accept('SCHEMA')) {
      const database = parser.atDatabaseOption() ? parser.defaultDatabase : parser.name();
      const charset = parser.databaseCharset();
      if (charset !== null) this.databaseCharsets.set(database, charset);
      return [{ kind: 'database', type: 'ALTER', database }];
    }
    if (!parser.accept('TABLE')) return [];
    parser.acceptIfExists();
    const original = parser.tableName();
    const start = parser.position;
    let target = original;
    try {
      const table = this.get(original.database, original.name);
      if (table === undefined) throw new UnsupportedDdlError(`unknown table ${original.database}.${original.name}`);
      const altered = this.alteredTable(parser, table);
      target = { database: altered.database, name: altered.name };
      this.delete(original.database, original.name);
      this.set(altered);
      return [tableChange('ALTER', target, original, true)];
    } catch (error) {
      if (!(error instanceof UnsupportedDdlError)) throw error;
      parser.position = start;
      target = parser.findRenameTarget() ?? original;
      this.delete(original.database, original.name);
      return [tableChange('ALTER', target, original, false)];
    }
  }

  private alteredTable(parser: DdlParser, table: SchemaChangeTable): SchemaChangeTable {
    if (parser.atEnd()) return table;
    const start = parser.position;
    let edit = this.tableEdit(parser, table, table.defaultCharsetName ?? 'utf8mb4');
    if (edit.charset !== table.defaultCharsetName) {
      // A new default character set also applies to the columns that the statement adds before naming it.
      parser.position = start;
      edit = this.tableEdit(parser, table, edit.charset);
    }
    return edit.build(this.options.includeComments);
  }

  private tableEdit(parser: DdlParser, table: SchemaChangeTable, charset: string): TableEdit {
    const edit = new TableEdit(table, charset);
    do {
      this.alterOperation(parser, edit);
    } while (parser.acceptSymbol(','));
    if (!parser.atEnd() && !parser.accept('PARTITION')) throw new UnsupportedDdlError(parser.describe());
    return edit;
  }

  private alterOperation(parser: DdlParser, edit: TableEdit): void {
    const context = this.columnContext(edit.charset);
    if (parser.accept('ADD')) {
      const key = parser.primaryKeyDefinition();
      if (key !== null) {
        edit.primaryKey = key;
        return;
      }
      if (parser.isTableConstraint() || ['PARTITION', 'SYSTEM', 'PERIOD'].includes(parser.peekWord() ?? '')) {
        parser.skipDefinition();
        return;
      }
      parser.accept('COLUMN');
      const ifNotExists = parser.acceptIfNotExists();
      const add = (): void => {
        const name = parser.name();
        const column = parser.columnDefinition(context, name);
        const position = parser.columnPosition();
        if (ifNotExists && edit.has(name)) return;
        edit.changes.push({ column, position });
      };
      if (parser.acceptSymbol('(')) {
        do {
          const constraintKey = parser.primaryKeyDefinition();
          if (constraintKey !== null) edit.primaryKey = constraintKey;
          else if (parser.isTableConstraint()) parser.skipDefinition();
          else add();
        } while (parser.acceptSymbol(','));
        parser.expectSymbol(')');
      } else {
        add();
      }
      return;
    }
    if (parser.accept('CHANGE') || parser.accept('MODIFY')) {
      const rename = parser.previousWord() === 'CHANGE';
      parser.accept('COLUMN');
      const ifExists = parser.acceptIfExists();
      const previousName = parser.name();
      const column = parser.columnDefinition(context, rename ? parser.name() : previousName);
      const position = parser.columnPosition();
      if (ifExists && !edit.has(previousName)) return;
      edit.requireColumn(previousName);
      edit.changes.push({ column, previousName, position });
      return;
    }
    if (parser.accept('DROP')) {
      if (parser.accept('PRIMARY')) {
        parser.expect('KEY');
        edit.primaryKey = [];
        return;
      }
      if (['INDEX', 'KEY', 'FOREIGN', 'CHECK', 'CONSTRAINT', 'PARTITION', 'SYSTEM', 'PERIOD'].includes(parser.peekWord() ?? '')) {
        parser.skipDefinition();
        return;
      }
      parser.accept('COLUMN');
      const ifExists = parser.acceptIfExists();
      const name = parser.name();
      if (!parser.accept('RESTRICT')) parser.accept('CASCADE');
      if (ifExists && !edit.has(name)) return;
      edit.requireColumn(name);
      edit.dropped.add(name.toLowerCase());
      return;
    }
    if (parser.accept('RENAME')) {
      if (parser.accept('COLUMN')) {
        parser.acceptIfExists();
        const previousName = parser.name();
        parser.expect('TO');
        edit.renamed.set(previousName.toLowerCase(), parser.name());
        edit.requireColumn(previousName);
        return;
      }
      if (['INDEX', 'KEY'].includes(parser.peekWord() ?? '')) {
        parser.skipDefinition();
        return;
      }
      if (!parser.accept('TO') && !parser.accept('AS')) parser.acceptSymbol('=');
      edit.target = parser.tableName();
      return;
    }
    if (parser.accept('ALTER')) {
      if (['INDEX', 'KEY', 'CHECK', 'CONSTRAINT'].includes(parser.peekWord() ?? '')) {
        parser.skipDefinition();
        return;
      }
      parser.accept('COLUMN');
      const name = parser.name();
      edit.requireColumn(name);
      if (parser.accept('DROP')) {
        parser.expect('DEFAULT');
        edit.defaults.set(name.toLowerCase(), null);
        return;
      }
      parser.expect('SET');
      if (parser.accept('VISIBLE') || parser.accept('INVISIBLE')) return;
      parser.expect('DEFAULT');
      edit.defaults.set(name.toLowerCase(), parser.defaultValue(edit.typeOf(name)));
      return;
    }
    if (parser.accept('CONVERT')) {
      parser.expect('TO');
      if (parser.accept('PARTITION') || parser.accept('TABLE')) {
        parser.skipDefinition();
        return;
      }
      const charset = parser.characterSet();
      if (charset === null) throw new UnsupportedDdlError(parser.describe());
      const collation = parser.collation();
      edit.convertTo(collation === null ? charset : charsetOfCollation(collation));
      return;
    }
    const partition = ['PARTITION', 'REMOVE', 'COALESCE', 'REORGANIZE', 'EXCHANGE', 'ANALYZE', 'CHECK', 'OPTIMIZE',
      'REBUILD', 'REPAIR', 'TRUNCATE', 'DISCARD', 'IMPORT'];
    if (partition.includes(parser.peekWord() ?? '')) {
      parser.skipAll();
      return;
    }
    if (['ORDER', 'FORCE', 'DISABLE', 'ENABLE', 'WITH', 'WITHOUT', 'WAIT', 'NOWAIT'].includes(parser.peekWord() ?? '')) {
      if (parser.accept('ORDER')) {
        // ORDER BY takes a comma-separated list and is always the last operation.
        parser.skipAll();
        return;
      }
      parser.skipDefinition();
      return;
    }
    const options = parser.tableOptions();
    if (!options.found) throw new UnsupportedDdlError(parser.describe());
    if (options.charset !== null) edit.charset = options.charset;
    if (options.comment !== null) edit.comment = options.comment;
  }

  private applyDrop(parser: DdlParser): readonly BinlogDdlChange[] {
    parser.next();
    if (parser.accept('TEMPORARY')) return [];
    if (parser.accept('DATABASE') || parser.accept('SCHEMA')) {
      parser.acceptIfExists();
      const database = parser.name();
      this.databaseCharsets.delete(database);
      const tables = this.tablesOf(database);
      for (const table of tables) this.delete(table.database, table.name);
      return [
        { kind: 'database', type: 'DROP', database },
        ...tables.map((table) => tableChange('DROP', { database, name: table.name }, undefined, true)),
      ];
    }
    if (!parser.accept('TABLE') && !parser.accept('TABLES')) return [];
    parser.acceptIfExists();
    const changes: BinlogDdlChange[] = [];
    do {
      const target = parser.tableName();
      this.delete(target.database, target.name);
      changes.push(tableChange('DROP', target, undefined, true));
    } while (parser.acceptSymbol(','));
    return Object.freeze(changes);
  }

  private applyRename(parser: DdlParser): readonly BinlogDdlChange[] {
    parser.next();
    if (!parser.accept('TABLE') && !parser.accept('TABLES')) return [];
    parser.acceptIfExists();
    const changes: BinlogDdlChange[] = [];
    do {
      const previous = parser.tableName();
      if (parser.accept('WAIT')) parser.next();
      else parser.accept('NOWAIT');
      parser.expect('TO');
      const target = parser.tableName();
      const table = this.get(previous.database, previous.name);
      this.delete(previous.database, previous.name);
      if (table !== undefined) this.set(Object.freeze({ ...table, ...target }));
      changes.push(tableChange('ALTER', target, previous, table !== undefined));
    } while (parser.acceptSymbol(','));
    return Object.freeze(changes);
  }

  private derive(target: BinlogTableName, create: () => SchemaChangeTable): boolean {
    try {
      this.set(create());
      return true;
    } catch (error) {
      if (!(error instanceof UnsupportedDdlError)) throw error;
      this.delete(target.database, target.name);
      return false;
    }
  }

  private columnContext(charset: string): ColumnContext {
    return { charset, explicitTimestampDefaults: this.options.explicitTimestampDefaults ?? true };
  }
}

export function tableKey(database: string, table: string): string {
  return database + '\u0000' + table;
}

function tableChange(
  type: 'CREATE' | 'ALTER' | 'DROP',
  target: BinlogTableName,
  previous: BinlogTableName | undefined,
  resolved: boolean,
): BinlogDdlChange {
  const renamed = previous !== undefined &&
    (previous.database !== target.database || previous.name !== target.name);
  return { kind: 'table', type, ...target, ...(renamed ? { previous } : {}), resolved };
}

interface ColumnContext {
  readonly charset: string;
  readonly explicitTimestampDefaults: boolean;
}

interface ParsedColumn {
  readonly name: string;
  readonly columnType: string;
  readonly charsetName: string | null;
  readonly optional: boolean;
  readonly autoIncremented: boolean;
  readonly generated: boolean;
  readonly comment: string;
  readonly defaultValueExpression: string | null;
  readonly primaryKey: boolean;
}

type ColumnPosition = 'first' | { readonly after: string } | null;

function buildTable(
  target: BinlogTableName,
  columns: readonly ParsedColumn[],
  primaryKey: readonly string[],
  charset: string,
  comment: string | null,
): SchemaChangeTable {
  const inlineKey = columns.filter((column) => column.primaryKey).map((column) => column.name);
  const keyNames = (inlineKey.length > 0 ? inlineKey : primaryKey).map((name) =>
    columns.find((column) => column.name.toLowerCase() === name.toLowerCase())?.name ?? name);
  return Object.freeze({
    database: target.database,
    name: target.name,
    defaultCharsetName: charset,
    primaryKeyColumnNames: Object.freeze(keyNames),
    columns: Object.freeze(columns.map((column, index) => binlogColumn({
      ...column,
      optional: column.optional && !keyNames.includes(column.name),
      comment: comment === null ? null : column.comment,
    }, index + 1))),
    comment,
  });
}

/** Collects the operations of one ALTER TABLE and applies them the way the server does: all against the old table. */
class TableEdit {
  charset: string;
  comment: string;
  primaryKey: readonly string[] | null = null;
  target: BinlogTableName;
  readonly dropped = new Set<string>();
  readonly renamed = new Map<string, string>();
  readonly defaults = new Map<string, string | null>();
  readonly changes: { column: ParsedColumn; previousName?: string; position: ColumnPosition }[] = [];
  private readonly columns: ParsedColumn[];

  constructor(private readonly table: SchemaChangeTable, charset: string) {
    this.charset = charset;
    this.comment = table.comment ?? '';
    this.target = { database: table.database, name: table.name };
    this.columns = table.columns.map(parsedColumn);
  }

  has(name: string): boolean {
    return this.columns.some((column) => column.name.toLowerCase() === name.toLowerCase()) ||
      this.changes.some(({ column }) => column.name.toLowerCase() === name.toLowerCase());
  }

  typeOf(name: string): string {
    const column = this.columns.find((candidate) => candidate.name.toLowerCase() === name.toLowerCase());
    return mysqlDataTypeName(column?.columnType ?? '');
  }

  requireColumn(name: string): void {
    if (!this.has(name)) throw new UnsupportedDdlError(`unknown column ${name}`);
  }

  convertTo(charset: string): void {
    this.charset = charset;
    for (const [index, column] of this.columns.entries()) {
      const typeName = mysqlDataTypeName(column.columnType);
      if (!isCharacterType(typeName)) continue;
      const limit = largeObjectBytes(typeName);
      const growth = charsetMaxBytes(charset) / charsetMaxBytes(column.charsetName);
      this.columns[index] = {
        ...column,
        charsetName: charset,
        columnType: limit === null || growth <= 1 ? column.columnType : largeObjectType('text', limit * growth),
      };
    }
  }

  build(includeComments: boolean): SchemaChangeTable {
    const output: ParsedColumn[] = [];
    const names = new Map<string, string>();
    for (const column of this.columns) {
      const key = column.name.toLowerCase();
      if (this.dropped.has(key)) continue;
      const change = this.changes.find(({ previousName }) => previousName?.toLowerCase() === key);
      if (change !== undefined) {
        names.set(key, change.column.name);
        if (change.position === null) output.push(change.column);
        continue;
      }
      const name = this.renamed.get(key) ?? column.name;
      names.set(key, name);
      output.push({
        ...column,
        name,
        defaultValueExpression: this.defaults.has(key) ? this.defaults.get(key)! : column.defaultValueExpression,
      });
    }
    for (const { column, previousName, position } of this.changes) {
      if (position === null) {
        if (previousName === undefined) output.push(column);
      } else if (position === 'first') {
        output.unshift(column);
      } else {
        const index = output.findIndex(({ name }) => name.toLowerCase() === position.after.toLowerCase());
        if (index < 0) throw new UnsupportedDdlError(`unknown column ${position.after}`);
        output.splice(index + 1, 0, column);
      }
    }
    const duplicate = output.find(({ name }, index) =>
      output.findIndex((column) => column.name.toLowerCase() === name.toLowerCase()) !== index);
    // The definition this statement is applied to was not the one the server had.
    if (duplicate !== undefined) throw new UnsupportedDdlError(`column ${duplicate.name} already exists`);
    const primaryKey = this.primaryKey ?? this.table.primaryKeyColumnNames
      .map((name) => names.get(name.toLowerCase())).filter((name): name is string => name !== undefined);
    return buildTable(this.target, output, primaryKey, this.charset, includeComments ? this.comment : null);
  }
}

function parsedColumn(column: SchemaChangeColumn): ParsedColumn {
  return {
    name: column.name,
    columnType: column.typeExpression ?? column.typeName,
    charsetName: column.charsetName ?? null,
    optional: column.optional ?? true,
    autoIncremented: column.autoIncremented ?? false,
    generated: column.generated ?? false,
    comment: column.comment ?? '',
    defaultValueExpression: column.defaultValueExpression ?? null,
    primaryKey: false,
  };
}

const TYPE_ALIASES: Readonly<Record<string, string>> = {
  INT1: 'tinyint', INT2: 'smallint', INT3: 'mediumint', INT4: 'int', INT8: 'bigint', MIDDLEINT: 'mediumint', INTEGER: 'int',
  DEC: 'decimal', NUMERIC: 'decimal', FIXED: 'decimal', NUMBER: 'decimal', FLOAT4: 'float', FLOAT8: 'double', REAL: 'double',
  CHARACTER: 'char', VARCHARACTER: 'varchar', VARCHAR2: 'varchar', GEOMETRYCOLLECTION: 'geomcollection',
};

const ZEROFILL_WIDTHS: Readonly<Record<string, number>> = { tinyint: 3, smallint: 5, mediumint: 8, int: 10, bigint: 20 };

class DdlParser {
  position = 0;

  constructor(
    private readonly tokens: readonly DdlToken[],
    readonly defaultDatabase: string,
    private readonly lowerCaseNames: boolean,
  ) {}

  atEnd(): boolean {
    return this.position >= this.tokens.length;
  }

  describe(): string {
    return this.atEnd() ? 'end of statement' : this.tokens.slice(this.position, this.position + 3).map(({ text }) => text).join(' ');
  }

  next(): DdlToken {
    const token = this.tokens[this.position++];
    if (token === undefined) throw new UnsupportedDdlError('end of statement');
    return token;
  }

  wordAt(offset: number): string | null {
    const token = this.tokens[this.position + offset];
    return token?.kind === 'word' ? token.text.toUpperCase() : null;
  }

  peekWord(): string | null {
    return this.wordAt(0);
  }

  previousWord(): string | null {
    return this.wordAt(-1);
  }

  accept(word: string): boolean {
    if (this.peekWord() !== word) return false;
    this.position++;
    return true;
  }

  expect(word: string): void {
    if (!this.accept(word)) throw new UnsupportedDdlError(this.describe());
  }

  isSymbol(symbol: string): boolean {
    const token = this.tokens[this.position];
    return token?.kind === 'symbol' && token.text === symbol;
  }

  acceptSymbol(symbol: string): boolean {
    if (!this.isSymbol(symbol)) return false;
    this.position++;
    return true;
  }

  expectSymbol(symbol: string): void {
    if (!this.acceptSymbol(symbol)) throw new UnsupportedDdlError(this.describe());
  }

  acceptIfNotExists(): boolean {
    if (this.wordAt(0) !== 'IF' || this.wordAt(1) !== 'NOT' || this.wordAt(2) !== 'EXISTS') return false;
    this.position += 3;
    return true;
  }

  acceptIfExists(): boolean {
    if (this.wordAt(0) !== 'IF' || this.wordAt(1) !== 'EXISTS') return false;
    this.position += 2;
    return true;
  }

  name(): string {
    const token = this.next();
    if (token.kind !== 'word' && token.kind !== 'name') throw new UnsupportedDdlError(token.text);
    return token.text;
  }

  tableName(): BinlogTableName {
    const first = this.name();
    const parts = this.acceptSymbol('.') ? [first, this.name()] : [this.defaultDatabase, first];
    const [database, name] = this.lowerCaseNames ? parts.map((part) => part.toLowerCase()) : parts;
    return { database: database!, name: name! };
  }

  string(): string {
    const token = this.next();
    if (token.kind !== 'string') throw new UnsupportedDdlError(token.text);
    let value = token.text;
    // Adjacent literals form one string.
    while (this.tokens[this.position]?.kind === 'string') value += this.next().text;
    return value;
  }

  private integer(): number {
    const token = this.next();
    if (token.kind !== 'number' || !/^\d+$/.test(token.text)) throw new UnsupportedDdlError(token.text);
    return Number(token.text);
  }

  skipAll(): void {
    this.position = this.tokens.length;
  }

  /** Skips to the end of the open parenthesis. */
  skipParentheses(): void {
    let depth = 1;
    while (depth > 0) {
      const token = this.next();
      if (token.kind !== 'symbol') continue;
      if (token.text === '(') depth++;
      else if (token.text === ')') depth--;
    }
  }

  /** Skips to the comma or parenthesis that ends the current definition. */
  skipDefinition(): void {
    while (!this.atEnd() && !this.isSymbol(',') && !this.isSymbol(')')) {
      if (this.acceptSymbol('(')) this.skipParentheses();
      else this.position++;
    }
  }

  isTableConstraint(): boolean {
    const word = this.peekWord();
    if (word === 'PERIOD') return this.wordAt(1) === 'FOR';
    return word !== null &&
      ['INDEX', 'KEY', 'FULLTEXT', 'SPATIAL', 'UNIQUE', 'CONSTRAINT', 'PRIMARY', 'FOREIGN', 'CHECK'].includes(word);
  }

  primaryKeyDefinition(): readonly string[] | null {
    const start = this.position;
    if (this.accept('CONSTRAINT') && this.peekWord() !== 'PRIMARY') this.next();
    if (!this.accept('PRIMARY')) {
      this.position = start;
      return null;
    }
    this.expect('KEY');
    while (!this.isSymbol('(')) this.next();
    this.expectSymbol('(');
    const names: string[] = [];
    do {
      names.push(this.name());
      this.skipDefinition();
    } while (this.acceptSymbol(','));
    this.expectSymbol(')');
    this.skipDefinition();
    return names;
  }

  columnPosition(): ColumnPosition {
    if (this.accept('FIRST')) return 'first';
    return this.accept('AFTER') ? { after: this.name() } : null;
  }

  characterSet(): string | null {
    if (this.wordAt(0) === 'CHARSET') this.position++;
    else if (this.wordAt(0) === 'CHARACTER' && this.wordAt(1) === 'SET') this.position += 2;
    else if (this.wordAt(0) === 'CHAR' && this.wordAt(1) === 'SET') this.position += 2;
    else return null;
    this.acceptSymbol('=');
    return canonicalCharset(this.nameOrString());
  }

  collation(): string | null {
    if (!this.accept('COLLATE')) return null;
    this.acceptSymbol('=');
    return this.nameOrString();
  }

  private nameOrString(): string {
    return this.tokens[this.position]?.kind === 'string' ? this.string() : this.name();
  }

  atDatabaseOption(): boolean {
    return ['DEFAULT', 'CHARACTER', 'CHARSET', 'COLLATE', 'ENCRYPTION', 'READ', 'COMMENT'].includes(this.peekWord() ?? '');
  }

  databaseCharset(): string | null {
    return this.tableOptions().charset;
  }

  /** Reads table options up to the next comma, keeping the ones that matter to the definition. */
  tableOptions(): { charset: string | null; comment: string | null; found: boolean; fromQuery: boolean } {
    const start = this.position;
    let charset: string | null = null;
    let comment: string | null = null;
    let fromQuery = false;
    while (!this.atEnd()) {
      const nextCharset = this.characterSet();
      if (nextCharset !== null) {
        charset = nextCharset;
        continue;
      }
      const collation = this.collation();
      if (collation !== null) {
        charset = charsetOfCollation(collation);
        continue;
      }
      if (this.wordAt(0) === 'COMMENT') {
        this.position++;
        this.acceptSymbol('=');
        comment = this.string();
        continue;
      }
      if (['SELECT', 'TABLE', 'VALUES'].includes(this.peekWord() ?? '')) {
        fromQuery = true;
        this.skipAll();
        break;
      }
      if (this.peekWord() === 'PARTITION') {
        this.skipAll();
        break;
      }
      // CREATE TABLE allows commas between options; in ALTER TABLE a comma starts the next operation.
      if (this.isSymbol(',') || this.isSymbol(')')) break;
      if (this.acceptSymbol('(')) this.skipParentheses();
      else this.position++;
    }
    return { charset, comment, found: this.position > start, fromQuery };
  }

  findRenameTarget(): BinlogTableName | null {
    while (!this.atEnd()) {
      if (this.accept('RENAME')) {
        if (['COLUMN', 'INDEX', 'KEY'].includes(this.peekWord() ?? '')) continue;
        if (!this.accept('TO')) this.accept('AS');
        return this.tableName();
      }
      if (this.acceptSymbol('(')) this.skipParentheses();
      else this.position++;
    }
    return null;
  }

  columnDefinition(context: ColumnContext, name: string): ParsedColumn {
    const type = this.columnType();
    let charset = type.charset;
    let collation: string | null = null;
    let nullable: boolean | null = type.serial ? false : null;
    let autoIncremented = type.serial;
    let generated = false;
    let comment = '';
    let defaultValueExpression: string | null = null;
    let hasDefault = false;
    let primaryKey = false;

    for (;;) {
      const nextCharset = this.characterSet();
      if (nextCharset !== null) {
        charset = nextCharset;
        continue;
      }
      const nextCollation = this.collation();
      if (nextCollation !== null) {
        collation = nextCollation;
        continue;
      }
      const word = this.peekWord();
      if (word === null) {
        if (this.atEnd() || this.isSymbol(',') || this.isSymbol(')')) break;
        throw new UnsupportedDdlError(this.describe());
      }
      if (word === 'FIRST' || word === 'AFTER') break;
      this.position++;
      switch (word) {
        case 'NOT':
          if (this.accept('ENFORCED')) break;
          this.expect('NULL');
          nullable = false;
          break;
        case 'NULL': nullable = true; break;
        case 'DEFAULT':
          defaultValueExpression = this.defaultValue(mysqlDataTypeName(type.columnType));
          hasDefault = true;
          break;
        case 'ON':
          this.expect('UPDATE');
          this.skipFunction();
          break;
        case 'AUTO_INCREMENT':
          autoIncremented = true;
          nullable = false;
          break;
        case 'UNIQUE': this.accept('KEY'); break;
        case 'PRIMARY':
          this.expect('KEY');
          primaryKey = true;
          break;
        case 'KEY': primaryKey = true; break;
        case 'COMMENT': comment = this.string(); break;
        case 'COLUMN_FORMAT':
        case 'STORAGE': this.next(); break;
        case 'ENGINE_ATTRIBUTE':
        case 'SECONDARY_ENGINE_ATTRIBUTE':
        case 'REF_SYSTEM_ID':
        case 'SRID':
          this.acceptSymbol('=');
          this.next();
          break;
        case 'GENERATED': this.expect('ALWAYS'); break;
        case 'AS':
          if (this.accept('ROW')) {
            this.next();
          } else {
            this.expectSymbol('(');
            this.skipParentheses();
          }
          generated = true;
          break;
        case 'CONSTRAINT':
          if (this.peekWord() !== 'CHECK') this.next();
          break;
        case 'CHECK':
          this.expectSymbol('(');
          this.skipParentheses();
          break;
        case 'REFERENCES': this.skipReference(); break;
        case 'WITH':
        case 'WITHOUT':
          this.expect('SYSTEM');
          this.expect('VERSIONING');
          break;
        case 'COMPRESSED':
          if (this.acceptSymbol('=')) this.next();
          break;
        case 'ASCII': charset = 'latin1'; break;
        case 'UNICODE': charset = 'ucs2'; break;
        case 'BYTE': charset = 'binary'; break;
        case 'BINARY':
        case 'VIRTUAL':
        case 'STORED':
        case 'PERSISTENT':
        case 'VISIBLE':
        case 'INVISIBLE':
        case 'ENFORCED': break;
        default: throw new UnsupportedDdlError(word);
      }
    }

    if (collation !== null) charset = charsetOfCollation(collation);
    let columnType = type.columnType;
    const typeName = mysqlDataTypeName(columnType);
    let charsetName = isCharacterType(typeName) ? charset ?? context.charset : null;
    if (charsetName === 'binary' && typeName !== 'enum' && typeName !== 'set') {
      columnType = columnType.replace(/^varchar/, 'varbinary').replace(/^char/, 'binary').replace(/text/, 'blob');
      charsetName = null;
    } else if (charsetName !== null && type.size !== null) {
      const bytes = type.size * charsetMaxBytes(charsetName);
      if (typeName === 'text') columnType = largeObjectType('text', bytes);
      else if (typeName === 'varchar' && bytes > 65_535) columnType = largeObjectType('text', bytes);
    }
    if (typeName === 'timestamp' && !context.explicitTimestampDefaults && nullable === null) nullable = false;
    if (primaryKey) nullable = false;
    return {
      name,
      columnType,
      charsetName,
      optional: nullable ?? true,
      autoIncremented,
      generated,
      comment,
      defaultValueExpression: hasDefault ? defaultValueExpression : null,
      primaryKey,
    };
  }

  /** Reads a type and prints it the way INFORMATION_SCHEMA does. */
  private columnType(): { columnType: string; charset: string | null; size: number | null; serial: boolean } {
    const plain = (columnType: string, charset: string | null = null, size: number | null = null) =>
      ({ columnType, charset, size, serial: false });
    let word = this.next();
    if (word.kind !== 'word') throw new UnsupportedDdlError(word.text);
    let national = false;
    if (word.text.toUpperCase() === 'NATIONAL') {
      national = true;
      word = this.next();
    }
    let keyword = word.text.toUpperCase();
    if (keyword === 'NCHAR' || keyword === 'NVARCHAR') {
      national = true;
      keyword = keyword.slice(1);
    }
    if (keyword === 'SERIAL') return { columnType: 'bigint unsigned', charset: null, size: null, serial: true };
    if (keyword === 'BOOL' || keyword === 'BOOLEAN') return plain('tinyint(1)');
    if (keyword === 'LONG') {
      if (this.accept('VARBINARY')) return plain('mediumblob');
      if (!this.accept('VARCHAR') && this.accept('CHAR')) this.expect('VARYING');
      return plain('mediumtext');
    }
    let typeName = TYPE_ALIASES[keyword] ?? keyword.toLowerCase();
    if (typeName === 'double') this.accept('PRECISION');
    if (typeName === 'char' && this.accept('VARYING')) typeName = 'varchar';

    switch (typeName) {
      case 'tinyint':
      case 'smallint':
      case 'mediumint':
      case 'int':
      case 'bigint': {
        const [width] = this.typeArguments();
        const type = this.numericType(width === undefined ? typeName : `${typeName}(${width})`);
        return plain(width === undefined && type.endsWith('zerofill')
          ? type.replace(typeName, `${typeName}(${ZEROFILL_WIDTHS[typeName]})`)
          : type);
      }
      case 'decimal': {
        const [precision = 10, scale = 0] = this.typeArguments();
        return plain(this.numericType(`decimal(${precision},${scale})`));
      }
      case 'float':
      case 'double': {
        const [precision, scale] = this.typeArguments();
        if (precision === undefined) return plain(this.numericType(typeName));
        if (scale === undefined) return plain(this.numericType(typeName === 'double' || precision > 24 ? 'double' : 'float'));
        return plain(this.numericType(`${typeName}(${precision},${scale})`));
      }
      case 'bit': return plain(`bit(${this.typeArguments()[0] ?? 1})`);
      case 'year':
        this.typeArguments();
        return plain('year');
      case 'datetime':
      case 'timestamp':
      case 'time': {
        const precision = this.typeArguments()[0] ?? 0;
        return plain(precision === 0 ? typeName : `${typeName}(${precision})`);
      }
      case 'char':
      case 'binary': return plain(`${typeName}(${this.typeArguments()[0] ?? 1})`, national ? 'utf8mb3' : null);
      case 'varchar':
      case 'varbinary': {
        const size = this.typeArguments()[0];
        if (size === undefined) throw new UnsupportedDdlError(`${typeName} without a length`);
        if (typeName === 'varbinary' && size > 65_535) return plain(largeObjectType('blob', size));
        return plain(`${typeName}(${size})`, national ? 'utf8mb3' : null, size);
      }
      case 'blob': {
        const size = this.typeArguments()[0];
        return plain(size === undefined ? 'blob' : largeObjectType('blob', size));
      }
      case 'text': return plain('text', null, this.typeArguments()[0] ?? null);
      case 'enum':
      case 'set': {
        this.expectSymbol('(');
        const values: string[] = [];
        do {
          // The server drops trailing spaces from members.
          values.push(this.string().replace(/ +$/, '').replaceAll("'", "''"));
        } while (this.acceptSymbol(','));
        this.expectSymbol(')');
        return plain(`${typeName}('${values.join("','")}')`);
      }
      case 'vector': return plain(`vector(${this.typeArguments()[0] ?? 2048})`);
      case 'date':
      case 'json':
      case 'uuid':
      case 'inet4':
      case 'inet6':
      case 'tinyblob':
      case 'mediumblob':
      case 'longblob':
      case 'tinytext':
      case 'mediumtext':
      case 'longtext':
      case 'geometry':
      case 'point':
      case 'linestring':
      case 'polygon':
      case 'multipoint':
      case 'multilinestring':
      case 'multipolygon':
      case 'geomcollection': return plain(typeName);
      default: throw new UnsupportedDdlError(keyword);
    }
  }

  private typeArguments(): readonly number[] {
    if (!this.acceptSymbol('(')) return [];
    const values = [this.integer()];
    while (this.acceptSymbol(',')) values.push(this.integer());
    this.expectSymbol(')');
    return values;
  }

  private numericType(base: string): string {
    let unsigned = false;
    let zerofill = false;
    for (;;) {
      if (this.accept('UNSIGNED')) unsigned = true;
      else if (this.accept('ZEROFILL')) zerofill = true;
      else if (!this.accept('SIGNED')) break;
    }
    return base + (unsigned || zerofill ? ' unsigned' : '') + (zerofill ? ' zerofill' : '');
  }

  /** Reads a default; an expression, which has no fixed value, gives null. */
  defaultValue(typeName: string): string | null {
    const token = this.tokens[this.position];
    if (token === undefined) throw new UnsupportedDdlError('end of statement');
    if (token.kind === 'string') {
      const value = this.string();
      // A BIT column takes a string as bytes and a number as a number.
      return typeName === 'bit' && value.length > 0 ? `0x${Buffer.from(value, 'utf8').toString('hex')}` : value;
    }
    if (token.kind === 'number') return this.next().text;
    if (this.isSymbol('+') || this.isSymbol('-')) {
      const sign = this.next().text;
      const number = this.next();
      if (number.kind !== 'number') throw new UnsupportedDdlError(number.text);
      return (sign === '-' ? '-' : '') + number.text;
    }
    if (this.acceptSymbol('(')) {
      this.skipParentheses();
      return null;
    }
    if (token.kind !== 'word') throw new UnsupportedDdlError(token.text);
    const word = token.text.toUpperCase();
    const literal = this.tokens[this.position + 1];
    if (literal?.kind === 'string' && (word === 'B' || word === 'X' || word === 'N' || word.startsWith('_'))) {
      this.position++;
      const value = this.string();
      if (word === 'B') return `b'${value}'`;
      return word === 'X' ? `0x${value.toUpperCase()}` : value;
    }
    if (/^0X[0-9A-F]+$/.test(word) || /^0B[01]+$/.test(word)) {
      this.position++;
      return word.startsWith('0X') ? `0x${word.slice(2)}` : `b'${word.slice(2)}'`;
    }
    if (word === 'NULL') {
      this.position++;
      return null;
    }
    if (word === 'TRUE' || word === 'FALSE') {
      this.position++;
      return word === 'TRUE' ? '1' : '0';
    }
    const precision = this.skipFunction();
    return ['CURRENT_TIMESTAMP', 'NOW', 'LOCALTIME', 'LOCALTIMESTAMP'].includes(word)
      ? 'CURRENT_TIMESTAMP' + (precision === null ? '' : `(${precision})`)
      : null;
  }

  /** Skips a function with optional arguments and returns its argument when that is a single number. */
  private skipFunction(): string | null {
    this.next();
    if (!this.acceptSymbol('(')) return null;
    const argument = this.tokens[this.position];
    const start = this.position;
    this.skipParentheses();
    return argument?.kind === 'number' && this.position === start + 2 ? argument.text : null;
  }

  private skipReference(): void {
    this.tableName();
    if (this.acceptSymbol('(')) this.skipParentheses();
    for (;;) {
      if (this.accept('MATCH')) {
        this.next();
      } else if (this.wordAt(0) === 'ON' && (this.wordAt(1) === 'DELETE' || this.wordAt(1) === 'UPDATE')) {
        this.position += 2;
        const action = this.next().text.toUpperCase();
        if (action === 'SET' || action === 'NO') this.next();
      } else {
        return;
      }
    }
  }
}

function canonicalCharset(charset: string): string {
  const name = charset.toLowerCase();
  return name === 'utf8' ? 'utf8mb3' : name;
}

function charsetOfCollation(collation: string): string {
  return canonicalCharset(collation.split('_', 1)[0]!);
}

const WORD = /[\p{L}\p{N}_$\u0080-\uffff]+/uy;
const NUMBER = /(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?(?![\p{L}\p{N}_$])/uy;
const STRING_ESCAPES: Readonly<Record<string, string>> = { 0: '\0', b: '\b', n: '\n', r: '\r', t: '\t', Z: '\x1a' };

function tokenizeDdl(sql: string): readonly DdlToken[] {
  const tokens: DdlToken[] = [];
  let index = 0;
  let conditionalComment = false;
  const match = (pattern: RegExp): string | null => {
    pattern.lastIndex = index;
    return pattern.exec(sql)?.[0] ?? null;
  };
  while (index < sql.length) {
    const char = sql[index]!;
    if (/\s/.test(char)) {
      index++;
      continue;
    }
    if (char === '#' || (char === '-' && sql[index + 1] === '-' && /^\s?$/.test(sql[index + 2] ?? ''))) {
      while (index < sql.length && sql[index] !== '\n') index++;
      continue;
    }
    if (char === '/' && sql[index + 1] === '*') {
      // The server executes the contents of /*!80000 ... */ and /*M! ... */.
      const conditional = /^\/\*M?!\d*/.exec(sql.slice(index, index + 16));
      if (conditional !== null) {
        index += conditional[0].length;
        conditionalComment = true;
        continue;
      }
      const end = sql.indexOf('*/', index + 2);
      index = end < 0 ? sql.length : end + 2;
      continue;
    }
    if (conditionalComment && char === '*' && sql[index + 1] === '/') {
      index += 2;
      conditionalComment = false;
      continue;
    }
    if (char === '`' || char === '"' || char === "'") {
      index++;
      let value = '';
      let closed = false;
      while (index < sql.length) {
        const next = sql[index++]!;
        if (next === '\\' && char !== '`' && index < sql.length) {
          const escaped = sql[index++]!;
          value += STRING_ESCAPES[escaped] ?? (escaped === '%' || escaped === '_' ? '\\' + escaped : escaped);
        } else if (next !== char) {
          value += next;
        } else if (sql[index] === char) {
          value += char;
          index++;
        } else {
          closed = true;
          break;
        }
      }
      if (!closed) break;
      // Double quotes hold a string unless the session used ANSI_QUOTES, where they hold a name.
      const isName = char === '`' || (char === '"' && isNamePosition(tokens));
      tokens.push({ kind: isName ? 'name' : 'string', text: value });
      continue;
    }
    // A digit after a dot continues a qualified name rather than starting a number.
    const number = tokens.at(-1)?.text === '.' ? null : match(NUMBER);
    if (number !== null) {
      tokens.push({ kind: 'number', text: number });
      index += number.length;
      continue;
    }
    const word = match(WORD);
    if (word !== null) {
      tokens.push({ kind: 'word', text: word });
      index += word.length;
      continue;
    }
    if (char !== ';') tokens.push({ kind: 'symbol', text: char });
    index++;
  }
  return tokens;
}

function isNamePosition(tokens: readonly DdlToken[]): boolean {
  const previous = tokens.at(-1);
  if (previous === undefined) return false;
  if (previous.kind === 'symbol') {
    if (previous.text === '.') return true;
    if (previous.text !== '(' && previous.text !== ',') return false;
    // Inside ENUM(...) and SET(...) a double-quoted value is a member.
    for (let index = tokens.length - 1; index >= 0; index--) {
      const token = tokens[index]!;
      if (token.kind === 'symbol' && token.text === '(') {
        const before = tokens[index - 1];
        return !(before?.kind === 'word' && /^(?:enum|set)$/i.test(before.text));
      }
      if (token.kind !== 'string' && !(token.kind === 'symbol' && token.text === ',')) return true;
    }
    return true;
  }
  return previous.kind === 'word' && ['TABLE', 'EXISTS', 'COLUMN', 'ADD', 'DROP', 'MODIFY', 'CHANGE', 'AFTER', 'TO', 'AS',
    'RENAME', 'LIKE', 'REFERENCES', 'KEY', 'INDEX', 'DATABASE', 'SCHEMA', 'ALTER', 'CONSTRAINT'].includes(previous.text.toUpperCase());
}
