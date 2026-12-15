import {deepFreeze} from '../../../../replicache/src/frozen-json.ts';
import {hasOwn} from '../../../../shared/src/has-own.ts';
import {deepEqual} from '../../../../shared/src/json.ts';
import {assignProperty} from '../../../../shared/src/objects.ts';
import {
  promiseFalse,
  promiseTrue,
  promiseVoid,
} from '../../../../shared/src/resolved-promises.ts';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import type {
  PrimaryKey,
  PrimaryKeyValue,
  PrimaryKeyValueRecord,
} from '../../../../zero-protocol/src/primary-key.ts';
import type {TableSchema} from '../../../../zero-schema/src/table-schema.ts';
import {
  valueTypeOf,
  type SchemaValue,
} from '../../../../zero-types/src/schema-value.ts';
import {isAggregateTableName} from '../../../../zql/src/builder/builder.ts';
import {
  AGGREGATE_PAYLOAD_COLUMNS,
  AGGREGATE_VALUE_COLUMN,
} from '../../../../zql/src/ivm/aggregate.ts';
import type {MemorySource} from '../../../../zql/src/ivm/memory-source.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeEdit,
  makeSourceChangeRemove,
} from '../../../../zql/src/ivm/source.ts';
import {consume} from '../../../../zql/src/ivm/stream.ts';
import {aggregateRowKeyColumns, ROW_VERSION_COLUMN} from '../aggregate-rows.ts';
import type {
  AggregateRow,
  MutationTransaction,
  TableRow,
} from '../client-store.ts';
import type {IVMSourceBranch} from '../ivm-branch.ts';

/** A row cannot be identified: its table is unknown or a key value is bad. */
export class RowKeyError extends Error {
  override readonly name = 'RowKeyError';
}

/** A mutation transaction was used after the run it was made for. */
export class MutationTransactionOverError extends Error {
  override readonly name = 'MutationTransactionOverError';

  constructor() {
    super('The mutation transaction was used after its mutator returned');
  }
}

/**
 * What identifies a row among those of its table: the value of its key
 * column, or for several key columns their values as one string.
 */
export type RowID = PrimaryKeyValue;

/**
 * The key columns of the rows a store holds: the primary key of a table of
 * the client schema, and for a synced aggregate table what
 * `aggregateRowKeyColumns` says.
 */
export class RowKeys {
  readonly #tables: Readonly<Record<string, TableSchema>>;

  constructor(tables: Readonly<Record<string, TableSchema>>) {
    this.#tables = tables;
  }

  /** Whether `table` is a table of the client schema. */
  isSchemaTable(table: string): boolean {
    return hasOwn(this.#tables, table);
  }

  /**
   * The key columns of `row` of `table`. `row` has at least those columns,
   * and if `table` is an aggregate table that is not keyed by `_0_key`, no
   * other columns but those of the aggregate's value.
   */
  columns(table: string, row: Row): readonly string[] {
    if (hasOwn(this.#tables, table)) {
      return this.#tables[table].primaryKey;
    }
    if (isAggregateTableName(table)) {
      return aggregateRowKeyColumns(table, row);
    }
    throw new RowKeyError(`There is no table ${table}`);
  }

  /** Throws when a key value is not a string, a number or a boolean. */
  id(table: string, row: Row): RowID {
    const columns = this.columns(table, row);
    if (columns.length === 1) {
      return keyValue(table, columns[0], row);
    }
    return JSON.stringify(columns.map(column => keyValue(table, column, row)));
  }

  /** `row` with its key columns only. */
  keyOf(table: string, row: Row): PrimaryKeyValueRecord {
    const key: Record<string, PrimaryKeyValue> = {};
    for (const column of this.columns(table, row)) {
      assignProperty(key, column, keyValue(table, column, row));
    }
    return key;
  }
}

function keyValue(table: string, column: string, row: Row): PrimaryKeyValue {
  const value = row[column];
  switch (typeof value) {
    case 'string':
    case 'number':
    case 'boolean':
      return value;
  }
  throw new RowKeyError(
    `The value of key column ${column} of table ${table} is ${
      value === null ? 'null' : typeof value
    }, expected a string, a number or a boolean`,
  );
}

/** Something for each of some rows, by table and {@link RowID}. */
export class RowMap<T> {
  readonly #tables = new Map<string, Map<RowID, T>>();
  #size = 0;

  get size(): number {
    return this.#size;
  }

  get(table: string, id: RowID): T | undefined {
    return this.#tables.get(table)?.get(id);
  }

  has(table: string, id: RowID): boolean {
    return this.#tables.get(table)?.has(id) ?? false;
  }

  set(table: string, id: RowID, value: T): void {
    let rows = this.#tables.get(table);
    if (!rows) {
      rows = new Map();
      this.#tables.set(table, rows);
    }
    if (!rows.has(id)) {
      this.#size++;
    }
    rows.set(id, value);
  }

  *values(): IterableIterator<T> {
    for (const rows of this.#tables.values()) {
      yield* rows.values();
    }
  }

  *entries(): IterableIterator<[table: string, id: RowID, value: T]> {
    for (const [table, rows] of this.#tables) {
      for (const [id, value] of rows) {
        yield [table, id, value];
      }
    }
  }
}

/** The row of `table` in `branch` that has the key of `key`. */
export function readRow(
  branch: IVMSourceBranch,
  table: string,
  key: Row,
): Row | undefined {
  return branch.getSource(table)?.data.get(key);
}

/**
 * Makes the row of `table` in `branch` that is `prev` (or that is not there,
 * when `prev` is `undefined`) `next` (or removes it). Nothing is pushed when
 * the two are equal.
 */
export function writeRow(
  branch: IVMSourceBranch,
  table: string,
  prev: Row | undefined,
  next: Row | undefined,
): void {
  if (next === undefined) {
    if (prev !== undefined) {
      consume(
        sourceFor(branch, table, prev).push(makeSourceChangeRemove(prev)),
      );
    }
  } else if (prev === undefined) {
    consume(sourceFor(branch, table, next).push(makeSourceChangeAdd(next)));
  } else if (prev !== next && !deepEqual(prev, next)) {
    consume(
      sourceFor(branch, table, next).push(makeSourceChangeEdit(next, prev)),
    );
  }
}

/**
 * The source of `table` in `branch`. The source of a relationship
 * aggregate's or a group's table cannot be made from the name, so when the
 * branch has none yet it is made for `row`, as `IVMSourceBranch.advance`
 * makes it.
 */
function sourceFor(
  branch: IVMSourceBranch,
  table: string,
  row: Row,
): MemorySource {
  const source = branch.getSource(table);
  if (source) {
    return source;
  }
  if (!isAggregateTableName(table)) {
    throw new RowKeyError(`There is no table ${table}`);
  }
  return branch.getOrCreateAggregateSource(
    table,
    ...inferAggregateSchema(table, row),
  );
}

/**
 * The schema of an aggregate table as one of its rows shows it. The same as
 * the function of this name in `ivm-branch.ts`, which is not exported.
 */
function inferAggregateSchema(
  table: string,
  row: Row,
): [columns: Record<string, SchemaValue>, primaryKey: PrimaryKey] {
  const columns: Record<string, SchemaValue> = {};
  for (const column of Object.keys(row)) {
    if (column === ROW_VERSION_COLUMN) {
      continue;
    }
    if (AGGREGATE_PAYLOAD_COLUMNS.has(column)) {
      assignProperty(columns, column, {type: 'number', optional: true});
    } else {
      assignProperty(columns, column, {type: valueTypeOf(row[column])});
    }
  }
  if (!hasOwn(columns, AGGREGATE_VALUE_COLUMN)) {
    columns[AGGREGATE_VALUE_COLUMN] = {type: 'number', optional: true};
  }
  const [first, ...rest] = aggregateRowKeyColumns(table, row);
  if (first === undefined) {
    throw new RowKeyError(`A row of table ${table} has no key column`);
  }
  return [columns, [first, ...rest]];
}

/** A row a transaction wrote, with what was there before the transaction. */
export type RowWrite = {
  readonly table: string;
  /** The key columns of the row. */
  readonly key: PrimaryKeyValueRecord;
  readonly before: Row | undefined;
};

export type BranchMutationTransactionInit = {
  /** The branch the mutation reads and writes. */
  readonly branch: IVMSourceBranch;
  readonly keys: RowKeys;
  readonly clientID: string;
  readonly mutationID: number;
  readonly reason: 'optimistic' | 'rebase';
  readonly token: string | undefined;
  readonly isQueryGot: (queryID: string) => boolean;
};

/**
 * The {@link MutationTransaction} of a store whose rows are those of the IVM
 * sources: its rows read and write the sources of one branch, which is a
 * fork made for this one run of the mutation. {@link ivmBranch} is that same
 * branch, so what a row of the transaction writes is there for every query
 * the mutation runs, and there is nothing else to push to it.
 *
 * The transaction keeps, for each row it wrote, what the row was before
 * ({@link writes}). Whoever ran the mutation takes the rows from the branch
 * if the mutator returns, and drops the branch if it throws.
 */
export class BranchMutationTransaction implements MutationTransaction {
  readonly clientID: string;
  readonly mutationID: number;
  readonly reason: 'optimistic' | 'rebase';
  readonly token: string | undefined;
  readonly ivmBranch: IVMSourceBranch;
  /** The rows written so far, in the order they were first written. */
  readonly writes = new RowMap<RowWrite>();

  readonly #keys: RowKeys;
  readonly #isQueryGot: (queryID: string) => boolean;
  #over = false;

  constructor(init: BranchMutationTransactionInit) {
    this.clientID = init.clientID;
    this.mutationID = init.mutationID;
    this.reason = init.reason;
    this.token = init.token;
    this.ivmBranch = init.branch;
    this.#keys = init.keys;
    this.#isQueryGot = init.isQueryGot;
  }

  row(tableName: string, id: Row): TableRow {
    if (!this.#keys.isSchemaTable(tableName)) {
      throw new RowKeyError(`There is no table ${tableName}`);
    }
    return this.#row(tableName, id);
  }

  aggregateRow(tableName: string, key: Row): AggregateRow {
    if (!isAggregateTableName(tableName)) {
      throw new RowKeyError(`${tableName} is not an aggregate table`);
    }
    return this.#row(tableName, key);
  }

  isQueryGot(queryID: string): Promise<boolean> {
    return this.#isQueryGot(queryID) ? promiseTrue : promiseFalse;
  }

  /**
   * Called when the mutator has returned or thrown. A row of the
   * transaction that is used after this throws: the branch may be someone
   * else's by then.
   */
  end(): void {
    this.#over = true;
  }

  #row(table: string, row: Row): BranchRow {
    const keys = this.#keys;
    return new BranchRow(
      {
        branch: this.ivmBranch,
        keys,
        writes: this.writes,
        assertOpen: () => {
          if (this.#over) {
            throw new MutationTransactionOverError();
          }
        },
      },
      table,
      keys.id(table, row),
      keys.keyOf(table, row),
    );
  }
}

type RowContext = {
  readonly branch: IVMSourceBranch;
  readonly keys: RowKeys;
  readonly writes: RowMap<RowWrite>;
  readonly assertOpen: () => void;
};

class BranchRow implements TableRow, AggregateRow {
  readonly #context: RowContext;
  readonly #table: string;
  readonly #id: RowID;
  readonly #key: PrimaryKeyValueRecord;

  constructor(
    context: RowContext,
    table: string,
    id: RowID,
    key: PrimaryKeyValueRecord,
  ) {
    this.#context = context;
    this.#table = table;
    this.#id = id;
    this.#key = key;
  }

  #read(): Row | undefined {
    this.#context.assertOpen();
    return readRow(this.#context.branch, this.#table, this.#key);
  }

  #write(prev: Row | undefined, next: Row | undefined): void {
    const {branch, writes} = this.#context;
    if (!writes.has(this.#table, this.#id)) {
      writes.set(this.#table, this.#id, {
        table: this.#table,
        key: this.#key,
        before: prev,
      });
    }
    writeRow(branch, this.#table, prev, next);
  }

  // Wrapped, so that what a read or a write throws rejects the promise.
  has(): Promise<boolean> {
    try {
      return this.#read() === undefined ? promiseFalse : promiseTrue;
    } catch (e) {
      return Promise.reject(e);
    }
  }

  get(): Promise<Row | undefined> {
    try {
      return Promise.resolve(this.#read());
    } catch (e) {
      return Promise.reject(e);
    }
  }

  set(row: Row): Promise<void> {
    try {
      const prev = this.#read();
      if (this.#context.keys.id(this.#table, row) !== this.#id) {
        throw new RowKeyError(
          `A row of table ${this.#table} was set to a row with another key`,
        );
      }
      // The sources keep the row, so nobody may change it after this.
      deepFreeze(row);
      this.#write(prev, row);
      return promiseVoid;
    } catch (e) {
      return Promise.reject(e);
    }
  }

  delete(): Promise<void> {
    try {
      const prev = this.#read();
      if (prev !== undefined) {
        this.#write(prev, undefined);
      }
      return promiseVoid;
    } catch (e) {
      return Promise.reject(e);
    }
  }

  is(other: AggregateRow): boolean {
    return (
      other instanceof BranchRow &&
      other.#context.branch === this.#context.branch &&
      other.#table === this.#table &&
      other.#id === this.#id
    );
  }
}
