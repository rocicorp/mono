import type {Row} from '../../../zero-protocol/src/data.ts';
import type {MutationResult} from '../../../zero-protocol/src/mutation.ts';
import type {MutationPatch} from '../../../zero-protocol/src/mutations-patch.ts';
import type {QueriesPatchOp} from '../../../zero-protocol/src/queries-patch.ts';
import type {RowPatchOp} from '../../../zero-protocol/src/row-patch.ts';
import type {NullableVersion} from '../../../zero-protocol/src/version.ts';
import type {IVMSourceBranch} from './ivm-branch.ts';

/**
 * A query that became got (the server has sent its complete result) or stopped
 * being got.
 */
export type GotQueryChange = {
  readonly hash: string;
  readonly got: boolean;
};

/**
 * The result of a custom mutation that the server reported, or, when `result`
 * is `undefined`, a reported result that is no longer stored.
 */
export type MutationResultChange = {
  readonly mutationID: number;
  readonly result: MutationResult | undefined;
};

/**
 * One part of a {@link SnapshotUpdate}: what one part of a poke changes, with
 * the names of the client schema.
 *
 * The changes of a part are applied in this order: `desiredQueriesPatches`,
 * client by client in the order of the object's own keys, then
 * `gotQueriesPatch`, then `rowsPatch`, then `mutationsPatch`, and the changes
 * of each list in the order of the list.
 *
 * A `clear`, in whichever list it is, removes everything the store holds of
 * the server snapshot at that point, not only what its list is about: the
 * rows of every table, the desired queries of every client, the got queries
 * and the mutation results. Changes that come after it in the order above
 * still apply.
 */
export type SnapshotUpdatePart = {
  /** By client ID: the queries the server recorded as desired or not. */
  readonly desiredQueriesPatches?:
    | Readonly<Record<string, readonly QueriesPatchOp[]>>
    | undefined;
  /** The queries that became got or stopped being got. */
  readonly gotQueriesPatch?: readonly QueriesPatchOp[] | undefined;
  /**
   * The rows that changed. `tableName` is a table of the client schema, and
   * the columns of `value`, `id`, `merge` and `constrain` are that table's
   * columns as the client names them; or it is the name of a synced aggregate
   * table, with the row and its columns as the server sent them. `id` has the
   * primary key columns of the row.
   */
  readonly rowsPatch?: readonly RowPatchOp[] | undefined;
  /** The mutation results the server reported or removed. */
  readonly mutationsPatch?: readonly MutationPatch[] | undefined;
};

/**
 * One step of the server snapshot: everything that takes the store from the
 * snapshot at `baseCookie` to the one at `cookie`. It can be several pokes
 * merged into one.
 */
export type SnapshotUpdate = {
  /** The cookie of the snapshot this applies to; `null` before the first. */
  readonly baseCookie: NullableVersion;
  /** The cookie of the snapshot once this was applied. */
  readonly cookie: string;
  /**
   * By client ID: the last mutation ID the server has processed, for the
   * clients for which it changed.
   */
  readonly lastMutationIDChanges: Readonly<Record<string, number>>;
  /** Applied in order. */
  readonly parts: readonly SnapshotUpdatePart[];
};

/**
 * Identifies one state of the rows the store holds. The store makes it up and
 * everything else only passes it on and compares it with `===`: two are the
 * same state exactly when they are equal.
 */
export type RowsVersion = string;

/**
 * One change to the rows the IVM sources hold, as the store tells the sources
 * about it. `table` is a table of the client schema or a synced aggregate
 * table, and the rows have every column, named as the client names them (the
 * rows of an aggregate table as the server sent them).
 *
 * - `add`: `rows`, at least one, are new rows of `table`. They are given to
 *   the source as one batch and in this order, and the source may reorder
 *   the array: whoever makes the change gives the array away with it.
 * - `remove`: `row` is no longer a row of `table`.
 * - `edit`: `oldRow` became `row`.
 */
export type RowChange =
  | {
      readonly type: 'add';
      readonly table: string;
      readonly rows: Row[];
    }
  | {
      readonly type: 'remove';
      readonly table: string;
      readonly row: Row;
    }
  | {
      readonly type: 'edit';
      readonly table: string;
      readonly row: Row;
      readonly oldRow: Row;
    };

/**
 * What the client reads from its local store apart from rows, the state the
 * server syncs about queries and mutations, and how the server snapshot gets
 * into the store. The modules that need this use this interface and do not
 * know how the store keeps it.
 */
export interface ClientStore {
  /**
   * Applies `update` as one change of the store. Resolves when it has been
   * applied.
   *
   * Rejects when `update` cannot be applied: for instance when the store is
   * not at `update.baseCookie`, or a row has a primary key value that is not
   * a string, a number or a boolean.
   */
  applySnapshotUpdate(update: SnapshotUpdate): Promise<void>;

  /**
   * Calls `listener` with the queries that became got or stopped being got, in
   * the order the store has them.
   *
   * The first call is made asynchronously and has every query that is got
   * already. It is made even when there is none, with an empty list: a
   * listener can rely on the first call being that initial state. Every later
   * call is made after a change to the store was committed. A later call can
   * also have an empty list.
   *
   * What `listener` throws is thrown to the store.
   *
   * Returns a function that stops the calls.
   */
  watchGotQueries(
    listener: (changes: readonly GotQueryChange[]) => void,
  ): () => void;

  /**
   * The hashes of the queries that the server has recorded as desired by
   * `clientID`, in the order the store has them. They are all read from the
   * same state of the store.
   */
  desiredQueries(clientID: string): Promise<ReadonlySet<string>>;

  /**
   * Calls `listener` with the mutation results of `clientID` that the server
   * reported or that were removed, in the order the store has them.
   *
   * The first call is made asynchronously and has the results that are there
   * already, none of them removed. It is made even when there is none. Every
   * later call is made after a change to the store was committed, and has at
   * least one change.
   *
   * `changes` may be produced while `listener` iterates it. A change the
   * store cannot make sense of then throws from the iteration, after the
   * changes before it were yielded.
   *
   * What `listener` throws is thrown to the store.
   *
   * Returns a function that stops the calls.
   */
  watchMutationResults(
    clientID: string,
    listener: (changes: Iterable<MutationResultChange>) => void,
  ): () => void;
}

/**
 * One row as a {@link MutationTransaction} has it: the row that is there, if
 * any, with what the transaction wrote so far.
 */
export interface TransactionRow {
  /** The row, or `undefined` when there is none. */
  get(): Promise<Row | undefined>;

  /**
   * Makes `row` the row, whether or not there was one. `row` has every column
   * of the row and identifies the same row as this does.
   */
  set(row: Row): Promise<void>;

  /** Removes the row. Does nothing when there is none. */
  delete(): Promise<void>;
}

/** A row of a table of the client schema. */
export interface TableRow extends TransactionRow {
  /** Whether there is a row. */
  has(): Promise<boolean>;
}

/** A row of a synced aggregate table. */
export interface AggregateRow extends TransactionRow {
  /**
   * Whether `other`, of the same transaction, is this same row of the same
   * table. The store decides: two rows can be the same one although the
   * values they were asked for with differ.
   */
  is(other: AggregateRow): boolean;
}

/**
 * The transaction one run of a mutation makes its reads and writes in. The
 * code that runs mutators uses this interface and does not know how the store
 * keeps rows.
 *
 * What the mutation writes is the store's once the run completes, and is
 * dropped when the run throws.
 */
export interface MutationTransaction {
  /** The client the mutation is of. */
  readonly clientID: string;

  /** The ID of the mutation among those of its client. */
  readonly mutationID: number;

  /**
   * `optimistic` for the run that the call of the mutator starts, `rebase`
   * for a run that applies the mutation again on a newer server snapshot.
   */
  readonly reason: 'optimistic' | 'rebase';

  /** The auth token the transaction was started with, if any. */
  readonly token: string | undefined;

  /**
   * The IVM sources as of this transaction. A mutation reads rows from them
   * and pushes to them every row change it makes, beside writing it with
   * {@link row} or {@link aggregateRow}.
   *
   * Throws when the store gave the transaction none.
   */
  readonly ivmBranch: IVMSourceBranch;

  /**
   * The row of the table `tableName` of the client schema that has the
   * primary key of `id`. `id` has at least the primary key columns.
   *
   * Throws when a primary key value is not a string, a number or a boolean.
   */
  row(tableName: string, id: Row): TableRow;

  /**
   * The row of the synced aggregate table `tableName` that `key` identifies.
   * `key` has the columns that identify a row of that table and none of the
   * columns that carry the aggregate's value.
   *
   * Throws when the value of a key column is not a string, a number or a
   * boolean.
   */
  aggregateRow(tableName: string, key: Row): AggregateRow;

  /** Whether the server has sent the complete result of the query. */
  isQueryGot(queryID: string): Promise<boolean>;
}
