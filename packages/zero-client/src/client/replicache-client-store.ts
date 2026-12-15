import type {
  InternalDiff,
  InternalDiffOperation,
  NoIndexDiff,
} from '../../../replicache/src/btree/node.ts';
import type {LazyStore} from '../../../replicache/src/dag/lazy-store.ts';
import type {Read, Store} from '../../../replicache/src/dag/store.ts';
import {readFromHash} from '../../../replicache/src/db/read.ts';
import * as FormatVersion from '../../../replicache/src/format-version-enum.ts';
import {parse as parseHash, type Hash} from '../../../replicache/src/hash.ts';
import type {
  PatchOperationInternal,
  PokeInternal,
} from '../../../replicache/src/impl.ts';
import type {PatchOperation} from '../../../replicache/src/patch-operation.ts';
import type {ReplicacheImpl} from '../../../replicache/src/replicache-impl.ts';
import type {ZeroReadOptions} from '../../../replicache/src/replicache-options.ts';
import {diffBinarySearch} from '../../../replicache/src/subscriptions.ts';
import {diff, type DiffsMap} from '../../../replicache/src/sync/diff.ts';
import {
  zeroData,
  type WriteTransaction,
  type WriteTransactionImpl,
} from '../../../replicache/src/transactions.ts';
import {using, withRead} from '../../../replicache/src/with-transactions.ts';
import {assert, unreachable} from '../../../shared/src/asserts.ts';
import {must} from '../../../shared/src/must.ts';
import * as v from '../../../shared/src/valita.ts';
import type {Row} from '../../../zero-protocol/src/data.ts';
import {mutationResultSchema} from '../../../zero-protocol/src/mutation.ts';
import type {MutationPatch} from '../../../zero-protocol/src/mutations-patch.ts';
import type {QueriesPatchOp} from '../../../zero-protocol/src/queries-patch.ts';
import type {RowPatchOp} from '../../../zero-protocol/src/row-patch.ts';
import type {Schema} from '../../../zero-types/src/schema.ts';
import {isAggregateTableName} from '../../../zql/src/builder/builder.ts';
import type {
  AggregateRow,
  ClientStore,
  GotQueryChange,
  MutationResultChange,
  MutationTransaction,
  RowChange,
  SnapshotUpdate,
  TableRow,
} from './client-store.ts';
import type {IVMSourceBranch} from './ivm-branch.ts';
import {
  aggregateRowKey,
  desiredQueriesPrefixForClient,
  GOT_QUERIES_KEY_PREFIX,
  MUTATIONS_KEY_PREFIX,
  ROW_KEY_PREFIXES,
  sourceNameFromKey,
  toDesiredQueriesKey,
  toGotQueriesKey,
  toMutationResponseKey,
  toPrimaryKeyString,
} from './keys.ts';

type Rep = Pick<ReplicacheImpl, 'experimentalWatch' | 'query' | 'poke'>;

/**
 * The {@link ClientStore} that keeps the server snapshot in Replicache, which
 * it pokes with it: `g/<hash>` for a got query, `d/<clientID>/<hash>` for a
 * desired query, `m/<clientID>/<mutationID>` for a mutation result,
 * `e/<table>/<primary key>` for a row and `a/<aggregate table>/<row key>` for
 * a row of a synced aggregate table.
 */
export class ReplicacheClientStore implements ClientStore {
  readonly #rep: Rep;
  readonly #schema: Schema;

  /**
   * @param schema The client schema, for the primary keys of its tables.
   */
  constructor(rep: Rep, schema: Schema) {
    this.#rep = rep;
    this.#schema = schema;
  }

  // Returns the promise of `poke` itself, so that the update is applied for
  // the caller at the very moment the poke is.
  applySnapshotUpdate(update: SnapshotUpdate): Promise<void> {
    let poke;
    try {
      poke = snapshotUpdateToPoke(update, this.#schema);
    } catch (e) {
      return Promise.reject(e);
    }
    return this.#rep.poke(poke);
  }

  watchGotQueries(
    listener: (changes: readonly GotQueryChange[]) => void,
  ): () => void {
    return this.#rep.experimentalWatch(
      diff => {
        const changes: GotQueryChange[] = [];
        for (const diffOp of diff) {
          const hash = diffOp.key.substring(GOT_QUERIES_KEY_PREFIX.length);
          switch (diffOp.op) {
            case 'add':
              changes.push({hash, got: true});
              break;
            case 'del':
              changes.push({hash, got: false});
              break;
            case 'change':
              // The query was got before and still is.
              break;
          }
        }
        // Also called when `changes` is empty: the first diff has to reach
        // the listener even when no query is got.
        listener(changes);
      },
      {
        prefix: GOT_QUERIES_KEY_PREFIX,
        initialValuesInFirstDiff: true,
      },
    );
  }

  desiredQueries(clientID: string): Promise<ReadonlySet<string>> {
    return this.#rep.query(async tx => {
      const hashes = new Set<string>();
      const prefix = desiredQueriesPrefixForClient(clientID);
      for await (const key of tx.scan({prefix}).keys()) {
        hashes.add(key.substring(prefix.length, key.length));
      }
      return hashes;
    });
  }

  watchMutationResults(
    clientID: string,
    listener: (changes: Iterable<MutationResultChange>) => void,
  ): () => void {
    const prefix = MUTATIONS_KEY_PREFIX + clientID + '/';
    return this.#rep.experimentalWatch(
      diff => {
        listener({
          [Symbol.iterator]: () => mutationResultChanges(diff, prefix),
        });
      },
      {
        prefix,
        initialValuesInFirstDiff: true,
      },
    );
  }
}

/**
 * The {@link MutationTransaction} that is the Replicache write transaction a
 * mutator registered with Replicache is called with. A row is at the same key
 * a poke stores it at (see {@link ReplicacheClientStore}), and the IVM
 * sources and the auth token are those Replicache was given for the
 * transaction (`ZeroTxData`).
 *
 * Nothing is read from the Replicache transaction before it is asked for.
 */
export class ReplicacheMutationTransaction implements MutationTransaction {
  readonly #tx: WriteTransaction;
  readonly #schema: Schema;

  /**
   * @param schema The client schema, for the primary keys of its tables.
   */
  constructor(tx: WriteTransaction, schema: Schema) {
    this.#tx = tx;
    this.#schema = schema;
  }

  get clientID(): string {
    return this.#tx.clientID;
  }

  get mutationID(): number {
    return this.#tx.mutationID;
  }

  get reason(): 'optimistic' | 'rebase' {
    return this.#tx.reason === 'initial' ? 'optimistic' : 'rebase';
  }

  get token(): string | undefined {
    return (this.#tx as WriteTransactionImpl)[zeroData]?.token;
  }

  get ivmBranch(): IVMSourceBranch {
    const txData = must(
      (this.#tx as WriteTransactionImpl)[zeroData],
      'zero was not set on replicache internal options!',
    );
    return txData.ivmSources as IVMSourceBranch;
  }

  row(tableName: string, id: Row): TableRow {
    return new ReplicacheRow(
      this.#tx,
      toPrimaryKeyString(
        tableName,
        this.#schema.tables[tableName].primaryKey,
        id,
      ),
    );
  }

  aggregateRow(tableName: string, key: Row): AggregateRow {
    return new ReplicacheRow(this.#tx, aggregateRowKey(tableName, key));
  }

  isQueryGot(queryID: string): Promise<boolean> {
    return this.#tx.has(toGotQueriesKey(queryID));
  }
}

/** The row at one key. Two are the same row when they have the same key. */
class ReplicacheRow implements TableRow, AggregateRow {
  readonly #tx: WriteTransaction;
  readonly #key: string;

  constructor(tx: WriteTransaction, key: string) {
    this.#tx = tx;
    this.#key = key;
  }

  has(): Promise<boolean> {
    return this.#tx.has(this.#key);
  }

  get(): Promise<Row | undefined> {
    return this.#tx.get(this.#key) as Promise<Row | undefined>;
  }

  set(row: Row): Promise<void> {
    return this.#tx.set(this.#key, row);
  }

  async delete(): Promise<void> {
    await this.#tx.del(this.#key);
  }

  is(other: AggregateRow): boolean {
    return other instanceof ReplicacheRow && other.#key === this.#key;
  }
}

/**
 * `mutator` as a mutator to register with Replicache: it is called with the
 * Replicache write transaction as a {@link ReplicacheMutationTransaction}, and
 * what it returns or throws is returned or thrown as it is.
 *
 * @param schema The client schema, for the primary keys of its tables.
 */
export function toReplicacheMutator<TArgs, TReturn>(
  schema: Schema,
  mutator: (tx: MutationTransaction, args: TArgs) => TReturn,
): (repTx: WriteTransaction, args: TArgs) => TReturn {
  return (repTx, args) =>
    mutator(new ReplicacheMutationTransaction(repTx, schema), args);
}

/**
 * Each change is validated when the iteration reaches it, not before the
 * listener is called, so that the listener has handled the changes before an
 * invalid one when that one throws.
 */
function* mutationResultChanges(
  diff: NoIndexDiff,
  prefix: string,
): Generator<MutationResultChange> {
  for (const diffOp of diff) {
    const mutationID = Number(diffOp.key.slice(prefix.length));
    assert(
      !isNaN(mutationID),
      `MutationTracker received a diff with an invalid mutation ID: ${diffOp.key}`,
    );
    switch (diffOp.op) {
      case 'add':
        yield {
          mutationID,
          // Results are stored as the server sent them, so a newer server can
          // add fields. Don't use 'strip': mutationResultSchema's OK branch
          // has no discriminator, so it would turn every error into `{}`.
          result: v.parse(diffOp.newValue, mutationResultSchema, 'passthrough'),
        };
        break;
      case 'del':
        yield {mutationID, result: undefined};
        break;
      case 'change':
        throw new Error('MutationTracker does not expect change operations');
    }
  }
}

/**
 * The poke that applies `update` to Replicache. The patch has one operation
 * per change, in the order the changes apply (see `SnapshotUpdatePart`). A
 * `clear` is Replicache's `clear`, which removes every key.
 *
 * Throws when a row's primary key value cannot be part of a key.
 */
export function snapshotUpdateToPoke(
  update: SnapshotUpdate,
  schema: Schema,
): PokeInternal {
  const patch: PatchOperationInternal[] = [];
  for (const part of update.parts) {
    if (part.desiredQueriesPatches) {
      for (const [clientID, queriesPatch] of Object.entries(
        part.desiredQueriesPatches,
      )) {
        for (const op of queriesPatch) {
          patch.push(
            queryPatchOpToReplicachePatchOp(op, hash =>
              toDesiredQueriesKey(clientID, hash),
            ),
          );
        }
      }
    }
    if (part.gotQueriesPatch) {
      for (const op of part.gotQueriesPatch) {
        patch.push(queryPatchOpToReplicachePatchOp(op, toGotQueriesKey));
      }
    }
    if (part.rowsPatch) {
      for (const op of part.rowsPatch) {
        patch.push(rowsPatchOpToReplicachePatchOp(op, schema));
      }
    }
    if (part.mutationsPatch) {
      for (const op of part.mutationsPatch) {
        patch.push(mutationPatchOpToReplicachePatchOp(op));
      }
    }
  }
  return {
    baseCookie: update.baseCookie,
    pullResponse: {
      lastMutationIDChanges: update.lastMutationIDChanges,
      patch,
      cookie: update.cookie,
    },
  };
}

function queryPatchOpToReplicachePatchOp(
  op: QueriesPatchOp,
  toKey: (hash: string) => string,
): PatchOperation {
  switch (op.op) {
    case 'clear':
      return op;
    case 'del':
      return {
        op: 'del',
        key: toKey(op.hash),
      };
    case 'put':
      return {
        op: 'put',
        key: toKey(op.hash),
        value: null,
      };
    default:
      unreachable(op);
  }
}

function mutationPatchOpToReplicachePatchOp(
  op: MutationPatch,
): PatchOperationInternal {
  switch (op.op) {
    case 'put':
      return {
        op: 'put',
        key: toMutationResponseKey(op.mutation.id),
        value: op.mutation.result,
      };
    case 'del':
      return {
        op: 'del',
        key: toMutationResponseKey(op.id),
      };
  }
}

/**
 * A row of a synced aggregate table (`aggregate:<queryID>[:<alias>]`). Such
 * tables are not in the client schema; the row key is made of the row's own
 * columns.
 */
function aggregateRowsPatchOp(
  op: Exclude<RowPatchOp, {op: 'clear'}>,
): PatchOperationInternal {
  switch (op.op) {
    case 'del':
      return {op: 'del', key: aggregateRowKey(op.tableName, op.id)};
    case 'put':
      return {
        op: 'put',
        key: aggregateRowKey(op.tableName, op.value),
        value: op.value,
      };
    case 'update':
      return {
        op: 'update',
        key: aggregateRowKey(op.tableName, op.id),
        merge: op.merge,
        constrain: op.constrain,
      };
    default:
      unreachable(op);
  }
}

function rowsPatchOpToReplicachePatchOp(
  op: RowPatchOp,
  schema: Schema,
): PatchOperationInternal {
  if (op.op === 'clear') {
    return op;
  }
  if (isAggregateTableName(op.tableName)) {
    return aggregateRowsPatchOp(op);
  }
  const {tableName} = op;
  const {primaryKey} = schema.tables[tableName];
  switch (op.op) {
    case 'del':
      return {
        op: 'del',
        key: toPrimaryKeyString(tableName, primaryKey, op.id),
      };
    case 'put':
      return {
        op: 'put',
        key: toPrimaryKeyString(tableName, primaryKey, op.value),
        value: op.value,
      };
    case 'update':
      return {
        op: 'update',
        key: toPrimaryKeyString(tableName, primaryKey, op.id),
        merge: op.merge,
        constrain: op.constrain,
      };
    default:
      unreachable(op);
  }
}

/**
 * The changes to the rows the IVM sources hold that `diffs`, the diffs of
 * the keys of two Replicache commits ordered by key, are: those of the
 * aggregate rows under `a/`, then those of the table rows under `e/`, each in
 * key order. Diffs of other keys are left out.
 *
 * A run of `add` diffs of one table becomes one `add` change with the rows
 * of the run, so that a source that is still empty gets them as one batch.
 * Nothing can render until the rows that are read at startup have been
 * through here, which is one such run per table: there this makes one pass
 * over the rows, to collect them, and no object per row.
 */
export function rowChangesFromDiffs(diffs: NoIndexDiff): RowChange[] {
  const changes: RowChange[] = [];
  for (const prefix of ROW_KEY_PREFIXES) {
    for (
      let i = diffBinarySearch(diffs, prefix, diff => diff.key);
      i < diffs.length;
      i++
    ) {
      const diff = diffs[i];
      const {key} = diff;
      if (!key.startsWith(prefix)) {
        break;
      }
      const table = sourceNameFromKey(key);
      switch (diff.op) {
        case 'del':
          changes.push({type: 'remove', table, row: diff.oldValue as Row});
          break;
        case 'add': {
          // The source's own prefix: the key up to the slash after its name.
          const sourcePrefix = key.slice(
            0,
            key.indexOf('/', prefix.length) + 1,
          );
          const rows = takeAddsForSource(diffs, i, sourcePrefix);
          i += rows.length - 1;
          changes.push({type: 'add', table, rows});
          break;
        }
        case 'change':
          changes.push({
            type: 'edit',
            table,
            row: diff.newValue as Row,
            oldRow: diff.oldValue as Row,
          });
          break;
      }
    }
  }
  return changes;
}

/**
 * Returns the rows of the run of `add` diffs under `prefix` (a source's key
 * prefix, e.g. `e/issue/`) that starts at `start`. Diffs are ordered by key so
 * a table's rows are contiguous.
 */
function takeAddsForSource(
  diffs: NoIndexDiff,
  start: number,
  prefix: string,
): Row[] {
  const rows: Row[] = [];
  for (let i = start; i < diffs.length; i++) {
    const diff = diffs[i];
    if (diff.op !== 'add' || !diff.key.startsWith(prefix)) {
      break;
    }
    rows.push(diff.newValue as Row);
  }
  return rows;
}

/**
 * Advances `branch`, which has no rows yet, to the rows of the commit `hash`
 * of `store`.
 */
export async function initFromStore(
  branch: IVMSourceBranch,
  hash: Hash,
  store: Store,
) {
  branch.advance(
    undefined,
    hash,
    rowChangesFromDiffs(await readRowDiffs(store, hash)),
  );
}

/**
 * An `add` diff for each row at `hash` that the IVM sources hold: the table
 * rows under `e/` and the aggregate rows under `a/`, in key order.
 *
 * Nothing can render until this returns, and it reads both ranges to their
 * end, so it visits the tree rather than scanning it. See `BTreeRead.visit`.
 */
export async function readRowDiffs(
  store: Store,
  hash: Hash,
): Promise<InternalDiffOperation[]> {
  const diffs: InternalDiffOperation[] = [];
  await withRead(store, async dagRead => {
    const {map} = await readFromHash(hash, dagRead, FormatVersion.Latest);
    for (const prefix of ROW_KEY_PREFIXES) {
      // Indexed and not destructured: this runs once per row, and
      // destructuring the entry measured about 15ns slower per row on Hermes.
      await map.visit(prefix, true, entry => {
        const key = entry[0];
        if (!key.startsWith(prefix)) {
          return false;
        }
        diffs.push({op: 'add', key, newValue: entry[1]});
        return true;
      });
    }
  });
  return diffs;
}

/**
 * A fork of `branch` that has the rows of the commit `desiredHead` of
 * `store`. The version of a branch is the hash of the commit it has the rows
 * of: when that is not `desiredHead` already, the fork gets the changes
 * between the two commits.
 */
export function forkToHead(
  branch: IVMSourceBranch,
  store: LazyStore,
  desiredHead: Hash,
  readOptions?: ZeroReadOptions,
): Promise<IVMSourceBranch> {
  return branch.forkToHead(desiredHead, async head => {
    const diffs = await computeDiffs(
      parseHash(head),
      desiredHead,
      store,
      readOptions,
    );
    return diffs ? rowChangesFromDiffs(diffs) : [];
  });
}

async function computeDiffs(
  startHash: Hash,
  endHash: Hash,
  store: LazyStore,
  readOptions: ZeroReadOptions | undefined,
): Promise<InternalDiff | undefined> {
  const readFn = (dagRead: Read) =>
    diff(
      startHash,
      endHash,
      dagRead,
      {
        shouldComputeDiffs: () => true,
        shouldComputeDiffsForIndex(_name) {
          return false;
        },
      },
      FormatVersion.Latest,
    );

  let diffs: DiffsMap;
  if (readOptions?.openLazySourceRead) {
    diffs = await using(store.read(readOptions.openLazySourceRead), readFn);
  } else if (readOptions?.openLazyRead) {
    diffs = await readFn(readOptions.openLazyRead);
  } else {
    diffs = await withRead(store, readFn);
  }

  return diffs.get('');
}
