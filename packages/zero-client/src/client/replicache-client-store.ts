import type {NoIndexDiff} from '../../../replicache/src/btree/node.ts';
import type {
  PatchOperationInternal,
  PokeInternal,
} from '../../../replicache/src/impl.ts';
import type {PatchOperation} from '../../../replicache/src/patch-operation.ts';
import type {ReplicacheImpl} from '../../../replicache/src/replicache-impl.ts';
import {
  zeroData,
  type WriteTransaction,
  type WriteTransactionImpl,
} from '../../../replicache/src/transactions.ts';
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
  SnapshotUpdate,
  TableRow,
} from './client-store.ts';
import type {IVMSourceBranch} from './ivm-branch.ts';
import {
  aggregateRowKey,
  desiredQueriesPrefixForClient,
  GOT_QUERIES_KEY_PREFIX,
  MUTATIONS_KEY_PREFIX,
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
