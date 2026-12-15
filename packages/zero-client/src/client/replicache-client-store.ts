import type {NoIndexDiff} from '../../../replicache/src/btree/node.ts';
import type {ReplicacheImpl} from '../../../replicache/src/replicache-impl.ts';
import {assert} from '../../../shared/src/asserts.ts';
import * as v from '../../../shared/src/valita.ts';
import {mutationResultSchema} from '../../../zero-protocol/src/mutation.ts';
import type {
  ClientStore,
  GotQueryChange,
  MutationResultChange,
} from './client-store.ts';
import {
  desiredQueriesPrefixForClient,
  GOT_QUERIES_KEY_PREFIX,
  MUTATIONS_KEY_PREFIX,
} from './keys.ts';

/**
 * The {@link ClientStore} that reads the keys the poke handler writes to
 * Replicache: `g/<hash>` for a got query, `d/<clientID>/<hash>` for a desired
 * query and `m/<clientID>/<mutationID>` for a mutation result.
 */
export class ReplicacheClientStore implements ClientStore {
  readonly #rep: Pick<ReplicacheImpl, 'experimentalWatch' | 'query'>;

  constructor(rep: Pick<ReplicacheImpl, 'experimentalWatch' | 'query'>) {
    this.#rep = rep;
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
