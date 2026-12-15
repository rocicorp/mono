import type {PokeInternal} from '../../../replicache/src/impl.ts';
import type {ReplicacheImpl} from '../../../replicache/src/replicache-impl.ts';
import type {ReadTransaction} from '../../../replicache/src/transactions.ts';
import type {NameMapper} from '../../../zero-schema/src/name-mapper.ts';
import type {Schema} from '../../../zero-types/src/schema.ts';
import type {ClientStore} from './client-store.ts';
import {
  ReplicacheClientStore,
  snapshotUpdateToPoke,
} from './replicache-client-store.ts';
import {mergePokes} from './zero-poke-handler.ts';

/**
 * A `ClientStore` for tests that drive a module with a fake of Replicache's
 * `experimentalWatch` and a fake read transaction: the real
 * `ReplicacheClientStore` over those fakes.
 *
 * @param experimentalWatch The fake watch. The default never calls back.
 * @param getTransaction Returns the transaction that reads run in. Without
 *   it a read throws.
 */
export function testClientStore(
  experimentalWatch: ReplicacheImpl['experimentalWatch'] = () => () => {},
  getTransaction?: () => ReadTransaction,
): ClientStore {
  return new ReplicacheClientStore(
    {
      experimentalWatch,
      query: async body => {
        if (!getTransaction) {
          throw new Error('unexpected read of the client store');
        }
        return body(getTransaction());
      },
      poke: () => {
        throw new Error('unexpected update of the client store');
      },
    },
    {tables: {}, relationships: {}},
  );
}

/**
 * A `ClientStore` for tests that look at what a module applies to the store,
 * as the poke Replicache gets: the real `ReplicacheClientStore` over a fake
 * Replicache whose `poke` is `poke`. It is never watched and a read throws.
 *
 * @param schema The client schema of the rows that are applied.
 */
export function testClientStoreWithPoke(
  schema: Schema,
  poke: ReplicacheImpl['poke'],
): ClientStore {
  return new ReplicacheClientStore(
    {
      experimentalWatch: () => () => {},
      query: () => {
        throw new Error('unexpected read of the client store');
      },
      poke,
    },
    schema,
  );
}

/**
 * What `PokeHandler` merges `pokeBuffer` into, as the poke that
 * `ReplicacheClientStore` makes of it for Replicache. For tests that pin the
 * keys and values a poke is stored as.
 */
export function mergePokesToReplicachePoke(
  pokeBuffer: Parameters<typeof mergePokes>[0],
  schema: Schema,
  serverToClient: NameMapper,
): PokeInternal | undefined {
  const update = mergePokes(pokeBuffer, serverToClient);
  return update && snapshotUpdateToPoke(update, schema);
}
