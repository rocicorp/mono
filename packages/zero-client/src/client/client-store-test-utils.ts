import type {ReplicacheImpl} from '../../../replicache/src/replicache-impl.ts';
import type {ReadTransaction} from '../../../replicache/src/transactions.ts';
import type {ClientStore} from './client-store.ts';
import {ReplicacheClientStore} from './replicache-client-store.ts';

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
  return new ReplicacheClientStore({
    experimentalWatch,
    query: async body => {
      if (!getTransaction) {
        throw new Error('unexpected read of the client store');
      }
      return body(getTransaction());
    },
  });
}
