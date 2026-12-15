import type {MutationResult} from '../../../zero-protocol/src/mutation.ts';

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
 * What the client reads from its local store apart from rows: the state the
 * server syncs about queries and mutations. The modules that need this state
 * use this interface and do not know how the store keeps it.
 */
export interface ClientStore {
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
