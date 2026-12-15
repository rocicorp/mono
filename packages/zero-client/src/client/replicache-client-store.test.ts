import {afterEach, describe, expect, test, vi} from 'vitest';
import type {NoIndexDiff} from '../../../replicache/src/btree/node.ts';
import {ReplicacheImpl} from '../../../replicache/src/replicache-impl.ts';
import type {WriteTransaction} from '../../../replicache/src/transactions.ts';
import type {ReadonlyJSONValue} from '../../../shared/src/json.ts';
import type {GotQueryChange, MutationResultChange} from './client-store.ts';
import {
  toDesiredQueriesKey,
  toGotQueriesKey,
  toMutationResponseKey,
  toPrimaryKeyString,
} from './keys.ts';
import {ReplicacheClientStore} from './replicache-client-store.ts';

// Without a value the key is deleted.
type Write = readonly [key: string, value?: ReadonlyJSONValue];

const mutators = {
  // Sets the keys that have a value and deletes the others, in one commit.
  write: async (tx: WriteTransaction, writes: readonly Write[]) => {
    for (const [key, value] of writes) {
      if (value === undefined) {
        await tx.del(key);
      } else {
        await tx.set(key, value);
      }
    }
  },
};

let repCount = 0;
const reps: ReplicacheImpl<typeof mutators>[] = [];

afterEach(async () => {
  await Promise.all(reps.splice(0).map(rep => rep.close()));
});

async function newRep(initial: readonly Write[] = []) {
  const rep = new ReplicacheImpl(
    {
      name: `replicache-client-store-test-${++repCount}-${Math.random()}`,
      kvStore: 'mem',
      mutators,
    },
    {
      enableMutationRecovery: false,
      enableScheduledRefresh: false,
      enableScheduledPersist: false,
      enablePullAndPushInOpen: false,
    },
  );
  reps.push(rep);
  if (initial.length > 0) {
    await rep.mutate.write(initial);
  }
  return rep;
}

const gotKey = (hash: string) => toGotQueriesKey(hash);
const desiredKey = (clientID: string, hash: string) =>
  toDesiredQueriesKey(clientID, hash);
const resultKey = (clientID: string, id: number) =>
  toMutationResponseKey({clientID, id});
const rowKey = toPrimaryKeyString('issue', ['id'], {id: 'i1'});

describe('watchGotQueries', () => {
  test('the first call has the queries that are got already', async () => {
    const rep = await newRep([
      [gotKey('h2'), 'unused'],
      [gotKey('h1'), 'unused'],
      [desiredKey('c1', 'h3'), 'unused'],
      [resultKey('c1', 1), {}],
      [rowKey, {id: 'i1'}],
    ]);
    const store = new ReplicacheClientStore(rep);
    const listener = vi.fn<(changes: readonly GotQueryChange[]) => void>();
    store.watchGotQueries(listener);
    // The first call is asynchronous.
    expect(listener).not.toHaveBeenCalled();
    await vi.waitFor(() => expect(listener).toHaveBeenCalledTimes(1));
    expect(listener.mock.calls[0][0]).toEqual([
      {hash: 'h1', got: true},
      {hash: 'h2', got: true},
    ]);
  });

  test('the first call is made when no query is got', async () => {
    const rep = await newRep([[desiredKey('c1', 'h3'), 'unused']]);
    const store = new ReplicacheClientStore(rep);
    const listener = vi.fn<(changes: readonly GotQueryChange[]) => void>();
    store.watchGotQueries(listener);
    await vi.waitFor(() => expect(listener).toHaveBeenCalledTimes(1));
    expect(listener.mock.calls[0][0]).toEqual([]);
  });

  test('add and delete, in key order, one call per commit', async () => {
    const rep = await newRep([[gotKey('h2'), 'unused']]);
    const store = new ReplicacheClientStore(rep);
    const listener = vi.fn<(changes: readonly GotQueryChange[]) => void>();
    store.watchGotQueries(listener);
    await vi.waitFor(() => expect(listener).toHaveBeenCalledTimes(1));

    await rep.mutate.write([
      [gotKey('h3'), 'unused'],
      [gotKey('h2')],
      [gotKey('h1'), 'unused'],
    ]);
    expect(listener).toHaveBeenCalledTimes(2);
    expect(listener.mock.calls[1][0]).toEqual([
      {hash: 'h1', got: true},
      {hash: 'h2', got: false},
      {hash: 'h3', got: true},
    ]);
  });

  test('a commit that changes nothing about got queries makes no call', async () => {
    const rep = await newRep();
    const store = new ReplicacheClientStore(rep);
    const listener = vi.fn<(changes: readonly GotQueryChange[]) => void>();
    store.watchGotQueries(listener);
    await vi.waitFor(() => expect(listener).toHaveBeenCalledTimes(1));

    await rep.mutate.write([
      [desiredKey('c1', 'h1'), 'unused'],
      [resultKey('c1', 1), {}],
      [rowKey, {id: 'i1'}],
    ]);
    expect(listener).toHaveBeenCalledTimes(1);
  });

  test('a changed value is not a change to whether the query is got', async () => {
    const rep = await newRep([[gotKey('h1'), 'unused']]);
    const store = new ReplicacheClientStore(rep);
    const listener = vi.fn<(changes: readonly GotQueryChange[]) => void>();
    store.watchGotQueries(listener);
    await vi.waitFor(() => expect(listener).toHaveBeenCalledTimes(1));

    await rep.mutate.write([
      [gotKey('h1'), 'other'],
      [gotKey('h2'), 'unused'],
    ]);
    expect(listener).toHaveBeenCalledTimes(2);
    expect(listener.mock.calls[1][0]).toEqual([{hash: 'h2', got: true}]);

    // The listener is still called for the commit, as the watch was.
    await rep.mutate.write([[gotKey('h1'), 'another']]);
    expect(listener).toHaveBeenCalledTimes(3);
    expect(listener.mock.calls[2][0]).toEqual([]);
  });

  test('no call after it is stopped', async () => {
    const rep = await newRep();
    const store = new ReplicacheClientStore(rep);
    const listener = vi.fn<(changes: readonly GotQueryChange[]) => void>();
    const stop = store.watchGotQueries(listener);
    await vi.waitFor(() => expect(listener).toHaveBeenCalledTimes(1));
    await rep.mutate.write([[gotKey('h1'), 'unused']]);
    expect(listener).toHaveBeenCalledTimes(2);

    stop();
    await rep.mutate.write([[gotKey('h2'), 'unused']]);
    expect(listener).toHaveBeenCalledTimes(2);
  });

  test('watches the got query keys, with their initial values', () => {
    const stop = () => {};
    const experimentalWatch = vi.fn(() => stop);
    const store = new ReplicacheClientStore({
      experimentalWatch,
      query: () => Promise.reject(new Error('unexpected read')),
    });
    expect(store.watchGotQueries(() => {})).toBe(stop);
    expect(experimentalWatch).toHaveBeenCalledTimes(1);
    expect(experimentalWatch).toHaveBeenCalledWith(expect.any(Function), {
      prefix: 'g/',
      initialValuesInFirstDiff: true,
    });
  });
});

describe('desiredQueries', () => {
  test('the desired queries of the given client only, in key order', async () => {
    const rep = await newRep([
      [desiredKey('c1', 'h2'), 'unused'],
      [desiredKey('c1', 'h1'), 'unused'],
      [desiredKey('c2', 'h3'), 'unused'],
      // A client ID that the given one is a prefix of.
      [desiredKey('c11', 'h4'), 'unused'],
      [gotKey('h5'), 'unused'],
      [resultKey('c1', 1), {}],
      [rowKey, {id: 'i1'}],
    ]);
    const store = new ReplicacheClientStore(rep);
    expect([...(await store.desiredQueries('c1'))]).toEqual(['h1', 'h2']);
    expect([...(await store.desiredQueries('c2'))]).toEqual(['h3']);
    expect([...(await store.desiredQueries('c11'))]).toEqual(['h4']);
    expect([...(await store.desiredQueries('c3'))]).toEqual([]);
  });

  test('reads the current state each time', async () => {
    const rep = await newRep([[desiredKey('c1', 'h1'), 'unused']]);
    const store = new ReplicacheClientStore(rep);
    expect([...(await store.desiredQueries('c1'))]).toEqual(['h1']);
    await rep.mutate.write([
      [desiredKey('c1', 'h1')],
      [desiredKey('c1', 'h2'), 'unused'],
    ]);
    expect([...(await store.desiredQueries('c1'))]).toEqual(['h2']);
  });

  test('one read transaction per call', async () => {
    const rep = await newRep([
      [desiredKey('c1', 'h1'), 'unused'],
      [desiredKey('c1', 'h2'), 'unused'],
    ]);
    let transactions = 0;
    const store = new ReplicacheClientStore({
      experimentalWatch: () => () => {},
      query: body => {
        transactions++;
        return rep.query(body);
      },
    });
    expect([...(await store.desiredQueries('c1'))]).toEqual(['h1', 'h2']);
    expect(transactions).toBe(1);
  });
});

describe('watchMutationResults', () => {
  // Iterates the changes, as a listener has to.
  function collect() {
    const calls: MutationResultChange[][] = [];
    const listener = (changes: Iterable<MutationResultChange>) => {
      calls.push([...changes]);
    };
    return {calls, listener};
  }

  test('the first call has the results of the client that are there already', async () => {
    const rep = await newRep([
      [resultKey('c1', 2), {error: 'app', message: 'no'}],
      [resultKey('c1', 1), {data: {a: 1}}],
      [resultKey('c2', 3), {}],
      [resultKey('c11', 4), {}],
      [gotKey('h1'), 'unused'],
      [desiredKey('c1', 'h1'), 'unused'],
    ]);
    const store = new ReplicacheClientStore(rep);
    const {calls, listener} = collect();
    store.watchMutationResults('c1', listener);
    expect(calls).toEqual([]);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]).toEqual([
      {mutationID: 1, result: {data: {a: 1}}},
      {mutationID: 2, result: {error: 'app', message: 'no'}},
    ]);
  });

  test('the first call is made when the client has no results', async () => {
    const rep = await newRep([[resultKey('c2', 3), {}]]);
    const store = new ReplicacheClientStore(rep);
    const {calls, listener} = collect();
    store.watchMutationResults('c1', listener);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]).toEqual([]);
  });

  test('reported and removed results, in key order, of the client only', async () => {
    const rep = await newRep([[resultKey('c1', 1), {}]]);
    const store = new ReplicacheClientStore(rep);
    const {calls, listener} = collect();
    store.watchMutationResults('c1', listener);
    await vi.waitFor(() => expect(calls).toHaveLength(1));

    await rep.mutate.write([
      [resultKey('c1', 3), {error: 'app', message: 'no'}],
      [resultKey('c1', 2), {data: 'd'}],
      [resultKey('c1', 1)],
    ]);
    expect(calls).toHaveLength(2);
    expect(calls[1]).toEqual([
      {mutationID: 1, result: undefined},
      {mutationID: 2, result: {data: 'd'}},
      {mutationID: 3, result: {error: 'app', message: 'no'}},
    ]);

    // Another client's results and other state make no call.
    await rep.mutate.write([
      [resultKey('c2', 1), {}],
      [resultKey('c11', 1), {}],
      [gotKey('h1'), 'unused'],
    ]);
    expect(calls).toHaveLength(2);
  });

  test('the order is the order of the keys, not of the mutation IDs', async () => {
    const rep = await newRep();
    const store = new ReplicacheClientStore(rep);
    const {calls, listener} = collect();
    store.watchMutationResults('c1', listener);
    await vi.waitFor(() => expect(calls).toHaveLength(1));

    await rep.mutate.write([
      [resultKey('c1', 9), {}],
      [resultKey('c1', 10), {}],
    ]);
    expect(calls[1].map(c => c.mutationID)).toEqual([10, 9]);
  });

  test('fields a newer server added to a result are kept', async () => {
    const result = {error: 'app', message: 'no', added: true};
    const rep = await newRep([[resultKey('c1', 1), result]]);
    const store = new ReplicacheClientStore(rep);
    const {calls, listener} = collect();
    store.watchMutationResults('c1', listener);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]).toEqual([{mutationID: 1, result}]);
  });

  test('no call after it is stopped', async () => {
    const rep = await newRep();
    const store = new ReplicacheClientStore(rep);
    const {calls, listener} = collect();
    const stop = store.watchMutationResults('c1', listener);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    await rep.mutate.write([[resultKey('c1', 1), {}]]);
    expect(calls).toHaveLength(2);

    stop();
    await rep.mutate.write([[resultKey('c1', 2), {}]]);
    expect(calls).toHaveLength(2);
  });

  describe('a diff the adapter cannot make sense of', () => {
    // Replicache reports what a watch callback throws, so these drive the
    // callback directly.
    function watch() {
      let callback: ((diff: NoIndexDiff) => void) | undefined;
      const experimentalWatch = vi.fn((cb: (diff: NoIndexDiff) => void) => {
        callback = cb;
        return () => {};
      });
      const store = new ReplicacheClientStore({
        experimentalWatch,
        query: () => Promise.reject(new Error('unexpected read')),
      });
      const seen: MutationResultChange[] = [];
      store.watchMutationResults('c1', changes => {
        for (const change of changes) {
          seen.push(change);
        }
      });
      expect(experimentalWatch).toHaveBeenCalledWith(expect.any(Function), {
        prefix: 'm/c1/',
        initialValuesInFirstDiff: true,
      });
      return {
        seen,
        fire: (diff: NoIndexDiff) => {
          if (!callback) {
            throw new Error('not watching');
          }
          callback(diff);
        },
      };
    }

    test('a changed result throws, after the changes before it', () => {
      const {seen, fire} = watch();
      expect(() =>
        fire([
          {op: 'add', key: 'm/c1/1', newValue: {}},
          {op: 'change', key: 'm/c1/2', oldValue: {}, newValue: {data: 1}},
          {op: 'add', key: 'm/c1/3', newValue: {}},
        ]),
      ).toThrow('MutationTracker does not expect change operations');
      expect(seen).toEqual([{mutationID: 1, result: {}}]);
    });

    test('a key without a mutation ID throws, after the changes before it', () => {
      const {seen, fire} = watch();
      expect(() =>
        fire([
          {op: 'add', key: 'm/c1/1', newValue: {}},
          {op: 'add', key: 'm/c1/x', newValue: {}},
        ]),
      ).toThrow(
        'MutationTracker received a diff with an invalid mutation ID: m/c1/x',
      );
      expect(seen).toEqual([{mutationID: 1, result: {}}]);
    });

    test('an invalid result throws, after the changes before it', () => {
      const {seen, fire} = watch();
      expect(() =>
        fire([
          {op: 'del', key: 'm/c1/1', oldValue: {}},
          {op: 'add', key: 'm/c1/2', newValue: 'not a result'},
        ]),
      ).toThrow();
      expect(seen).toEqual([{mutationID: 1, result: undefined}]);
    });
  });
});
