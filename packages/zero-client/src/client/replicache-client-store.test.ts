import {afterEach, describe, expect, test, vi} from 'vitest';
import type {NoIndexDiff} from '../../../replicache/src/btree/node.ts';
import {ReplicacheImpl} from '../../../replicache/src/replicache-impl.ts';
import {
  zeroData,
  type WriteTransaction,
} from '../../../replicache/src/transactions.ts';
import type {ReadonlyJSONValue} from '../../../shared/src/json.ts';
import {createSchema} from '../../../zero-schema/src/builder/schema-builder.ts';
import {string, table} from '../../../zero-schema/src/builder/table-builder.ts';
import {groupKey} from '../../../zql/src/ivm/group-by.ts';
import type {
  GotQueryChange,
  MutationResultChange,
  MutationTransaction,
  SnapshotUpdate,
} from './client-store.ts';
import {IVMSourceBranch} from './ivm-branch.ts';
import {
  aggregateRowKey,
  toDesiredQueriesKey,
  toGotQueriesKey,
  toMutationResponseKey,
  toPrimaryKeyString,
} from './keys.ts';
import {
  ReplicacheClientStore,
  ReplicacheMutationTransaction,
  snapshotUpdateToPoke,
  toReplicacheMutator,
} from './replicache-client-store.ts';

const schema = createSchema({
  tables: [
    table('issue')
      .from('issues')
      .columns({
        id: string().from('issue_id'),
        title: string(),
      })
      .primaryKey('id'),
    table('issueLabel')
      .from('issue_labels')
      .columns({
        issueID: string().from('issue_id'),
        labelID: string().from('label_id'),
      })
      .primaryKey('issueID', 'labelID'),
  ],
});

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
// The keys of today for a compound key: these must not change.
const COMPOUND_KEY = 'e/issueLabel/139976146940794883839417541154829961763';
const COMPOUND_AGGREGATE_KEY =
  'a/q2:labels/180794214858165989435894838441342021471';

describe('watchGotQueries', () => {
  test('the first call has the queries that are got already', async () => {
    const rep = await newRep([
      [gotKey('h2'), 'unused'],
      [gotKey('h1'), 'unused'],
      [desiredKey('c1', 'h3'), 'unused'],
      [resultKey('c1', 1), {}],
      [rowKey, {id: 'i1'}],
    ]);
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(rep, schema);
    const listener = vi.fn<(changes: readonly GotQueryChange[]) => void>();
    store.watchGotQueries(listener);
    await vi.waitFor(() => expect(listener).toHaveBeenCalledTimes(1));
    expect(listener.mock.calls[0][0]).toEqual([]);
  });

  test('add and delete, in key order, one call per commit', async () => {
    const rep = await newRep([[gotKey('h2'), 'unused']]);
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(
      {
        experimentalWatch,
        query: () => Promise.reject(new Error('unexpected read')),
        poke: () => Promise.reject(new Error('unexpected poke')),
      },
      schema,
    );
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
    const store = new ReplicacheClientStore(rep, schema);
    expect([...(await store.desiredQueries('c1'))]).toEqual(['h1', 'h2']);
    expect([...(await store.desiredQueries('c2'))]).toEqual(['h3']);
    expect([...(await store.desiredQueries('c11'))]).toEqual(['h4']);
    expect([...(await store.desiredQueries('c3'))]).toEqual([]);
  });

  test('reads the current state each time', async () => {
    const rep = await newRep([[desiredKey('c1', 'h1'), 'unused']]);
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(
      {
        experimentalWatch: () => () => {},
        query: body => {
          transactions++;
          return rep.query(body);
        },
        poke: () => Promise.reject(new Error('unexpected poke')),
      },
      schema,
    );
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
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(rep, schema);
    const {calls, listener} = collect();
    store.watchMutationResults('c1', listener);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]).toEqual([]);
  });

  test('reported and removed results, in key order, of the client only', async () => {
    const rep = await newRep([[resultKey('c1', 1), {}]]);
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(rep, schema);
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
    const store = new ReplicacheClientStore(rep, schema);
    const {calls, listener} = collect();
    store.watchMutationResults('c1', listener);
    await vi.waitFor(() => expect(calls).toHaveLength(1));
    expect(calls[0]).toEqual([{mutationID: 1, result}]);
  });

  test('no call after it is stopped', async () => {
    const rep = await newRep();
    const store = new ReplicacheClientStore(rep, schema);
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
      const store = new ReplicacheClientStore(
        {
          experimentalWatch,
          query: () => Promise.reject(new Error('unexpected read')),
          poke: () => Promise.reject(new Error('unexpected poke')),
        },
        schema,
      );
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

describe('applySnapshotUpdate', () => {
  const update = (parts: SnapshotUpdate['parts']): SnapshotUpdate => ({
    baseCookie: '1',
    cookie: '2',
    lastMutationIDChanges: {},
    parts,
  });
  const patchOf = (parts: SnapshotUpdate['parts']) => {
    const {pullResponse} = snapshotUpdateToPoke(update(parts), schema);
    if (!('patch' in pullResponse)) {
      throw new Error('expected a pull response with a patch');
    }
    return pullResponse.patch;
  };

  test('cookies and last mutation IDs', () => {
    expect(
      snapshotUpdateToPoke(
        {
          baseCookie: null,
          cookie: '2',
          lastMutationIDChanges: {c1: 3, c2: 1},
          parts: [],
        },
        schema,
      ),
    ).toEqual({
      baseCookie: null,
      pullResponse: {
        cookie: '2',
        lastMutationIDChanges: {c1: 3, c2: 1},
        patch: [],
      },
    });
  });

  test('rows of a table of the schema', () => {
    expect(
      patchOf([
        {
          rowsPatch: [
            {
              op: 'put',
              tableName: 'issue',
              value: {id: 'i1', title: 'a', notInSchema: 1},
            },
            {
              op: 'update',
              tableName: 'issue',
              id: {id: 'i2'},
              merge: {title: 'b'},
              constrain: ['id', 'title'],
            },
            {op: 'update', tableName: 'issue', id: {id: 'i3'}},
            {op: 'del', tableName: 'issue', id: {id: 'i4'}},
          ],
        },
      ]),
    ).toEqual([
      {
        op: 'put',
        key: 'e/issue/i1',
        value: {id: 'i1', title: 'a', notInSchema: 1},
      },
      {
        op: 'update',
        key: 'e/issue/i2',
        merge: {title: 'b'},
        constrain: ['id', 'title'],
      },
      {op: 'update', key: 'e/issue/i3', merge: undefined, constrain: undefined},
      {op: 'del', key: 'e/issue/i4'},
    ]);
  });

  test('a compound primary key is hashed in the order of the schema', () => {
    const key = toPrimaryKeyString('issueLabel', ['issueID', 'labelID'], {
      issueID: 'i1',
      labelID: 'l1',
    });
    expect(key).toBe('e/issueLabel/139976146940794883839417541154829961763');
    expect(
      patchOf([
        {
          rowsPatch: [
            {
              op: 'put',
              tableName: 'issueLabel',
              value: {labelID: 'l1', issueID: 'i1'},
            },
            {
              op: 'update',
              tableName: 'issueLabel',
              id: {labelID: 'l1', issueID: 'i1'},
              merge: {extra: 1},
            },
            {
              op: 'del',
              tableName: 'issueLabel',
              id: {labelID: 'l1', issueID: 'i1'},
            },
          ],
        },
      ]),
    ).toEqual([
      {op: 'put', key, value: {labelID: 'l1', issueID: 'i1'}},
      {op: 'update', key, merge: {extra: 1}},
      {op: 'del', key},
    ]);
  });

  test('rows of aggregate tables', () => {
    const relationshipKey = aggregateRowKey('aggregate:q2:labels', {
      issueID: 'i1',
    });
    expect(relationshipKey.startsWith('a/q2:labels/')).toBe(true);
    expect(
      patchOf([
        {
          rowsPatch: [
            {
              op: 'put',
              tableName: 'aggregate:q1',
              value: {['_0_key']: 0, ['_0_value']: 3, ['_0_version']: 'a1'},
            },
            {
              op: 'update',
              tableName: 'aggregate:q1',
              id: {['_0_key']: 0},
              merge: {['_0_value']: 4},
              constrain: ['_0_key', '_0_value'],
            },
            {op: 'del', tableName: 'aggregate:q1', id: {['_0_key']: 0}},
            {
              op: 'put',
              tableName: 'aggregate:q2:labels',
              value: {issueID: 'i1', ['_0_value']: 2, ['_0_version']: 'a1'},
            },
            {
              op: 'del',
              tableName: 'aggregate:q2:labels',
              id: {issueID: 'i1'},
            },
          ],
        },
      ]),
    ).toEqual([
      {
        op: 'put',
        key: 'a/q1/0',
        value: {['_0_key']: 0, ['_0_value']: 3, ['_0_version']: 'a1'},
      },
      {
        op: 'update',
        key: 'a/q1/0',
        merge: {['_0_value']: 4},
        constrain: ['_0_key', '_0_value'],
      },
      {op: 'del', key: 'a/q1/0'},
      {
        op: 'put',
        key: relationshipKey,
        value: {issueID: 'i1', ['_0_value']: 2, ['_0_version']: 'a1'},
      },
      {op: 'del', key: relationshipKey},
    ]);
  });

  test('desired queries of several clients, in the order of the object', () => {
    expect(
      patchOf([
        {
          desiredQueriesPatches: {
            c2: [
              {op: 'put', hash: 'h1', ttl: 1000},
              {op: 'del', hash: 'h2'},
            ],
            c1: [{op: 'put', hash: 'h1'}],
          },
        },
      ]),
    ).toEqual([
      {op: 'put', key: 'd/c2/h1', value: null},
      {op: 'del', key: 'd/c2/h2'},
      {op: 'put', key: 'd/c1/h1', value: null},
    ]);
  });

  test('got queries', () => {
    expect(
      patchOf([
        {
          gotQueriesPatch: [
            {op: 'put', hash: 'h1'},
            {op: 'del', hash: 'h2'},
          ],
        },
      ]),
    ).toEqual([
      {op: 'put', key: 'g/h1', value: null},
      {op: 'del', key: 'g/h2'},
    ]);
  });

  test('mutation results', () => {
    expect(
      patchOf([
        {
          mutationsPatch: [
            {
              op: 'put',
              mutation: {id: {clientID: 'c1', id: 1}, result: {data: 1}},
            },
            {
              op: 'put',
              mutation: {
                id: {clientID: 'c2', id: 7},
                result: {error: 'app', message: 'no'},
              },
            },
            {op: 'del', id: {clientID: 'c1', id: 1}},
          ],
        },
      ]),
    ).toEqual([
      {op: 'put', key: 'm/c1/1', value: {data: 1}},
      {op: 'put', key: 'm/c2/7', value: {error: 'app', message: 'no'}},
      {op: 'del', key: 'm/c1/1'},
    ]);
  });

  test('a part is desired queries, got queries, rows, then mutation results; parts are in order', () => {
    expect(
      patchOf([
        {
          // Written in another order than they apply in.
          mutationsPatch: [{op: 'del', id: {clientID: 'c1', id: 1}}],
          rowsPatch: [{op: 'del', tableName: 'issue', id: {id: 'i1'}}],
          gotQueriesPatch: [{op: 'put', hash: 'h1'}],
          desiredQueriesPatches: {c1: [{op: 'put', hash: 'h1'}]},
        },
        {},
        {
          rowsPatch: [
            {op: 'put', tableName: 'issue', value: {id: 'i1', title: 'a'}},
          ],
          desiredQueriesPatches: {c1: [{op: 'del', hash: 'h1'}]},
        },
      ]),
    ).toEqual([
      {op: 'put', key: 'd/c1/h1', value: null},
      {op: 'put', key: 'g/h1', value: null},
      {op: 'del', key: 'e/issue/i1'},
      {op: 'del', key: 'm/c1/1'},
      {op: 'del', key: 'd/c1/h1'},
      {op: 'put', key: 'e/issue/i1', value: {id: 'i1', title: 'a'}},
    ]);
  });

  test('every clear is one clear, where its change is', () => {
    expect(
      patchOf([
        {
          desiredQueriesPatches: {
            c1: [{op: 'put', hash: 'h1'}, {op: 'clear'}],
            c2: [{op: 'put', hash: 'h2'}],
          },
          gotQueriesPatch: [{op: 'clear'}, {op: 'put', hash: 'h1'}],
          rowsPatch: [
            {op: 'put', tableName: 'issue', value: {id: 'i1', title: 'a'}},
            {op: 'clear'},
            {op: 'put', tableName: 'issue', value: {id: 'i2', title: 'b'}},
          ],
        },
      ]),
    ).toEqual([
      {op: 'put', key: 'd/c1/h1', value: null},
      {op: 'clear'},
      {op: 'put', key: 'd/c2/h2', value: null},
      {op: 'clear'},
      {op: 'put', key: 'g/h1', value: null},
      {op: 'put', key: 'e/issue/i1', value: {id: 'i1', title: 'a'}},
      {op: 'clear'},
      {op: 'put', key: 'e/issue/i2', value: {id: 'i2', title: 'b'}},
    ]);
  });

  test('a primary key value that cannot be in a key throws', () => {
    expect(() =>
      patchOf([
        {
          rowsPatch: [
            {op: 'put', tableName: 'issue', value: {id: null, title: 'a'}},
          ],
        },
      ]),
    ).toThrow(
      (() => {
        try {
          toPrimaryKeyString('issue', ['id'], {id: null, title: 'a'});
        } catch (e) {
          return e as Error;
        }
        throw new Error('expected toPrimaryKeyString to throw');
      })(),
    );
  });

  test('pokes Replicache with the converted update and resolves when the poke does', async () => {
    let resolvePoke = () => {};
    const poke = vi.fn(
      () =>
        new Promise<void>(resolve => {
          resolvePoke = resolve;
        }),
    );
    const store = new ReplicacheClientStore(
      {
        experimentalWatch: () => () => {},
        query: () => Promise.reject(new Error('unexpected read')),
        poke,
      },
      schema,
    );
    const u = update([
      {rowsPatch: [{op: 'del', tableName: 'issue', id: {id: 'i1'}}]},
    ]);
    let applied = false;
    const p = store.applySnapshotUpdate(u).then(() => {
      applied = true;
    });
    expect(poke).toHaveBeenCalledTimes(1);
    expect(poke).toHaveBeenCalledWith(snapshotUpdateToPoke(u, schema));
    await Promise.resolve();
    await Promise.resolve();
    expect(applied).toBe(false);
    resolvePoke();
    await p;
    expect(applied).toBe(true);
  });

  test('rejects with what the poke rejects with, and with what the conversion throws', async () => {
    const pokeError = new Error('unexpected base cookie for poke: {}');
    const poke = vi.fn(() => Promise.reject(pokeError));
    const store = new ReplicacheClientStore(
      {
        experimentalWatch: () => () => {},
        query: () => Promise.reject(new Error('unexpected read')),
        poke,
      },
      schema,
    );
    await expect(store.applySnapshotUpdate(update([]))).rejects.toBe(pokeError);

    poke.mockClear();
    await expect(
      store.applySnapshotUpdate(
        update([
          {
            rowsPatch: [
              {op: 'put', tableName: 'issue', value: {id: null, title: 'a'}},
            ],
          },
        ]),
      ),
    ).rejects.toThrow();
    expect(poke).not.toHaveBeenCalled();
  });

  test('over Replicache: stores the keys, clear removes all of them, and a wrong base cookie rejects', async () => {
    const rep = await newRep();
    const store = new ReplicacheClientStore(rep, schema);
    const entries = () => rep.query(tx => tx.scan().entries().toArray());

    await store.applySnapshotUpdate({
      baseCookie: null,
      cookie: '1',
      lastMutationIDChanges: {},
      parts: [
        {
          desiredQueriesPatches: {c1: [{op: 'put', hash: 'h1'}]},
          gotQueriesPatch: [{op: 'put', hash: 'h1'}],
          rowsPatch: [
            {op: 'put', tableName: 'issue', value: {id: 'i1', title: 'a'}},
            {
              op: 'put',
              tableName: 'aggregate:q1',
              value: {['_0_key']: 0, ['_0_value']: 3},
            },
          ],
          mutationsPatch: [
            {op: 'put', mutation: {id: {clientID: 'c1', id: 1}, result: {}}},
          ],
        },
      ],
    });
    await store.applySnapshotUpdate({
      baseCookie: '1',
      cookie: '2',
      lastMutationIDChanges: {},
      parts: [
        {
          rowsPatch: [
            {
              op: 'update',
              tableName: 'issue',
              id: {id: 'i1'},
              merge: {title: 'b'},
            },
          ],
        },
      ],
    });
    expect(await entries()).toEqual([
      ['a/q1/0', {['_0_key']: 0, ['_0_value']: 3}],
      ['d/c1/h1', null],
      ['e/issue/i1', {id: 'i1', title: 'b'}],
      ['g/h1', null],
      ['m/c1/1', {}],
    ]);

    await expect(
      store.applySnapshotUpdate({
        baseCookie: 'not the cookie',
        cookie: '3',
        lastMutationIDChanges: {},
        parts: [],
      }),
    ).rejects.toThrow('unexpected base cookie for poke');

    // The clear is in the got queries; it removes the keys of every kind.
    await store.applySnapshotUpdate({
      baseCookie: '2',
      cookie: '3',
      lastMutationIDChanges: {},
      parts: [
        {
          gotQueriesPatch: [{op: 'clear'}],
          rowsPatch: [
            {op: 'put', tableName: 'issue', value: {id: 'i2', title: 'c'}},
          ],
        },
      ],
    });
    expect(await entries()).toEqual([['e/issue/i2', {id: 'i2', title: 'c'}]]);
  });
});

describe('ReplicacheMutationTransaction', () => {
  /**
   * A Replicache write transaction over a map, that logs every call made to
   * it. `fields` are the other properties it has.
   */
  function fakeRepTx(fields: object = {}) {
    const map = new Map<string, ReadonlyJSONValue>();
    const calls: unknown[][] = [];
    const repTx = {
      ...fields,
      has: (key: string) => {
        calls.push(['has', key]);
        return Promise.resolve(map.has(key));
      },
      get: (key: string) => {
        calls.push(['get', key]);
        return Promise.resolve(map.get(key));
      },
      set: (key: string, value: ReadonlyJSONValue) => {
        calls.push(['set', key, value]);
        map.set(key, value);
        return Promise.resolve();
      },
      del: (key: string) => {
        calls.push(['del', key]);
        return Promise.resolve(map.delete(key));
      },
    } as unknown as WriteTransaction;
    return {
      map,
      calls,
      repTx,
      tx: new ReplicacheMutationTransaction(repTx, schema),
    };
  }

  test('a row with a single primary key column is at e/<table>/<value>', async () => {
    const {map, calls, tx} = fakeRepTx();
    // Making the row reads nothing.
    const row = tx.row('issue', {id: 'i1', title: 'not part of the key'});
    expect(calls).toEqual([]);

    expect(await row.has()).toBe(false);
    expect(await row.get()).toBe(undefined);
    const value = {id: 'i1', title: 'a'};
    expect(await row.set(value)).toBe(undefined);
    expect(map.get('e/issue/i1')).toBe(value);
    expect(await row.has()).toBe(true);
    expect(await row.get()).toBe(value);
    expect(await row.delete()).toBe(undefined);
    expect(await row.has()).toBe(false);
    // Deleting a row that is not there does nothing.
    expect(await row.delete()).toBe(undefined);

    expect(calls).toEqual([
      ['has', 'e/issue/i1'],
      ['get', 'e/issue/i1'],
      ['set', 'e/issue/i1', value],
      ['has', 'e/issue/i1'],
      ['get', 'e/issue/i1'],
      ['del', 'e/issue/i1'],
      ['has', 'e/issue/i1'],
      ['del', 'e/issue/i1'],
    ]);
    expect([...map]).toEqual([]);
  });

  test('a number or boolean primary key value is in the key as a string', async () => {
    const {calls, tx} = fakeRepTx();
    await tx.row('issue', {id: 1}).has();
    await tx.row('issue', {id: true}).has();
    expect(calls).toEqual([
      ['has', 'e/issue/1'],
      ['has', 'e/issue/true'],
    ]);
  });

  test('a row with a compound primary key is at the hash of its values in the order of the schema', async () => {
    const {map, calls, tx} = fakeRepTx();
    const key = toPrimaryKeyString('issueLabel', ['issueID', 'labelID'], {
      issueID: 'i1',
      labelID: 'l1',
    });
    expect(key).toBe(COMPOUND_KEY);
    // Not the order of the columns of the row.
    const value = {labelID: 'l1', issueID: 'i1'};
    const row = tx.row('issueLabel', value);
    await row.set(value);
    expect(await row.has()).toBe(true);
    expect(await row.get()).toBe(value);
    await row.delete();
    expect(calls).toEqual([
      ['set', key, value],
      ['has', key],
      ['get', key],
      ['del', key],
    ]);
    expect([...map]).toEqual([]);

    // The other way around is another row.
    await tx.row('issueLabel', {issueID: 'l1', labelID: 'i1'}).has();
    expect(calls.at(-1)).not.toEqual(['has', key]);
  });

  test('a primary key value that cannot be in a key throws when the row is asked for', () => {
    const {calls, tx} = fakeRepTx();
    expect(() => tx.row('issue', {title: 'no id'})).toThrow(
      'Expected string, number or boolean. Got undefined',
    );
    expect(() => tx.row('issue', {id: null})).toThrow(
      'Expected string, number or boolean. Got null',
    );
    expect(() => tx.row('issueLabel', {issueID: 'i1'})).toThrow(
      'Expected string, number or boolean. Got undefined',
    );
    // No such table in the schema.
    expect(() => tx.row('notATable', {id: 'i1'})).toThrow('primaryKey');
    expect(calls).toEqual([]);
  });

  test('the row of a top-level aggregate is at a/<table without aggregate:>/<_0_key>', async () => {
    const {map, calls, tx} = fakeRepTx();
    const row = tx.aggregateRow('aggregate:q1', {['_0_key']: 0});
    expect(calls).toEqual([]);
    expect(await row.get()).toBe(undefined);
    const value = {['_0_key']: 0, ['_0_value']: 3};
    await row.set(value);
    expect(await row.get()).toBe(value);
    expect([...map]).toEqual([['a/q1/0', value]]);
    await row.delete();
    expect(calls).toEqual([
      ['get', 'a/q1/0'],
      ['set', 'a/q1/0', value],
      ['get', 'a/q1/0'],
      ['del', 'a/q1/0'],
    ]);
    expect([...map]).toEqual([]);
  });

  test('the row of a group is at its _0_key, whatever other columns the key has', async () => {
    const {calls, tx} = fakeRepTx();
    const group = groupKey(['i1']);
    const key = `a/q3:#group/${group}`;
    expect(aggregateRowKey('aggregate:q3:#group', {['_0_key']: group})).toBe(
      key,
    );
    const value = {issueID: 'i1', ['_0_key']: group, ['_0_value']: 1};
    await tx
      .aggregateRow('aggregate:q3:#group', {['_0_key']: group})
      .set(value);
    await tx.aggregateRow('aggregate:q3:#group', value).get();
    expect(calls).toEqual([
      ['set', key, value],
      ['get', key],
    ]);
  });

  test('the row of a relationship aggregate is at its correlation columns', async () => {
    const {calls, tx} = fakeRepTx();
    // One column: its value.
    const value = {issueID: 'i1', ['_0_value']: 2};
    await tx.aggregateRow('aggregate:q2:labels', {issueID: 'i1'}).set(value);
    // Several: the hash of their values, in the order of the sorted names.
    const compound = aggregateRowKey('aggregate:q2:labels', {
      a: 'x',
      b: 1,
    });
    expect(compound).toBe(COMPOUND_AGGREGATE_KEY);
    await tx.aggregateRow('aggregate:q2:labels', {b: 1, a: 'x'}).get();
    expect(calls).toEqual([
      ['set', 'a/q2:labels/i1', value],
      ['get', compound],
    ]);
  });

  test('an aggregate key value that cannot be in a key throws when the row is asked for', () => {
    const {calls, tx} = fakeRepTx();
    expect(() => tx.aggregateRow('aggregate:q1', {})).toThrow(
      'Expected string, number or boolean. Got undefined',
    );
    expect(() =>
      tx.aggregateRow('aggregate:q2:labels', {issueID: null}),
    ).toThrow('Expected string, number or boolean. Got null');
    expect(calls).toEqual([]);
  });

  test('two aggregate rows are the same row when they are at the same key', () => {
    const {calls, tx} = fakeRepTx();
    const row = tx.aggregateRow('aggregate:q2:labels', {issueID: 'i1'});
    expect(row.is(row)).toBe(true);
    expect(
      row.is(tx.aggregateRow('aggregate:q2:labels', {issueID: 'i1'})),
    ).toBe(true);
    expect(
      row.is(tx.aggregateRow('aggregate:q2:labels', {issueID: 'i2'})),
    ).toBe(false);
    expect(
      row.is(tx.aggregateRow('aggregate:q4:labels', {issueID: 'i1'})),
    ).toBe(false);
    // A single key column is in the key as a string, so 1 and '1' are the
    // same row. Several are not.
    expect(
      tx
        .aggregateRow('aggregate:q2:labels', {issueID: 1})
        .is(tx.aggregateRow('aggregate:q2:labels', {issueID: '1'})),
    ).toBe(true);
    expect(
      tx
        .aggregateRow('aggregate:q2:labels', {a: 1, b: 'x'})
        .is(tx.aggregateRow('aggregate:q2:labels', {a: '1', b: 'x'})),
    ).toBe(false);
    // A row of another store is not the same row.
    expect(
      row.is({
        get: () => Promise.resolve(undefined),
        set: () => Promise.resolve(),
        delete: () => Promise.resolve(),
        is: () => true,
      }),
    ).toBe(false);
    expect(calls).toEqual([]);
  });

  test('a query is got when its g/ key is there', async () => {
    const {map, calls, tx} = fakeRepTx();
    expect(await tx.isQueryGot('h1')).toBe(false);
    map.set('g/h1', null);
    expect(await tx.isQueryGot('h1')).toBe(true);
    expect(await tx.isQueryGot('h2')).toBe(false);
    expect(calls).toEqual([
      ['has', 'g/h1'],
      ['has', 'g/h1'],
      ['has', 'g/h2'],
    ]);
  });

  test('the client ID, the mutation ID and the reason', () => {
    const txWithReason = (reason: string) =>
      fakeRepTx({clientID: 'c1', mutationID: 7, reason}).tx;
    const tx = txWithReason('initial');
    expect(tx.clientID).toBe('c1');
    expect(tx.mutationID).toBe(7);
    expect(tx.reason).toBe('optimistic');
    expect(txWithReason('rebase').reason).toBe('rebase');
    // Everything that is not the first run is a rebase.
    expect(txWithReason('authoritative').reason).toBe('rebase');
  });

  test('the IVM branch and the token are those of the transaction data', () => {
    const branch = new IVMSourceBranch(schema.tables);
    const {calls, tx} = fakeRepTx({
      [zeroData]: {ivmSources: branch, token: 'the token', context: {}},
    });
    expect(tx.ivmBranch).toBe(branch);
    expect(tx.token).toBe('the token');
    expect(calls).toEqual([]);

    const {tx: noToken} = fakeRepTx({
      [zeroData]: {ivmSources: branch, token: undefined},
    });
    expect(noToken.ivmBranch).toBe(branch);
    expect(noToken.token).toBe(undefined);
  });

  test('transaction data without IVM sources has no branch and does not throw', () => {
    const {tx} = fakeRepTx({[zeroData]: {}});
    expect(tx.ivmBranch).toBe(undefined);
    expect(tx.token).toBe(undefined);
  });

  test('without transaction data the branch throws, and only when it is asked for', async () => {
    const {calls, tx} = fakeRepTx({
      clientID: 'c1',
      mutationID: 1,
      reason: 'initial',
    });
    expect(() => tx.ivmBranch).toThrow(
      'zero was not set on replicache internal options!',
    );
    expect(tx.token).toBe(undefined);
    // The rest works.
    expect(tx.clientID).toBe('c1');
    expect(tx.reason).toBe('optimistic');
    await tx.row('issue', {id: 'i1'}).set({id: 'i1'});
    expect(await tx.isQueryGot('h1')).toBe(false);
    expect(calls).toEqual([
      ['set', 'e/issue/i1', {id: 'i1'}],
      ['has', 'g/h1'],
    ]);
  });
});

describe('toReplicacheMutator', () => {
  test('calls the mutator with the transaction over the Replicache transaction, and the args', async () => {
    const sets: unknown[][] = [];
    const repTx = {
      clientID: 'c1',
      set: (key: string, value: ReadonlyJSONValue) => {
        sets.push([key, value]);
        return Promise.resolve();
      },
    } as unknown as WriteTransaction;
    const result = Promise.resolve('result');
    const seen: unknown[] = [];
    const mutator = toReplicacheMutator(
      schema,
      (tx: MutationTransaction, args: string) => {
        seen.push(tx.clientID, args);
        void tx.row('issueLabel', {issueID: 'i1', labelID: 'l1'}).set({});
        return result;
      },
    );
    // What the mutator returns is returned as it is.
    expect(mutator(repTx, 'args')).toBe(result);
    expect(seen).toEqual(['c1', 'args']);
    expect(sets).toEqual([[COMPOUND_KEY, {}]]);
    await result;
  });

  test('what the mutator throws is thrown, synchronously', () => {
    const error = new Error('thrown by the mutator');
    const mutator = toReplicacheMutator(schema, () => {
      throw error;
    });
    let thrown;
    try {
      void mutator({} as unknown as WriteTransaction, undefined);
    } catch (e) {
      thrown = e;
    }
    expect(thrown).toBe(error);
  });

  test('over Replicache: the first run of a mutator, with no transaction data', async () => {
    const seen: unknown[] = [];
    const rep = new ReplicacheImpl(
      {
        name: `replicache-client-store-test-${++repCount}-${Math.random()}`,
        kvStore: 'mem',
        mutators: {
          m: toReplicacheMutator(
            schema,
            async (tx: MutationTransaction, title: string) => {
              seen.push(tx.clientID, tx.mutationID, tx.reason, tx.token);
              try {
                seen.push(tx.ivmBranch);
              } catch (e) {
                seen.push(String(e));
              }
              const issue = tx.row('issue', {id: 'i1'});
              seen.push(await issue.has(), await issue.get());
              await issue.set({id: 'i1', title});
              seen.push(await issue.has(), await issue.get());

              const label = tx.row('issueLabel', {
                issueID: 'i1',
                labelID: 'l1',
              });
              await label.set({issueID: 'i1', labelID: 'l1'});
              const gone = tx.row('issue', {id: 'i2'});
              await gone.set({id: 'i2', title: 'gone'});
              await gone.delete();
              seen.push(await gone.has());

              const count = tx.aggregateRow('aggregate:q2:labels', {
                issueID: 'i1',
              });
              seen.push(await count.get());
              await count.set({issueID: 'i1', ['_0_value']: 1});
              seen.push(await tx.isQueryGot('h1'));
            },
          ),
        },
      },
      {
        enableMutationRecovery: false,
        enableScheduledRefresh: false,
        enableScheduledPersist: false,
        enablePullAndPushInOpen: false,
      },
    );
    try {
      await rep.mutate.m('a');
      expect(seen).toEqual([
        rep.clientID,
        1,
        'optimistic',
        undefined,
        'Error: zero was not set on replicache internal options!',
        false,
        undefined,
        true,
        {id: 'i1', title: 'a'},
        false,
        undefined,
        false,
      ]);
      expect(await rep.query(tx => tx.scan().entries().toArray())).toEqual([
        ['a/q2:labels/i1', {issueID: 'i1', ['_0_value']: 1}],
        ['e/issue/i1', {id: 'i1', title: 'a'}],
        [COMPOUND_KEY, {issueID: 'i1', labelID: 'l1'}],
      ]);
    } finally {
      await rep.close();
    }
  });
});
