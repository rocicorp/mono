import {describe, expect, test} from 'vitest';
import {MemStore} from '../../../../replicache/src/kv/mem-store.ts';
import type {EphemeralID} from '../../../../replicache/src/replicache-options.ts';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import type {MutationResult} from '../../../../zero-protocol/src/mutation.ts';
import type {
  GotQueryChange,
  MutationResultChange,
  SnapshotUpdatePart,
} from '../client-store.ts';
import {MutationTracker} from '../mutation-tracker.ts';
import {
  HubStorageError,
  InvalidSnapshotUpdateError,
  StoreClosedError,
  UnexpectedBaseCookieError,
} from './hub-protocol.ts';
import {MutationTransactionOverError} from './mutation-transaction.ts';
import {
  aggregateTables,
  appMutators,
  FakeServer,
  newHub,
  newStoreName,
  queries,
  queryID,
  recording,
  settle,
  TestTab,
  zql,
  type Run,
  type TestMutator,
} from './store-test-utils.ts';
import {UnknownMutatorError, type MutationTracking} from './tab-store.ts';

/** Sends tab stores the steps of a snapshot, as a server connection does. */
class Pokes {
  #version = 0;

  get cookie(): string | null {
    return this.#version === 0 ? null : String(this.#version).padStart(2, '0');
  }

  /** The next step, sent to each of `tabs`. */
  async poke(
    tabs: TestTab | TestTab[],
    part: SnapshotUpdatePart = {},
    lastMutationIDChanges: Record<string, number> = {},
  ): Promise<void> {
    const baseCookie = this.cookie;
    this.#version++;
    const update = {
      baseCookie,
      cookie: this.cookie ?? '',
      lastMutationIDChanges,
      parts: [part],
    };
    await Promise.all(
      [tabs].flat().map(tab => tab.store.applySnapshotUpdate(update)),
    );
  }
}

const issue = (id: string, open = true, rank = 1): Row => ({
  id,
  title: id,
  open,
  rank,
  ownerID: null,
});
const put = (tableName: string, value: Row) =>
  ({op: 'put', tableName, value}) as const;
const counter = (n: number, id = 'c') => put('counter', {id, n});

/** Without what a view adds to its rows. */
const plain = <T>(data: T): T => structuredClone(data);

/** A view of `query`, with what its listener was called with since. */
function watch<T>(view: {
  readonly data: T;
  addListener(listener: (data: unknown) => void): () => void;
}) {
  const seen: unknown[] = [];
  view.addListener(data => seen.push(structuredClone(data)));
  seen.length = 0;
  return seen;
}

async function setup(options: ConstructorParameters<typeof TestTab>[1] = {}) {
  const hub = newHub();
  const pokes = new Pokes();
  const runs: Run[] = [];
  const a = new TestTab(hub, {
    clientID: 'a',
    mutators: recording(appMutators, runs),
    ...options,
  });
  await a.store.ready;
  return {hub, pokes, a, runs};
}

describe('a tab store that starts', () => {
  test('has an ID, the client group ID and the cookie of the hub', async () => {
    const hub = newHub();
    const a = new TestTab(hub);
    const b = new TestTab(hub);
    await Promise.all([a.store.ready, b.store.ready]);
    expect(a.clientID).toMatch(/^[0-9a-v]{18}$/);
    expect(b.clientID).not.toBe(a.clientID);
    expect(await a.store.clientGroupID).toMatch(/^[0-9a-v]{18}$/);
    expect(await b.store.clientGroupID).toBe(await a.store.clientGroupID);
    expect(await a.store.cookie).toBeNull();
    expect(hub.clientIDs).toEqual([a.clientID, b.clientID]);

    const pokes = new Pokes();
    await pokes.poke(a, {rowsPatch: [counter(1)]});
    expect(await a.store.cookie).toBe('01');
    await settle();
    expect(await b.store.cookie).toBe('01');
    const c = new TestTab(hub);
    expect(await c.store.cookie).toBe('01');
    expect(c.rows('counter')).toEqual([{id: 'c', n: 1}]);
  });

  test('on a hub with pending mutations of a client that is gone: views start with the rows and the mutations', async () => {
    const hub = newHub(undefined, {pageBytes: 200});
    const pokes = new Pokes();
    const gone = new TestTab(hub, {clientID: 'gone'});
    await pokes.poke(gone, {
      rowsPatch: [
        counter(5),
        ...Array.from({length: 30}, (_, i) => put('issue', issue(`i${i}`))),
        put('member', {issueID: 'i1', userID: 'u1', role: 'owner'}),
      ],
    });
    await gone.mutate('bump', {id: 'c'}).client;
    await gone.mutate('bump', {id: 'd'}).client;
    await gone.mutate('join', {issueID: 'i1', userID: 'u2', role: 'guest'})
      .client;
    await settle();
    const pending = gone.store.pendingMutations();
    expect(pending.map(m => [m.clientID, m.id, m.name])).toEqual([
      ['gone', 1, 'bump'],
      ['gone', 2, 'bump'],
      ['gone', 3, 'join'],
    ]);
    gone.store.close();
    await settle();
    expect(hub.clientIDs).toEqual([]);

    const runs: Run[] = [];
    const b = new TestTab(hub, {
      clientID: 'b',
      mutators: recording(appMutators, runs),
    });
    let pushes = 0;
    b.store.onPendingMutations(() => pushes++);
    // Before the store has anything.
    const view = b.context.materialize(zql.counter.orderBy('id', 'asc'));
    const seen = watch(view);
    expect(view.data).toEqual([]);
    await b.store.ready;

    const counters = [
      {id: 'c', n: 6},
      {id: 'd', n: 1},
    ];
    expect(plain(view.data)).toEqual(counters);
    // In one step: no view of the rows without the mutations.
    expect(seen).toEqual([counters]);
    expect(b.rows('issue')).toHaveLength(30);
    expect(b.rows('member')).toEqual([
      {issueID: 'i1', userID: 'u1', role: 'owner'},
      {issueID: 'i1', userID: 'u2', role: 'guest'},
    ]);
    expect(b.received.filter(m => m.type === 'rows').length).toBeGreaterThan(3);
    // It ran them, as the other client's, and has them to push.
    expect(runs).toEqual([
      ['bump', 'gone', 1, 'rebase'],
      ['bump', 'gone', 2, 'rebase'],
      ['join', 'gone', 3, 'rebase'],
    ]);
    expect(b.store.pendingMutations()).toEqual(pending);
    expect(pushes).toBe(1);

    // Its own mutations are its own: they start at 1 and go after those.
    await b.mutate('bump', {id: 'c'}).client;
    await settle();
    expect(b.store.pendingMutations().at(-1)).toMatchObject({
      clientID: 'b',
      id: 1,
    });
    expect(plain(view.data)).toEqual([
      {id: 'c', n: 7},
      {id: 'd', n: 1},
    ]);

    // The server confirms the mutations of the client that is gone.
    await pokes.poke(b, {rowsPatch: [counter(6), counter(1, 'd')]}, {gone: 2});
    expect(b.store.pendingMutations().map(m => [m.clientID, m.id])).toEqual([
      ['gone', 3],
      ['b', 1],
    ]);
    expect(plain(view.data)).toEqual([
      {id: 'c', n: 7},
      {id: 'd', n: 1},
    ]);
  });

  test('moves synced aggregates by the pending mutations once views have registered them', async () => {
    const hub = newHub();
    const pokes = new Pokes();
    const a = new TestTab(hub, {clientID: 'a'});
    await pokes.poke(a, {
      rowsPatch: [
        put('issue', issue('i1')),
        put(aggregateTables.commentCount, {
          ['issue_id']: 'i1',
          ['_0_value']: 7,
        }),
      ],
    });
    await a.mutate('comment', {id: 'c1', issueID: 'i1', body: 'b'}).client;
    await settle();

    const b = new TestTab(hub, {clientID: 'b'});
    const view = b.context.materialize(queries.issuesWithCommentCount);
    await b.store.ready;
    expect(view.data.map(i => [i.id, i.comments])).toEqual([['i1', 8]]);
  });
});

describe('a local mutation', () => {
  test('runs on a fork, shows as one commit, and is sent to the hub', async () => {
    let entered = () => {};
    const inside = new Promise<void>(resolve => {
      entered = resolve;
    });
    let leave = () => {};
    const gate = new Promise<void>(resolve => {
      leave = resolve;
    });
    let read: number[] = [];
    const slow: TestMutator = async ({mutate, run}) => {
      await mutate.counter.upsert({id: 'c', n: 1});
      await mutate.issue.insert({id: 'i1', title: 't', open: true, rank: 1});
      // It reads what it wrote.
      read = (await run(zql.counter)).map(c => c.n);
      entered();
      await gate;
      await mutate.counter.update({id: 'c', n: 2});
      return 'done';
    };
    const {a} = await setup({mutators: {...appMutators, slow}});
    const counters = watch(a.context.materialize(zql.counter));
    const issues = watch(a.context.materialize(zql.issue));
    const commits = a.commits;

    const {client, server} = a.store.mutate('slow', {x: 1});
    expect(server).toBeUndefined();
    await inside;
    // The mutator has written, and nothing of it shows.
    expect(a.rows('counter')).toEqual([]);
    expect(a.rows('issue')).toEqual([]);
    expect(counters).toEqual([]);
    leave();
    expect(await client).toBe('done');
    expect(read).toEqual([1]);

    expect(a.rows('counter')).toEqual([{id: 'c', n: 2}]);
    expect(a.commits).toBe(commits + 1);
    expect(counters).toEqual([[{id: 'c', n: 2}]]);
    expect(issues).toHaveLength(1);

    // Sent, and not acknowledged yet: not to be pushed.
    const mutation = {
      clientID: 'a',
      id: 1,
      name: 'slow',
      args: {x: 1},
      timestamp: expect.any(Number),
    };
    expect(a.sent.at(-1)).toEqual({type: 'mutate', mutation});
    expect(a.store.unackedMutations()).toEqual([mutation]);
    expect(a.store.pendingMutations()).toEqual([]);
  });

  test('the hub echoing it moves it to what is pushed, and nothing else', async () => {
    const {a, runs} = await setup();
    const counters = watch(a.context.materialize(zql.counter));
    let pushes = 0;
    a.store.onPendingMutations(() => pushes++);
    const release = a.holdOutgoing();
    await a.mutate('bump', {id: 'c'}).client;
    await a.mutate('bump', {id: 'c'}).client;
    await settle();
    expect(a.store.unackedMutations().map(m => m.id)).toEqual([1, 2]);
    expect(pushes).toBe(0);
    const commits = a.commits;

    release();
    await settle();
    expect(a.received.slice(-2).map(m => m.type)).toEqual([
      'mutation',
      'mutation',
    ]);
    expect(a.store.unackedMutations()).toEqual([]);
    expect(a.store.pendingMutations().map(m => m.id)).toEqual([1, 2]);
    expect(pushes).toBe(2);
    // No run, no commit, no view told.
    expect(runs).toEqual([
      ['bump', 'a', 1, 'optimistic'],
      ['bump', 'a', 2, 'optimistic'],
    ]);
    expect(a.commits).toBe(commits);
    expect(counters).toHaveLength(2);
    const timestamp = a.store.pendingMutations()[0].timestamp;
    expect(Math.abs(Date.now() - timestamp)).toBeLessThan(10_000);
  });

  test('a mutator called with nothing gets undefined, and null when it runs again', async () => {
    const got: unknown[] = [];
    const noArgs: TestMutator = async ({mutate, tx}, args) => {
      got.push([tx.reason, args]);
      await mutate.counter.upsert({id: 'c', n: got.length});
    };
    const {a, pokes} = await setup({mutators: {noArgs}});
    await a.store.mutate('noArgs').client;
    await settle();
    expect(a.store.pendingMutations()[0].args).toBeNull();
    await pokes.poke(a, {rowsPatch: [counter(50, 'other')]});
    expect(got).toEqual([
      ['optimistic', undefined],
      ['rebase', null],
    ]);
  });

  test('the token of the transaction is the one the store has', async () => {
    const tokens: unknown[] = [];
    const token: TestMutator = ({tx}) => {
      tokens.push(tx.token);
      return Promise.resolve();
    };
    const {a} = await setup({mutators: {token}});
    await a.store.mutate('token').client;
    a.store.auth = 'secret';
    await a.store.mutate('token').client;
    a.store.auth = undefined;
    await a.store.mutate('token').client;
    expect(tokens).toEqual([undefined, 'secret', undefined]);
  });

  test('a mutator that throws: nothing shows, the ID is not used, the tracker is told', async () => {
    const calls: unknown[] = [];
    let ephemeral = 0;
    const tracker: MutationTracking = {
      trackMutation() {
        const ephemeralID = ++ephemeral as EphemeralID;
        calls.push(['track', ephemeralID]);
        return {ephemeralID, serverPromise: Promise.resolve('server')};
      },
      mutationIDAssigned: (ephemeralID, mutationID) =>
        calls.push(['assigned', ephemeralID, mutationID]),
      rejectMutation: (ephemeralID, e) =>
        calls.push(['reject', ephemeralID, String(e)]),
    };
    const {a, hub} = await setup({mutationTracker: tracker});
    const counters = watch(a.context.materialize(zql.counter));
    const commits = a.commits;
    const sent = a.sent.length;

    const broken = a.mutate('broken', {id: 'c'});
    // Told of the call at once, as Replicache does it.
    expect(calls).toEqual([['track', 1]]);
    await expect(broken.client).rejects.toThrow('broken');
    expect(await broken.server).toBe('server');
    expect(calls).toEqual([
      ['track', 1],
      ['assigned', 1, 1],
      ['reject', 1, 'Error: broken'],
    ]);
    expect(a.rows('counter')).toEqual([]);
    expect(counters).toEqual([]);
    expect(a.commits).toBe(commits);
    expect(a.sent).toHaveLength(sent);
    expect(a.store.unackedMutations()).toEqual([]);

    // The next one gets the ID the broken one did not use.
    await a.mutate('bump', {id: 'c'}).client;
    expect(calls.slice(3)).toEqual([
      ['track', 2],
      ['assigned', 2, 1],
    ]);
    await settle();
    expect(a.store.pendingMutations().map(m => [m.id, m.name])).toEqual([
      [1, 'bump'],
    ]);
    expect(a.rows('counter')).toEqual([{id: 'c', n: 1}]);

    // A name that is no mutator's is refused the same way.
    const unknown = a.store.mutate('nope', 1);
    await expect(unknown.client).rejects.toBeInstanceOf(UnknownMutatorError);
    expect(calls.at(-1)).toEqual([
      'reject',
      3,
      'UnknownMutatorError: There is no mutator nope',
    ]);
    // The CRUD mutation is not tracked.
    const crud: TestMutator = () => Promise.resolve();
    const b = new TestTab(hub, {
      mutators: {['_zero_crud']: crud},
      mutationTracker: tracker,
    });
    const before = calls.length;
    const result = b.store.mutate('_zero_crud', {ops: []});
    expect(result.server).toBeUndefined();
    await result.client;
    expect(calls).toHaveLength(before);
  });

  test('a row of the transaction used after the mutator returned throws', async () => {
    let late: Promise<unknown> | undefined;
    const leaky: TestMutator = ({mutate, tx}) => {
      const row = tx.row('counter', {id: 'c'});
      late = Promise.resolve().then(async () => {
        await new Promise(resolve => setTimeout(resolve, 0));
        await row.set({id: 'c', n: 99});
      });
      return mutate.counter.upsert({id: 'c', n: 1});
    };
    const {a} = await setup({mutators: {leaky}});
    await a.store.mutate('leaky').client;
    await expect(late).rejects.toThrow(MutationTransactionOverError);
    expect(a.rows('counter')).toEqual([{id: 'c', n: 1}]);
  });

  test('with the mutation tracker of today: the server result settles the mutation', async () => {
    const {a, pokes, hub} = await setup();
    const acked: unknown[] = [];
    const tracker = new MutationTracker(
      a.lc,
      upTo => acked.push(upTo),
      () => {},
    );
    const b = new TestTab(hub, {clientID: 'b', mutationTracker: tracker});
    tracker.setClientIDAndWatch(b.clientID, b.store);
    await b.store.ready;

    const ok = b.mutate('bump', {id: 'c'});
    const refused = b.mutate('bump', {id: 'c'});
    const refusal = refused.server?.catch((e: unknown) => e);
    await Promise.all([ok.client, refused.client]);
    await settle();
    await pokes.poke(
      a,
      {
        rowsPatch: [counter(1)],
        mutationsPatch: [
          {op: 'put', mutation: {id: {clientID: 'b', id: 1}, result: {}}},
          {
            op: 'put',
            mutation: {
              id: {clientID: 'b', id: 2},
              result: {error: 'app', message: 'no'},
            },
          },
        ],
      },
      {b: 2},
    );
    await settle();
    await ok.server;
    expect(await refusal).toMatchObject({message: 'no'});
    expect(acked).toEqual([{clientID: 'b', id: 2}]);
    expect(b.rows('counter')).toEqual([{id: 'c', n: 1}]);
  });
});

describe("another client's mutation", () => {
  test('with none of ours unacked: runs once and shows as one commit', async () => {
    const {a, hub, runs} = await setup();
    const b = new TestTab(hub, {clientID: 'b'});
    await b.store.ready;
    const counters = watch(a.context.materialize(zql.counter));
    let pushes = 0;
    a.store.onPendingMutations(() => pushes++);
    const commits = a.commits;

    await b.mutate('bump', {id: 'c'}).client;
    await settle();
    expect(runs).toEqual([['bump', 'b', 1, 'rebase']]);
    expect(a.commits).toBe(commits + 1);
    expect(counters).toEqual([[{id: 'c', n: 1}]]);
    expect(a.store.pendingMutations().map(m => m.clientID)).toEqual(['b']);
    expect(pushes).toBe(1);
  });

  test('with some of ours unacked: it goes before ours', async () => {
    const {a, hub, runs, pokes} = await setup();
    const b = new TestTab(hub, {clientID: 'b'});
    await b.store.ready;
    await pokes.poke(a, {rowsPatch: [put('list', {id: 'l', items: [0]})]});
    const lists = watch(a.context.materialize(zql.list));

    const release = a.holdOutgoing();
    await a.mutate('append', {id: 'l', item: 1}).client;
    await a.mutate('bump', {id: 'c'}).client;
    expect(lists).toEqual([[{id: 'l', items: [0, 1]}]]);
    const commits = a.commits;
    runs.length = 0;

    await b.mutate('append', {id: 'l', item: 2}).client;
    await settle();
    // The hub has b's first: ours run again, after it.
    expect(runs).toEqual([
      ['append', 'b', 1, 'rebase'],
      ['append', 'a', 1, 'rebase'],
      ['bump', 'a', 2, 'rebase'],
    ]);
    expect(a.rows('list')).toEqual([{id: 'l', items: [0, 2, 1]}]);
    // One commit, of the one row that is different.
    expect(a.commits).toBe(commits + 1);
    expect(lists).toEqual([
      [{id: 'l', items: [0, 1]}],
      [{id: 'l', items: [0, 2, 1]}],
    ]);
    expect(a.store.unackedMutations().map(m => m.id)).toEqual([1, 2]);

    release();
    await settle();
    // The hub's order is the one both have.
    const order = [
      ['b', 1],
      ['a', 1],
      ['a', 2],
    ];
    for (const tab of [a, b]) {
      expect(tab.store.pendingMutations().map(m => [m.clientID, m.id])).toEqual(
        order,
      );
      expect(tab.rows('list')).toEqual([{id: 'l', items: [0, 2, 1]}]);
      expect(tab.rows('counter')).toEqual([{id: 'c', n: 1}]);
    }
    // And nothing ran again for the echo.
    expect(runs).toHaveLength(3);
  });

  test('of a mutator this client does not have, or that throws here, is skipped and stays pending', async () => {
    const {a, hub} = await setup({
      mutators: {
        bump: appMutators.bump,
        onlyThere: () => Promise.reject(new Error('not here')),
      },
    });
    const b = new TestTab(hub, {
      clientID: 'b',
      mutators: {
        ...appMutators,
        onlyThere: ({mutate}) => mutate.counter.upsert({id: 'x', n: 1}),
      },
    });
    await b.store.ready;
    await b.mutate('double', {id: 'c'}).client;
    await b.store.mutate('onlyThere').client;
    await b.mutate('bump', {id: 'c'}).client;
    await settle();
    expect(a.rows('counter')).toEqual([{id: 'c', n: 1}]);
    expect(a.store.pendingMutations().map(m => m.name)).toEqual([
      'double',
      'onlyThere',
      'bump',
    ]);
    expect(a.log.filter(([level]) => level !== 'debug')).toEqual([
      ['error', 'Cannot rebase unknown mutator double'],
      [
        'info',
        'Rebase of mutator onlyThere threw, abandoning its prediction',
        expect.any(Error),
      ],
    ]);
  });
});

describe('a snapshot update', () => {
  test('with nothing pending is applied straight to the rows, as one commit of what is different', async () => {
    const {a, pokes, runs} = await setup();
    await pokes.poke(a, {
      rowsPatch: [
        counter(1),
        put('issue', issue('i1')),
        put('issue', issue('i2')),
        put('member', {issueID: 'i1', userID: 'u1', role: 'owner'}),
      ],
    });
    const counters = watch(a.context.materialize(zql.counter));
    const issues = watch(a.context.materialize(zql.issue.orderBy('id', 'asc')));
    const lists = watch(a.context.materialize(zql.list));
    const commits = a.commits;

    await pokes.poke(a, {
      rowsPatch: [
        // The same row again, put twice, and merged with what it has.
        counter(1),
        put('issue', issue('i1')),
        put('issue', issue('i1')),
        {op: 'update', tableName: 'issue', id: {id: 'i1'}, merge: {rank: 1}},
        // Changed and changed back within the update.
        counter(2),
        counter(1),
        // Added and removed within the update.
        put('issue', issue('i9')),
        {op: 'del', tableName: 'issue', id: {id: 'i9'}},
        {op: 'del', tableName: 'issue', id: {id: 'never'}},
        // What does change.
        {op: 'update', tableName: 'issue', id: {id: 'i2'}, merge: {rank: 7}},
        {
          op: 'del',
          tableName: 'member',
          id: {issueID: 'i1', userID: 'u1'},
        },
        put('member', {issueID: 'i2', userID: 'u1', role: 'guest'}),
      ],
    });
    // The update is applied when the promise resolves.
    expect(a.rows('issue')).toEqual([issue('i1'), issue('i2', true, 7)]);
    expect(a.rows('member')).toEqual([
      {issueID: 'i2', userID: 'u1', role: 'guest'},
    ]);
    expect(a.commits).toBe(commits + 1);
    expect(issues).toEqual([[issue('i1'), issue('i2', true, 7)]]);
    expect(counters).toEqual([]);
    expect(lists).toEqual([]);
    expect(runs).toEqual([]);

    // One that changes no row is no commit.
    await pokes.poke(a, {rowsPatch: [counter(1), put('issue', issue('i1'))]});
    await pokes.poke(a, {});
    expect(a.commits).toBe(commits + 1);
    expect(await a.store.cookie).toBe('04');
  });

  test('a clear removes the rows of every table, and what comes after it stays', async () => {
    const {a, pokes} = await setup();
    const counts = put(aggregateTables.commentCount, {
      ['issue_id']: 'i1',
      ['_0_value']: 2,
    });
    await pokes.poke(a, {
      rowsPatch: [
        counter(1),
        put('issue', issue('i1')),
        put('issue', issue('i2')),
        put('member', {issueID: 'i1', userID: 'u1', role: 'owner'}),
        counts,
        put(aggregateTables.issueCount, {['_0_key']: 0, ['_0_value']: 2}),
      ],
    });
    const issues = watch(a.context.materialize(zql.issue.orderBy('id', 'asc')));
    await pokes.poke(a, {
      rowsPatch: [
        put('issue', issue('gone')),
        {op: 'clear'},
        put('issue', issue('i2')),
        put('issue', issue('i3')),
      ],
    });
    expect(a.allRows()).toEqual({
      issue: [issue('i2'), issue('i3')],
      comment: [],
      counter: [],
      list: [],
      member: [],
      [aggregateTables.commentCount]: [],
      [aggregateTables.issueCount]: [],
      [aggregateTables.issuesByOpen]: [],
    });
    expect(issues).toEqual([[issue('i2'), issue('i3')]]);

    // With mutations pending: they run on what is left.
    await a.mutate('bump', {id: 'c'}).client;
    await a.mutate('closeIssue', {id: 'i2'}).client;
    await a.mutate('closeIssue', {id: 'i3'}).client;
    await settle();
    await pokes.poke(a, {
      rowsPatch: [counter(4), counts, {op: 'clear'}, put('issue', issue('i3'))],
    });
    expect(a.allRows()).toMatchObject({
      issue: [issue('i3', false)],
      counter: [{id: 'c', n: 1}],
      [aggregateTables.commentCount]: [],
    });
  });

  test('with a patch rebases what is pending: a mutator whose effect depends on a row the server changed', async () => {
    const {a, pokes, runs} = await setup();
    await pokes.poke(a, {rowsPatch: [counter(2), counter(7, 'other')]});
    const counters = watch(
      a.context.materialize(zql.counter.orderBy('id', 'asc')),
    );
    await a.mutate('double', {id: 'c'}).client;
    await a.mutate('bump', {id: 'c'}).client;
    await settle();
    expect(a.rows('counter')[0]).toEqual({id: 'c', n: 5});
    runs.length = 0;
    const commits = a.commits;

    // Elsewhere the counter moved, and so did a row no mutation wrote.
    await pokes.poke(a, {rowsPatch: [counter(10), counter(8, 'other')]});
    expect(runs).toEqual([
      ['double', 'a', 1, 'rebase'],
      ['bump', 'a', 2, 'rebase'],
    ]);
    expect(a.rows('counter')).toEqual([
      {id: 'c', n: 21},
      {id: 'other', n: 8},
    ]);
    expect(a.commits).toBe(commits + 1);
    expect(counters.at(-1)).toEqual([
      {id: 'c', n: 21},
      {id: 'other', n: 8},
    ]);
    expect(counters).toHaveLength(3);

    // The server ran the first: only the second is run from now on.
    await pokes.poke(a, {rowsPatch: [counter(20)]}, {a: 1});
    expect(runs.slice(2)).toEqual([['bump', 'a', 2, 'rebase']]);
    expect(a.store.pendingMutations().map(m => m.id)).toEqual([2]);
    expect(a.rows('counter')[0]).toEqual({id: 'c', n: 21});
    await pokes.poke(a, {rowsPatch: [counter(21)]}, {a: 2});
    expect(a.store.pendingMutations()).toEqual([]);
    expect(a.rows('counter')[0]).toEqual({id: 'c', n: 21});
    // Neither confirmation changed a row: no commit, no view told.
    expect(a.commits).toBe(commits + 1);
    expect(counters).toHaveLength(3);

    // Nothing is pending: the next update runs nothing.
    await pokes.poke(a, {rowsPatch: [counter(30)]});
    expect(runs).toHaveLength(3);
    expect(a.rows('counter')[0]).toEqual({id: 'c', n: 30});
  });

  test('a mutation that stops applying takes back what it wrote, and applies again when it can', async () => {
    const {a, pokes} = await setup();
    await pokes.poke(a, {rowsPatch: [put('issue', issue('i1'))]});
    const comments = watch(a.context.materialize(zql.comment));
    await a.mutate('comment', {id: 'c1', issueID: 'i1', body: 'hi'}).client;
    await a.mutate('join', {issueID: 'i1', userID: 'u1', role: 'owner'}).client;
    await settle();
    const c1 = {id: 'c1', issueID: 'i1', body: 'hi'};
    expect(a.rows('comment')).toEqual([c1]);

    // The issue was closed elsewhere: the comment no longer happens.
    await pokes.poke(a, {
      rowsPatch: [
        {
          op: 'update',
          tableName: 'issue',
          id: {id: 'i1'},
          merge: {open: false},
        },
      ],
    });
    expect(a.rows('comment')).toEqual([]);
    expect(a.rows('member')).toHaveLength(1);
    expect(comments).toEqual([[c1], []]);

    // Deleted, and there again.
    await pokes.poke(a, {
      rowsPatch: [{op: 'del', tableName: 'issue', id: {id: 'i1'}}],
    });
    expect(a.rows('comment')).toEqual([]);
    await pokes.poke(a, {rowsPatch: [put('issue', issue('i1'))]});
    expect(a.rows('comment')).toEqual([c1]);
    expect(comments).toEqual([[c1], [], [c1]]);

    // The server ran it when the issue was closed: it did nothing there.
    await pokes.poke(a, {}, {a: 1});
    expect(a.rows('comment')).toEqual([]);
    expect(a.rows('member')).toHaveLength(1);
    await pokes.poke(
      a,
      {
        rowsPatch: [
          put('member', {issueID: 'i1', userID: 'u1', role: 'owner'}),
        ],
      },
      {a: 2},
    );
    expect(a.store.pendingMutations()).toEqual([]);
    expect(a.rows('member')).toHaveLength(1);
  });

  test('a mutator that throws during rebase is skipped, logged, and stays pending', async () => {
    const {a, pokes} = await setup();
    await pokes.poke(a, {rowsPatch: [counter(1)]});
    await a.mutate('bumpUpTo', {id: 'c', max: 3}).client;
    await a.mutate('bump', {id: 'c'}).client;
    await settle();
    expect(a.rows('counter')).toEqual([{id: 'c', n: 3}]);
    a.log.length = 0;

    await pokes.poke(a, {rowsPatch: [counter(5)]});
    // Its prediction is dropped. The one after it still applies.
    expect(a.rows('counter')).toEqual([{id: 'c', n: 6}]);
    expect(a.log.filter(([level]) => level !== 'debug')).toEqual([
      [
        'info',
        'Rebase of mutator bumpUpTo threw, abandoning its prediction',
        expect.objectContaining({message: 'counter c is at 3'}),
      ],
    ]);
    expect(a.store.pendingMutations().map(m => m.name)).toEqual([
      'bumpUpTo',
      'bump',
    ]);
    // On a snapshot it can run on, it does again.
    await pokes.poke(a, {rowsPatch: [counter(0)]});
    expect(a.rows('counter')).toEqual([{id: 'c', n: 2}]);
  });

  test('views hear of exactly the rows that ended up different', async () => {
    const {a, pokes} = await setup();
    await pokes.poke(a, {
      rowsPatch: [counter(1), counter(1, 'd'), put('issue', issue('i1'))],
    });
    const c = watch(a.context.materialize(zql.counter.where('id', 'c')));
    const d = watch(a.context.materialize(zql.counter.where('id', 'd')));
    const issues = watch(a.context.materialize(zql.issue));
    const lists = watch(a.context.materialize(zql.list));

    await a.mutate('bump', {id: 'c'}).client;
    await a.mutate('append', {id: 'l', item: 1}).client;
    await settle();
    expect([c.length, d.length, issues.length, lists.length]).toEqual([
      1, 0, 0, 1,
    ]);
    const commits = a.commits;

    // A change to a row nothing pending wrote: that view only.
    await pokes.poke(a, {rowsPatch: [counter(5, 'd')]});
    expect([c.length, d.length, issues.length, lists.length]).toEqual([
      1, 1, 0, 1,
    ]);
    // The server confirms both with the rows they made: nothing is told.
    await pokes.poke(
      a,
      {rowsPatch: [counter(2), put('list', {id: 'l', items: [1]})]},
      {a: 2},
    );
    expect([c.length, d.length, issues.length, lists.length]).toEqual([
      1, 1, 0, 1,
    ]);
    expect(a.commits).toBe(commits + 1);
    expect(a.store.pendingMutations()).toEqual([]);
  });

  test('resolves for every tab store that delivers it, and is applied once', async () => {
    const {a, hub} = await setup();
    const b = new TestTab(hub, {clientID: 'b'});
    await b.store.ready;
    const pokes = new Pokes();
    const lists = [a, b].map(tab => watch(tab.context.materialize(zql.list)));
    const results: MutationResultChange[][] = [];
    a.store.watchMutationResults('a', changes => results.push([...changes]));
    await settle();
    results.length = 0;

    await a.mutate('append', {id: 'l', item: 1}).client;
    await settle();
    await pokes.poke(
      [a, b],
      {
        rowsPatch: [put('list', {id: 'l', items: [1]})],
        mutationsPatch: [
          {op: 'put', mutation: {id: {clientID: 'a', id: 1}, result: {}}},
        ],
      },
      {a: 1},
    );
    await pokes.poke([b, a], {
      rowsPatch: [put('list', {id: 'l', items: [1, 2]})],
    });
    for (const tab of [a, b]) {
      // Applied for the caller when its promise resolves.
      expect(tab.rows('list')).toEqual([{id: 'l', items: [1, 2]}]);
      expect(tab.received.filter(m => m.type === 'snapshot')).toHaveLength(2);
      expect(await tab.store.cookie).toBe('02');
    }
    expect(lists[0]).toHaveLength(2);
    expect(lists[1]).toHaveLength(2);
    expect(results).toEqual([[{mutationID: 1, result: {}}]]);
  });

  test('that does not start at the snapshot rejects as Replicache does, and one that is invalid applies nothing', async () => {
    const {a, pokes} = await setup();
    await pokes.poke(a, {rowsPatch: [counter(1)]});
    const error = await a.store
      .applySnapshotUpdate({
        baseCookie: '05',
        cookie: '06',
        lastMutationIDChanges: {},
        parts: [{rowsPatch: [counter(9)]}],
      })
      .catch((e: unknown) => e);
    expect(error).toBeInstanceOf(UnexpectedBaseCookieError);
    // What `PokeHandler` and `ZeroConnection` look for.
    expect(String(error)).toContain('unexpected base cookie for poke');
    expect(String(error)).toContain('unexpected base cookie');

    await expect(
      a.store.applySnapshotUpdate({
        baseCookie: '01',
        cookie: '02',
        lastMutationIDChanges: {},
        parts: [
          {rowsPatch: [counter(9), put('issue', {id: null, title: 'no id'})]},
        ],
      }),
    ).rejects.toBeInstanceOf(InvalidSnapshotUpdateError);
    expect(a.rows('counter')).toEqual([{id: 'c', n: 1}]);
    expect(await a.store.cookie).toBe('01');
  });
});

describe('mutators and aggregate rows', () => {
  test('a relationship aggregate and a group move with the mutations, and follow the server', async () => {
    const {a, pokes} = await setup();
    const counts = a.context.materialize(queries.issuesWithCommentCount);
    const groups = a.context.materialize(queries.issuesByOpen);
    const total = a.context.materialize(queries.issueCount);
    const commentCount = (id: string, n: number) =>
      put(aggregateTables.commentCount, {['issue_id']: id, ['_0_value']: n});
    const group = (open: boolean, n: number) =>
      put(aggregateTables.issuesByOpen, {
        open,
        ['_0_key']: String(open),
        ['_0_value']: n,
      });
    const issueCount = (n: number) =>
      put(aggregateTables.issueCount, {['_0_key']: 0, ['_0_value']: n});
    // Only the aggregates' rows are synced with the issues: not the comments.
    await pokes.poke(a, {
      rowsPatch: [
        put('issue', issue('i1')),
        put('issue', issue('i2')),
        commentCount('i1', 7),
        commentCount('i2', 0),
        group(true, 2),
        issueCount(2),
      ],
    });
    const state = () => ({
      comments: counts.data.map(i => [i.id, i.comments]),
      groups: groups.data.map(g => [g.open, g.count]),
      total: total.data,
    });
    expect(state()).toEqual({
      comments: [
        ['i1', 7],
        ['i2', 0],
      ],
      groups: [[true, 2]],
      total: 2,
    });

    await a.mutate('comment', {id: 'c1', issueID: 'i1', body: 'b'}).client;
    await a.mutate('closeIssue', {id: 'i2'}).client;
    await a.mutate('createIssue', {id: 'i3', title: 't', rank: 3}).client;
    await settle();
    expect(state()).toEqual({
      comments: [
        ['i1', 8],
        ['i2', 0],
        // Its count is not on the client.
        ['i3', 0],
      ],
      // A group that was not there was added by its first row.
      groups: [
        [false, 1],
        [true, 2],
      ],
      // No mutation moves a top-level aggregate.
      total: 2,
    });

    // The server's counts moved: what is pending moves them from there.
    await pokes.poke(a, {
      rowsPatch: [commentCount('i1', 20), group(true, 10), issueCount(11)],
    });
    expect(state()).toEqual({
      comments: [
        ['i1', 21],
        ['i2', 0],
        ['i3', 0],
      ],
      groups: [
        [false, 1],
        [true, 10],
      ],
      total: 11,
    });

    // Confirmed, with the server's rows: no count is moved twice.
    await pokes.poke(
      a,
      {
        rowsPatch: [
          commentCount('i1', 21),
          commentCount('i3', 0),
          put('issue', issue('i2', false)),
          put('issue', issue('i3', true, 3)),
          group(true, 10),
          group(false, 1),
          issueCount(12),
        ],
      },
      {a: 3},
    );
    expect(a.store.pendingMutations()).toEqual([]);
    expect(state()).toEqual({
      comments: [
        ['i1', 21],
        ['i2', 0],
        ['i3', 0],
      ],
      groups: [
        [false, 1],
        [true, 10],
      ],
      total: 12,
    });
  });

  test('a mutator reads its own writes and aggregate rows through its transaction', async () => {
    const reads: unknown[] = [];
    const key = {['_0_key']: 0};
    const inspect: TestMutator = async ({tx, mutate, run}) => {
      const total = tx.aggregateRow(aggregateTables.issueCount, key);
      const before = await total.get();
      const row = tx.row('issue', {id: 'i9'});
      const hadBefore = await row.has();
      await mutate.issue.insert({id: 'i9', title: 't', open: true, rank: 9});
      await total.set({
        ...key,
        ['_0_value']: Number(before?.['_0_value'] ?? 0) + 1,
      });
      reads.push({
        reason: tx.reason,
        before: before?.['_0_value'],
        after: (await total.get())?.['_0_value'],
        hadBefore,
        has: await row.has(),
        // A query of the mutator reads the row, and the aggregate when the
        // query is got.
        queried: (await run(zql.issue.where('id', 'i9'))).length,
        got: await tx.isQueryGot(queryID(queries.issueCount)),
        count: await run(queries.issueCount),
        // The main sources do not have it yet.
        same: total.is(tx.aggregateRow(aggregateTables.issueCount, key)),
      });
    };
    const {a, pokes} = await setup({mutators: {...appMutators, inspect}});
    const total = a.context.materialize(queries.issueCount);
    await pokes.poke(a, {
      gotQueriesPatch: [{op: 'put', hash: queryID(queries.issueCount)}],
      rowsPatch: [put(aggregateTables.issueCount, {...key, ['_0_value']: 4})],
    });
    await a.store.mutate('inspect').client;
    expect(total.data).toBe(5);
    await settle();
    await pokes.poke(a, {
      rowsPatch: [put(aggregateTables.issueCount, {...key, ['_0_value']: 9})],
    });
    expect(total.data).toBe(10);
    const read = {
      hadBefore: false,
      has: true,
      queried: 1,
      got: true,
      same: true,
    };
    expect(reads).toEqual([
      {...read, reason: 'optimistic', before: 4, after: 5, count: 5},
      {...read, reason: 'rebase', before: 9, after: 10, count: 10},
    ]);
  });
});

describe('the ClientStore', () => {
  test('watchGotQueries: what is got already first, asynchronously, then the changes', async () => {
    const hub = newHub();
    const pokes = new Pokes();
    const a = new TestTab(hub, {clientID: 'a'});
    const early: (readonly GotQueryChange[])[] = [];
    // Watched before the store is ready, and when nothing is got.
    a.store.watchGotQueries(changes => early.push(changes));
    expect(early).toEqual([]);
    await a.store.ready;
    await settle();
    expect(early).toEqual([[]]);

    await pokes.poke(a, {
      gotQueriesPatch: [
        {op: 'put', hash: 'h2'},
        {op: 'put', hash: 'h1'},
      ],
    });
    expect(early).toEqual([
      [],
      [
        {hash: 'h1', got: true},
        {hash: 'h2', got: true},
      ],
    ]);

    const calls: (readonly GotQueryChange[])[] = [];
    const stop = a.store.watchGotQueries(changes => calls.push(changes));
    expect(calls).toEqual([]);
    await settle();
    expect(calls).toEqual([
      [
        {hash: 'h1', got: true},
        {hash: 'h2', got: true},
      ],
    ]);

    // A change to other state, and one that leaves the same queries got,
    // make no call.
    await pokes.poke(a, {rowsPatch: [counter(1)]});
    await pokes.poke(a, {
      gotQueriesPatch: [
        {op: 'put', hash: 'h1'},
        {op: 'put', hash: 'h3'},
        {op: 'del', hash: 'h3'},
      ],
    });
    expect(calls).toHaveLength(1);
    await pokes.poke(a, {
      gotQueriesPatch: [
        {op: 'put', hash: 'h3'},
        {op: 'del', hash: 'h1'},
      ],
    });
    expect(calls[1]).toEqual([
      {hash: 'h1', got: false},
      {hash: 'h3', got: true},
    ]);
    // A clear, with what is put after it.
    await pokes.poke(a, {
      gotQueriesPatch: [{op: 'clear'}, {op: 'put', hash: 'h3'}],
    });
    expect(calls[2]).toEqual([{hash: 'h2', got: false}]);

    stop();
    await pokes.poke(a, {gotQueriesPatch: [{op: 'put', hash: 'h4'}]});
    expect(calls).toHaveLength(3);
    expect(early).toHaveLength(5);

    // Stopped before the first call: no call.
    const never: unknown[] = [];
    a.store.watchGotQueries(changes => never.push(changes))();
    await settle();
    expect(never).toEqual([]);

    // Another tab store hears of the same changes.
    const b = new TestTab(hub, {clientID: 'b'});
    const other: (readonly GotQueryChange[])[] = [];
    b.store.watchGotQueries(changes => other.push(changes));
    await b.store.ready;
    await settle();
    await pokes.poke(a, {gotQueriesPatch: [{op: 'del', hash: 'h4'}]});
    await settle();
    expect(other).toEqual([
      [
        {hash: 'h3', got: true},
        {hash: 'h4', got: true},
      ],
      [{hash: 'h4', got: false}],
    ]);
  });

  test('desiredQueries: of the given client, in order, as of the updates before', async () => {
    const {a, pokes} = await setup();
    expect(await a.store.desiredQueries('a')).toEqual(new Set());
    const poked = pokes.poke(a, {
      desiredQueriesPatches: {
        a: [
          {op: 'put', hash: 'q2'},
          {op: 'put', hash: 'q1'},
        ],
        ab: [{op: 'put', hash: 'q3'}],
      },
    });
    // Asked while the update is on its way: it is in the answer.
    const desired = await a.store.desiredQueries('a');
    await poked;
    expect([...desired]).toEqual(['q1', 'q2']);
    expect([...(await a.store.desiredQueries('ab'))]).toEqual(['q3']);
    await pokes.poke(a, {
      desiredQueriesPatches: {a: [{op: 'del', hash: 'q1'}]},
    });
    expect([...(await a.store.desiredQueries('a'))]).toEqual(['q2']);
  });

  test('watchMutationResults: what is there first, then what was reported or removed, by mutation ID', async () => {
    const hub = newHub();
    const pokes = new Pokes();
    const a = new TestTab(hub, {clientID: 'a'});
    const calls: MutationResultChange[][] = [];
    a.store.watchMutationResults('a', changes => calls.push([...changes]));
    expect(calls).toEqual([]);
    await a.store.ready;
    await settle();
    // Made when there is no result.
    expect(calls).toEqual([[]]);

    const result = (clientID: string, id: number, r: MutationResult = {}) =>
      ({
        op: 'put',
        mutation: {id: {clientID, id}, result: r},
      }) as const;
    const extra = {added: true};
    const no: MutationResult = {error: 'app', message: 'no', ...extra};
    await pokes.poke(a, {
      mutationsPatch: [
        result('a', 10),
        result('a', 9, no),
        result('b', 1),
        result('a1', 1),
      ],
    });
    // By mutation ID, 9 before 10, of this client only, with fields a
    // newer server added.
    expect(calls[1]).toEqual([
      {mutationID: 9, result: no},
      {mutationID: 10, result: {}},
    ]);

    // Another client's results, other state, and the same result again
    // make no call.
    await pokes.poke(a, {
      rowsPatch: [counter(1)],
      mutationsPatch: [result('b', 2), result('a', 10)],
    });
    expect(calls).toHaveLength(2);

    // A watcher that comes later starts with what is there.
    const late: MutationResultChange[][] = [];
    const stop = a.store.watchMutationResults('a', changes =>
      late.push([...changes]),
    );
    await settle();
    expect(late).toEqual([
      [
        {mutationID: 9, result: no},
        {mutationID: 10, result: {}},
      ],
    ]);

    await pokes.poke(a, {
      mutationsPatch: [
        {op: 'del', id: {clientID: 'a', id: 9}},
        {op: 'del', id: {clientID: 'a', id: 77}},
        {op: 'del', id: {clientID: 'b', id: 1}},
        result('a', 11),
        // Reported and removed in one update: never there.
        result('a', 12),
        {op: 'del', id: {clientID: 'a', id: 12}},
        // A result that is replaced is reported as the new one.
        result('a', 10, {data: 1}),
      ],
    });
    expect(calls[2]).toEqual([
      {mutationID: 9, result: undefined},
      {mutationID: 10, result: {data: 1}},
      {mutationID: 11, result: {}},
    ]);
    expect(late[1]).toEqual(calls[2]);

    stop();
    // A clear removes them all. What comes after it is there.
    await pokes.poke(a, {
      gotQueriesPatch: [{op: 'clear'}],
      mutationsPatch: [result('a', 13)],
    });
    expect(calls[3]).toEqual([
      {mutationID: 10, result: undefined},
      {mutationID: 11, result: undefined},
      {mutationID: 13, result: {}},
    ]);
    expect(late).toHaveLength(2);

    // The store has the results of its own client only.
    expect(() => a.store.watchMutationResults('b', () => {})).toThrow(
      'The store of client a has no mutation results of client b',
    );
  });

  test('a listener that throws is logged, and the others are still called', async () => {
    const {a, pokes} = await setup();
    const calls: unknown[] = [];
    a.store.watchGotQueries(() => {
      throw new Error('listener');
    });
    a.store.watchGotQueries(changes => calls.push(changes));
    await settle();
    await pokes.poke(a, {gotQueriesPatch: [{op: 'put', hash: 'h1'}]});
    expect(calls).toHaveLength(2);
    expect(a.log.filter(([level]) => level === 'error')).toEqual([
      ['error', 'A listener of the store threw', expect.any(Error)],
      ['error', 'A listener of the store threw', expect.any(Error)],
    ]);
    // And the store goes on.
    await a.mutate('bump', {id: 'c'}).client;
    expect(a.rows('counter')).toEqual([{id: 'c', n: 1}]);
  });
});

describe('two tab stores on one hub', () => {
  test.each([false, true])(
    'converge on the order of the hub for a mutator whose order shows, ports copying: %s',
    async copy => {
      const hub = newHub();
      const server = new FakeServer();
      const a = new TestTab(hub, {clientID: 'a', copy});
      const b = new TestTab(hub, {clientID: 'b', copy});
      await Promise.all([a.store.ready, b.store.ready]);
      const views = [a, b].map(tab => tab.context.materialize(zql.list));

      // Each runs its own first, then hears of the other's.
      // What a sends is slow to get to the hub at first.
      const release = a.holdOutgoing();
      const work: Promise<unknown>[] = [];
      for (let i = 0; i < 20; i += 2) {
        work.push(a.mutate('append', {id: 'l', item: i}).client);
        work.push(b.mutate('append', {id: 'l', item: i + 1}).client);
        if (i % 6 === 0) {
          await settle(1);
        }
        if (i === 8) {
          release();
        }
      }
      await Promise.all(work);
      await settle();
      const order = a.store.pendingMutations();
      expect(order).toHaveLength(20);
      expect(b.store.pendingMutations()).toEqual(order);
      const items = order.map(m => (m.args as {item: number}).item);
      // Not the order either of them ran them in.
      expect(items).not.toEqual(items.toSorted((x, y) => x - y));
      expect(plain(views[0].data)).toEqual([{id: 'l', items}]);
      expect(plain(views[1].data)).toEqual([{id: 'l', items}]);

      // The server runs them in that order, and both end up at its rows.
      await server.connect(a);
      await server.connect(b);
      await server.push(order);
      await server.sent();
      await settle();
      expect(server.rows('list')).toEqual([{id: 'l', items}]);
      for (const tab of [a, b]) {
        expect(tab.rows('list')).toEqual(server.rows('list'));
        expect(tab.store.pendingMutations()).toEqual([]);
      }
      expect(server.errors).toEqual([]);
    },
  );
});

describe('a tab store that is closed or fails', () => {
  test('tells the hub, and rejects what is asked of it', async () => {
    const calls: unknown[] = [];
    const tracker: MutationTracking = {
      trackMutation: () => ({
        ephemeralID: 1 as EphemeralID,
        serverPromise: Promise.resolve(),
      }),
      mutationIDAssigned: () => {},
      rejectMutation: (_, e) => calls.push(e),
    };
    let leave = () => {};
    const gate = new Promise<void>(resolve => {
      leave = resolve;
    });
    const slow: TestMutator = async ({mutate}) => {
      await gate;
      await mutate.counter.upsert({id: 'c', n: 1});
    };
    const {a, hub} = await setup({
      mutators: {...appMutators, slow},
      mutationTracker: tracker,
    });
    const b = new TestTab(hub, {clientID: 'b'});
    await b.store.ready;
    await a.mutate('bump', {id: 'x'}).client;
    await settle();

    // One mutation is running when it is closed.
    const running = a.store.mutate('slow').client;
    const pendingUpdate = a.store.applySnapshotUpdate({
      baseCookie: '09',
      cookie: '10',
      lastMutationIDChanges: {},
      parts: [],
    });
    a.store.close();
    a.store.close();
    expect(a.store.closed).toBe(true);
    leave();
    await expect(running).rejects.toBeInstanceOf(StoreClosedError);
    await expect(pendingUpdate).rejects.toBeInstanceOf(StoreClosedError);
    expect(calls).toHaveLength(1);
    expect(a.rows('counter')).toEqual([{id: 'x', n: 1}]);
    await expect(a.mutate('bump', {id: 'c'}).client).rejects.toBeInstanceOf(
      StoreClosedError,
    );
    await expect(a.store.desiredQueries('a')).rejects.toBeInstanceOf(
      StoreClosedError,
    );
    await expect(
      a.store.applySnapshotUpdate({
        baseCookie: null,
        cookie: '01',
        lastMutationIDChanges: {},
        parts: [],
      }),
    ).rejects.toBeInstanceOf(StoreClosedError);

    await settle();
    expect(a.sent.at(-1)).toEqual({type: 'bye'});
    expect(hub.clientIDs).toEqual(['b']);
    // What the hub had stored of it is still pending for the others.
    expect(b.store.pendingMutations().map(m => [m.clientID, m.id])).toEqual([
      ['a', 1],
    ]);
    expect(b.rows('counter')).toEqual([{id: 'x', n: 1}]);
  });

  test('closed before it is ready', async () => {
    const hub = newHub();
    const a = new TestTab(hub);
    const never: unknown[] = [];
    a.store.watchGotQueries(changes => never.push(changes));
    a.store.close();
    await expect(a.store.ready).rejects.toBeInstanceOf(StoreClosedError);
    await expect(a.store.cookie).rejects.toBeInstanceOf(StoreClosedError);
    await settle();
    expect(never).toEqual([]);
    expect(hub.clientIDs).toEqual([]);
  });

  test('when the hub fails: the store fails, says so once, and rejects', async () => {
    const store = new MemStore(newStoreName());
    const hub = newHub(store);
    const errors: Error[] = [];
    const a = new TestTab(hub, {onFatalError: e => errors.push(e)});
    await a.store.ready;
    // The store is closed behind the hub's back: its next write throws.
    await store.close();
    await a.mutate('bump', {id: 'c'}).client;
    await settle();
    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(HubStorageError);
    expect(errors[0].message).toContain('The hub failed storing a mutation');
    await expect(a.mutate('bump', {id: 'c'}).client).rejects.toBe(errors[0]);
    await expect(a.store.desiredQueries('a')).rejects.toBe(errors[0]);
    await expect(
      a.store.applySnapshotUpdate({
        baseCookie: null,
        cookie: '01',
        lastMutationIDChanges: {},
        parts: [],
      }),
    ).rejects.toBe(errors[0]);
    expect(errors).toHaveLength(1);

    // A tab store that starts on a hub that has failed never gets ready.
    const b = new TestTab(hub, {onFatalError: e => errors.push(e)});
    await expect(b.store.ready).rejects.toBeInstanceOf(HubStorageError);
    expect(errors).toHaveLength(2);
  });
});
