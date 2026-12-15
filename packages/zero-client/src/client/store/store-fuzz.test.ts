// Random mutations from several tab stores on one hub, tab stores that open
// and close, a server that runs the same mutators and sends every client the
// steps of its snapshot, and hubs that start again from storage. At the end
// everything has to be what the server has: the sources of every tab store,
// its views, a query run from scratch, and storage.
import {expect, test} from 'vitest';
import {MemStore} from '../../../../replicache/src/kv/mem-store.ts';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import {sourceNameFromKey} from '../keys.ts';
import type {Hub} from './hub.ts';
import {Storage} from './storage.ts';
import {
  aggregateTables,
  appMutators,
  FakeServer,
  newHub,
  newStoreName,
  queries,
  random,
  recording,
  settle,
  tableNames,
  TestTab,
  zql,
  type AppMutatorName,
  type Run,
} from './store-test-utils.ts';

const STEPS = 220;

/** What the runs went through, over all seeds: see the last test. */
const covered = {
  baseCookieErrors: 0,
  hubRestarts: 0,
  startsWithPending: 0,
  startsWithCatchUp: 0,
  rebaseRuns: 0,
  rebaseThrows: 0,
  mergedUpdates: 0,
  agreements: 0,
  agreementsWithPending: 0,
};

function cover(tab: TestTab): void {
  for (const message of tab.received) {
    if (message.type === 'init') {
      covered.startsWithPending += message.pending.length > 0 ? 1 : 0;
      covered.startsWithCatchUp += message.catchUp.length > 0 ? 1 : 0;
    }
  }
  for (const message of tab.sent) {
    if (message.type === 'snapshotUpdate' && message.update.parts.length > 1) {
      covered.mergedUpdates++;
    }
  }
  for (const [level, text] of tab.log) {
    if (level === 'info' && String(text).startsWith('Rebase of mutator')) {
      covered.rebaseThrows++;
    }
  }
}

const plain = <T>(data: T): T => structuredClone(data);

/** A tab store with long-lived views, a server connection and a pusher. */
class Session {
  readonly tab: TestTab;
  readonly views;
  readonly server: FakeServer;
  readonly isDown: () => boolean;
  #closed = false;

  constructor(
    hub: Hub,
    server: FakeServer,
    isDown: () => boolean,
    copy: boolean,
    delay: () => number,
    mutators: typeof appMutators,
  ) {
    this.server = server;
    this.isDown = isDown;
    this.tab = new TestTab(hub, {copy, mutators});
    const {context} = this.tab;
    // Made before the store has anything.
    this.views = {
      lists: context.materialize(zql.list),
      counters: context.materialize(zql.counter.orderBy('id', 'asc')),
      open: context.materialize(
        zql.issue
          .where('open', true)
          .related('comments', c => c.orderBy('id', 'asc'))
          .related('members')
          .orderBy('rank', 'asc')
          .orderBy('id', 'asc'),
      ),
      commentCounts: context.materialize(queries.issuesWithCommentCount),
      byOpen: context.materialize(queries.issuesByOpen),
      issueCount: context.materialize(queries.issueCount),
    };
    this.tab.store.onPendingMutations(() => {
      setTimeout(() => this.push(), delay());
    });
    void this.tab.store.ready.then(() => this.connect()).catch(() => {});
  }

  async connect(): Promise<void> {
    if (!this.#closed && !this.isDown()) {
      await this.server.connect(this.tab);
      this.push();
    }
  }

  /** As the pusher: everything the hub has stored and nobody confirmed. */
  push(): void {
    if (!this.#closed && !this.isDown()) {
      void this.server.push(this.tab.store.pendingMutations());
    }
  }

  close(): void {
    this.#closed = true;
    this.server.disconnect(this.tab);
    this.tab.store.close();
  }
}

test.each([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])(
  'fuzz %i: nothing lost, nothing doubled, every tab store, view and storage agree with the server',
  async seed => {
    const rand = random(seed);
    const int = (n: number) => Math.floor(rand() * n);
    const pick = <T>(items: Iterable<T>): T => {
      const array = [...items];
      return array[int(array.length)];
    };
    const storeName = newStoreName();
    const pageBytes = 300;
    const server = new FakeServer();
    const runs: Run[] = [];
    const mutators = recording(appMutators, runs);
    let hub = newHub(storeName, {pageBytes});
    let down = false;
    const sessions = new Set<Session>();
    const open = () => {
      const session = new Session(
        hub,
        server,
        () => down,
        rand() < 0.5,
        () => int(4),
        mutators,
      );
      sessions.add(session);
      return session;
    };
    const close = (session: Session) => {
      cover(session.tab);
      session.close();
      sessions.delete(session);
    };
    open();

    let bumps = 0;
    let issues = 0;
    const items: number[] = [];
    const work: Promise<unknown>[] = [];
    const mutate = <N extends AppMutatorName>(
      name: N,
      args: Parameters<TestTab['mutate']>[1],
    ) => {
      const {client} = pick(sessions).tab.store.mutate(name, args);
      // Counted when it ran: only then is it a mutation.
      const done = client.then(
        () => true,
        () => false,
      );
      work.push(done);
      return done;
    };
    const issueID = () => `i${int(Math.max(issues, 1))}`;
    const quiet = async () => {
      // What ran has been sent to the hub, and the hub has stored it.
      await Promise.all(work);
      await settle();
    };

    // With mutations pending, the rows are not the server's, but every tab
    // store has the same snapshot and the same pending mutations in the same
    // order, so they all have the same rows, and so has one that starts now
    // and runs it all for the first time.
    const agree = async () => {
      await quiet();
      const state = async () =>
        JSON.stringify(
          await Promise.all(
            Array.from(sessions, async ({tab}) => [
              await tab.store.cookie,
              tab.store.pendingMutations(),
              tab.store.unackedMutations().length,
            ]),
          ),
        );
      const fresh = open();
      await fresh.tab.store.ready;
      let before = '';
      for (let i = 0; ; i++) {
        await settle();
        const now = await state();
        const [first, ...rest] = JSON.parse(now) as unknown[];
        if (
          now === before &&
          rest.every(other => JSON.stringify(other) === JSON.stringify(first))
        ) {
          break;
        }
        before = now;
        expect(i, 'the tab stores settle').toBeLessThan(100);
      }
      const rows = fresh.tab.allRows();
      for (const {tab, views} of sessions) {
        expect(tab.allRows()).toEqual(rows);
        expect(plain(views.counters.data)).toEqual(rows.counter);
        expect(plain(views.lists.data)).toEqual(rows.list);
        expect(plain(views.commentCounts.data)).toEqual(
          plain(await tab.context.run(queries.issuesWithCommentCount)),
        );
      }
      covered.agreements++;
      covered.agreementsWithPending +=
        fresh.tab.store.pendingMutations().length > 0 ? 1 : 0;
      if (sessions.size > 3) {
        close(fresh);
      }
    };

    for (let step = 0; step < STEPS; step++) {
      if (rand() < 0.06) {
        await agree();
      }
      const r = rand();
      if (r < 0.14) {
        void mutate('bump', {id: 'b'}).then(ran => {
          bumps += ran ? 1 : 0;
        });
      } else if (r < 0.26) {
        items.push(step);
        void mutate('append', {id: 'l', item: step});
      } else if (r < 0.31) {
        void mutate('double', {id: 'c'});
      } else if (r < 0.36) {
        void mutate('bump', {id: 'c'});
      } else if (r < 0.4) {
        // Throws when the counter is high, the first time or later.
        void mutate('bumpUpTo', {id: 'c', max: 1 + int(40)});
      } else if (r < 0.42) {
        void mutate('broken', {id: 'c'});
      } else if (r < 0.5) {
        const id = `i${issues++}`;
        void mutate('createIssue', {id, title: id, rank: int(5)});
      } else if (r < 0.58) {
        void mutate('comment', {id: `c${step}`, issueID: issueID(), body: 'b'});
      } else if (r < 0.62) {
        void mutate('closeIssue', {id: issueID()});
      } else if (r < 0.64) {
        void mutate('deleteIssue', {id: issueID()});
      } else if (r < 0.69) {
        void mutate('join', {
          issueID: issueID(),
          userID: `u${int(3)}`,
          role: `r${step}`,
        });
      } else if (r < 0.72) {
        void mutate('leave', {issueID: issueID(), userID: `u${int(3)}`});
      } else if (r < 0.76) {
        // From elsewhere.
        const id = issueID();
        work.push(
          server
            .change(async m => {
              if (rand() < 0.5) {
                await m.issue.upsert({
                  id,
                  title: `x${step}`,
                  open: rand() < 0.7,
                  rank: int(5),
                });
              } else {
                await m.counter.upsert({id: 'c', n: int(30)});
              }
            })
            .then(() => {
              if (!down) {
                server.flush();
              }
            }),
        );
      } else if (r < 0.81) {
        open();
      } else if (r < 0.85 && sessions.size > 1) {
        await quiet();
        close(pick(sessions));
      } else if (r < 0.9) {
        down = !down;
        for (const session of sessions) {
          if (down) {
            server.disconnect(session.tab);
          } else {
            work.push(session.connect());
          }
        }
      } else if (r < 0.93) {
        // The hub's context goes away, with every tab store, and a new hub
        // starts on what was stored.
        await quiet();
        for (const session of [...sessions]) {
          close(session);
        }
        if (rand() < 0.5) {
          await hub.close();
        }
        hub = newHub(storeName, {pageBytes});
        covered.hubRestarts++;
        open();
      } else if (r < 0.96) {
        server.maxSteps = 1 + int(3);
        server.sendUpdates = rand() < 0.7;
      } else {
        await new Promise(resolve => setTimeout(resolve, int(5)));
      }
      if (rand() < 0.3) {
        await settle(1);
      }
    }

    await quiet();
    down = false;
    const last = open();
    for (const session of sessions) {
      session.tab.store.onPendingMutations(() => {});
      await session.connect();
    }
    // Until the server has run everything and every client has all of it.
    for (let i = 0; ; i++) {
      await settle();
      for (const session of sessions) {
        session.push();
      }
      await server.sent();
      await settle();
      const cookies = await Promise.all(
        Array.from(sessions, s => s.tab.store.cookie),
      );
      if (
        cookies.every(cookie => cookie === server.cookie) &&
        [...sessions].every(
          s =>
            s.tab.store.pendingMutations().length === 0 &&
            s.tab.store.unackedMutations().length === 0,
        )
      ) {
        break;
      }
      expect(i, 'the clients catch up with the server').toBeLessThan(200);
    }
    expect(server.errors).toEqual([]);
    covered.baseCookieErrors += server.baseCookieErrors;
    covered.rebaseRuns += runs.filter(run => run[3] === 'rebase').length;
    for (const {tab} of sessions) {
      cover(tab);
    }

    // Nothing lost and nothing doubled.
    expect(server.rows('counter').find(c => c.id === 'b')?.n ?? 0).toBe(bumps);
    const listed =
      (server.rows('list')[0]?.items as number[] | undefined) ?? [];
    expect(listed.toSorted((a, b) => a - b)).toEqual(items);
    expect(bumps + items.length).toBeGreaterThan(20);

    // What views should show, from the server's rows.
    const serverIssues = server.rows('issue');
    const comments = server.rows('comment');
    const members = server.rows('member');
    const expected = {
      lists: server.rows('list'),
      counters: server.rows('counter'),
      open: serverIssues
        .filter(i => i.open)
        .sort(
          (a, b) =>
            (a.rank as number) - (b.rank as number) ||
            (String(a.id) < String(b.id) ? -1 : 1),
        )
        .map(i => ({
          ...i,
          comments: comments.filter(c => c.issueID === i.id),
          members: members.filter(m => m.issueID === i.id),
        })),
      commentCounts: serverIssues.map(i => ({
        ...i,
        comments: comments.filter(c => c.issueID === i.id).length,
      })),
      byOpen: [false, true]
        .map(o => ({
          open: o,
          count: serverIssues.filter(i => i.open === o).length,
        }))
        .filter(g => g.count > 0),
      issueCount: serverIssues.length,
    };
    const all = server.allRows();
    expect(sessions.has(last)).toBe(true);
    for (const {tab, views} of sessions) {
      // The sources: every table, and the aggregate tables.
      expect(tab.allRows()).toEqual(all);
      // The views were kept up to date by changes.
      expect(plain(views.lists.data)).toEqual(expected.lists);
      expect(plain(views.counters.data)).toEqual(expected.counters);
      expect(plain(views.open.data)).toEqual(expected.open);
      expect(plain(views.commentCounts.data)).toEqual(expected.commentCounts);
      expect(
        plain(views.byOpen.data).toSorted((a, b) =>
          String(a.open) < String(b.open) ? -1 : 1,
        ),
      ).toEqual(expected.byOpen);
      expect(views.issueCount.data).toBe(expected.issueCount);
      // A query run now, from scratch, gives the same.
      expect(
        plain(
          await tab.context.run(
            zql.issue
              .where('open', true)
              .related('comments', c => c.orderBy('id', 'asc'))
              .related('members')
              .orderBy('rank', 'asc')
              .orderBy('id', 'asc'),
          ),
        ),
      ).toEqual(expected.open);
      expect(plain(await tab.context.run(zql.list))).toEqual(expected.lists);
      expect(tab.log.filter(([level]) => level === 'error')).toEqual([]);
    }

    // Storage: the rows of the server by table, its cookie, an empty log.
    await hub.close();
    const storage = new Storage(new MemStore(storeName), pageBytes);
    const {meta, log} = await storage.open();
    expect(meta?.cookie).toBe(server.cookie);
    expect(log).toEqual([]);
    const stored: Record<string, Row[]> = Object.fromEntries(
      [...tableNames, ...Object.values(aggregateTables)].map(t => [t, []]),
    );
    for (const prefix of ['a/', 'e/']) {
      for (const [key, row] of await storage.scan(prefix)) {
        stored[sourceNameFromKey(key)].push(row as Row);
      }
    }
    const byJSON = (rows: Row[]) => rows.map(r => JSON.stringify(r)).sort();
    for (const [table, rows] of Object.entries(all)) {
      expect(byJSON(stored[table]), `stored rows of ${table}`).toEqual(
        byJSON(rows),
      );
    }
  },
  60_000,
);

test('the fuzz went through what it is for', () => {
  expect(covered.hubRestarts).toBeGreaterThan(5);
  expect(covered.startsWithPending).toBeGreaterThan(5);
  expect(covered.baseCookieErrors).toBeGreaterThan(5);
  expect(covered.mergedUpdates).toBeGreaterThan(5);
  expect(covered.rebaseRuns).toBeGreaterThan(500);
  expect(covered.rebaseThrows).toBeGreaterThan(5);
  expect(covered.agreementsWithPending).toBeGreaterThan(20);
  // Seen, for the record: how often rows committed while a tab store was
  // being sent them is up to timing.
  expect(covered.startsWithCatchUp).toBeGreaterThanOrEqual(0);
});
