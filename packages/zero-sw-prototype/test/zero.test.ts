// Tabs that run ZQL and custom mutators over rows they got from a hub, which
// holds the one WebSocket to a Zero server.
import assert from 'node:assert/strict';
import {afterEach, test} from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import {openIssues, tableQuery, zql} from './app.ts';
import {eventually, plain, random, until, World, type AppTab} from './world.ts';

let w: World;
function setup() {
  w = new World();
  return w;
}
afterEach(() => w.killHub());

const n = (tab: AppTab, id = 'c') =>
  tab.rows('counter').find(row => row.id === id)?.n;

test('one connection for all tabs, syncing the union of what they want', async () => {
  setup();
  w.backend.set('issue', {id: '1', title: 'a', open: true, rank: 1});
  w.backend.set('counter', {id: 'c', n: 7});
  w.backend.set('secret', {id: 'x'});
  const a = w.openTab();
  const b = w.openTab();
  const issues = a.materialize(tableQuery('issue'));
  const counters = b.materialize(tableQuery('counter'));
  await eventually(() => [issues.data, counters.data], [
    [{id: '1', title: 'a', open: true, rank: 1}],
    [{id: 'c', n: 7}],
  ]);

  assert.equal(w.backend.opened, 1);
  assert.equal(w.backend.connections.size, 1);
  // What b wanted is there for a too. What nobody wanted is not.
  assert.deepEqual(a.rows('counter'), [{id: 'c', n: 7}]);
  assert.deepEqual(a.rows('secret'), []);
  assert.equal((await w.storage.scan('')).length, 2);

  // The server knows one client that wants things: the hub, not a tab.
  const [group] = w.backend.groups.values();
  assert.equal(group.desired.size, 1);
  const [hubClientID] = group.desired.keys();
  assert.ok(hubClientID !== a.clientID && hubClientID !== b.clientID);
  assert.equal(group.desired.get(hubClientID)!.size, 2);
});

test('a query is complete once the server has sent its rows', async () => {
  setup();
  w.backend.set('counter', {id: 'c', n: 7});
  const a = w.openTab();
  assert.deepEqual(await a.run(tableQuery('counter')), []);
  assert.deepEqual(plain(await a.run(tableQuery('counter'), {type: 'complete'})), [
    {id: 'c', n: 7},
  ]);
});

test('a tab that closes takes what only it wanted with it', async () => {
  setup();
  w.backend.set('issue', {id: '1', title: 'a', open: true, rank: 1});
  w.backend.set('counter', {id: 'c', n: 7});
  const a = w.openTab();
  const b = w.openTab();
  a.materialize(tableQuery('issue'));
  b.materialize(tableQuery('issue'));
  b.materialize(tableQuery('counter'));
  await eventually(() => a.rows('counter').length + a.rows('issue').length, 2);

  w.closeTab(b);
  await eventually(() => [a.rows('counter'), a.rows('issue').length], [[], 1]);
  assert.equal((await w.storage.scan('')).length, 1);
  assert.equal(w.backend.opened, 1);
});

test('a view that is destroyed gives up its query', async () => {
  setup();
  w.backend.set('counter', {id: 'c', n: 7});
  const a = w.openTab();
  const one = a.materialize(tableQuery('counter'));
  const two = a.materialize(tableQuery('counter'));
  await eventually(() => a.rows('counter').length, 1);
  one.destroy();
  await sleep(20);
  assert.equal(a.rows('counter').length, 1);
  two.destroy();
  await eventually(() => a.rows('counter').length, 0);
});

test('mutations of every tab go over the one socket under their own IDs', async () => {
  setup();
  const a = w.openTab();
  const b = w.openTab();
  a.materialize(tableQuery('counter'));
  b.materialize(tableQuery('counter'));
  await a.mutate.bump({id: 'c'}).client;
  // Optimistic: there before the server has heard of it.
  assert.equal(n(a), 1);
  await b.mutate.bump({id: 'c'}).server;
  await b.mutate.bump({id: 'c'}).server;
  await w.settled();

  assert.deepEqual(w.backend.rows('counter'), [{id: 'c', n: 3}]);
  const [group] = w.backend.groups.values();
  assert.equal(group.lmids.get(a.clientID), 1);
  assert.equal(group.lmids.get(b.clientID), 2);
  assert.equal(n(a), 3);
  assert.equal(n(b), 3);
  assert.equal(w.backend.opened, 1);
});

test('views in every tab follow the server from one poke', async () => {
  setup();
  const a = w.openTab();
  const b = w.openTab();
  const views = [a, b].map(tab => tab.materialize(tableQuery('counter')));
  w.backend.set('counter', {id: 'c', n: 41});
  await eventually(() => views.map(v => v.data), [
    [{id: 'c', n: 41}],
    [{id: 'c', n: 41}],
  ]);
  w.backend.del('counter', {id: 'c'});
  await eventually(() => views.map(v => v.data), [[], []]);
});

test('a ZQL view with a filter, an order and a relationship', async () => {
  setup();
  w.backend.set('issue', {id: 'i1', title: 'one', open: true, rank: 2});
  w.backend.set('issue', {id: 'i2', title: 'two', open: false, rank: 1});
  w.backend.set('comment', {id: 'c1', issueID: 'i1', body: 'hi'});
  const a = w.openTab();
  const b = w.openTab();
  const view = a.materialize(openIssues());
  b.materialize(openIssues());
  const titles = () =>
    view.data.map(issue => [issue.title, issue.comments.map(c => c.body)]);
  await eventually(titles, [['one', ['hi']]]);

  // Another tab's mutations show here, optimistically, with the server away.
  w.setDown(true);
  await b.mutate.createIssue({id: 'i0', title: 'zero', rank: 0}).client;
  await b.mutate.comment({id: 'c2', issueID: 'i0', body: 'first'}).client;
  await b.mutate.closeIssue({id: 'i1'}).client;
  await eventually(titles, [['zero', ['first']]]);

  w.setDown(false);
  await w.settled();
  assert.deepEqual(titles(), [['zero', ['first']]]);
  assert.deepEqual(
    w.backend.rows('issue').map(issue => [issue.id, issue.open]),
    [['i0', true], ['i1', false], ['i2', false]],
  );
});

test('a view hears of what changed and of nothing else', async () => {
  setup();
  const a = w.openTab();
  const view = a.materialize(tableQuery('counter'));
  const other = a.materialize(tableQuery('list'));
  await a.run(tableQuery('list'), {type: 'complete'});
  const seen: unknown[] = [];
  let others = 0;
  view.addListener(data => seen.push(structuredClone(data)));
  other.addListener(() => others++);
  seen.length = 0;
  others = 0;

  await a.mutate.bump({id: 'c'}).server;
  await w.settled();
  // Once for the mutation. The server confirming it changes nothing.
  assert.deepEqual(seen, [[{id: 'c', n: 1}]]);
  assert.equal(others, 0);
});

test('tabs agree on the order of mutations made at the same time', async () => {
  setup();
  const a = w.openTab();
  const b = w.openTab();
  const views = [a, b].map(tab => tab.materialize(tableQuery('list')));
  await a.run(tableQuery('list'), {type: 'complete'});
  w.setDown(true);
  // Each runs its own first, then hears of the other's.
  for (let i = 0; i < 20; i += 2) {
    void a.mutate.add({id: 'l', item: i});
    void b.mutate.add({id: 'l', item: i + 1});
  }
  await until(() => a.pendingCount === 20 && b.pendingCount === 20);
  await w.delivered();
  const items = () =>
    views.map(v => (v.data[0] as {items?: number[]} | undefined)?.items);
  await until(() => items()[0]?.length === 20 && items()[1]?.length === 20);
  assert.deepEqual(items()[0], items()[1]);

  w.setDown(false);
  await w.settled();
  assert.deepEqual(items()[0], w.backend.rows('list')[0].items);
  assert.deepEqual(items()[1], w.backend.rows('list')[0].items);
});

test('a change on the server rebases what is pending', async () => {
  setup();
  const a = w.openTab();
  a.materialize(tableQuery('counter'));
  a.materialize(tableQuery('issue'));
  a.materialize(tableQuery('comment'));
  w.backend.set('issue', {id: 'i1', title: 'one', open: true, rank: 1});
  await eventually(() => a.rows('issue').length, 1);

  w.setDown(true);
  await a.mutate.bump({id: 'c'}).client;
  await a.mutate.comment({id: 'c1', issueID: 'i1', body: 'hi'}).client;
  assert.equal(n(a), 1);
  assert.equal(a.rows('comment').length, 1);
  await w.delivered();

  // Meanwhile, elsewhere: the counter moved and the issue was closed.
  w.backend.set('counter', {id: 'c', n: 10});
  w.backend.set('issue', {id: 'i1', title: 'one', open: false, rank: 1});
  w.setDown(false);
  await w.settled();
  // The bump lands on the new value. The comment no longer happens.
  assert.equal(n(a), 11);
  assert.deepEqual(a.rows('comment'), []);
  assert.deepEqual(w.backend.rows('comment'), []);
});

test('a mutator that throws shows nothing and is not sent', async () => {
  setup();
  const a = w.openTab();
  a.materialize(tableQuery('counter'));
  const {client, server} = a.mutate.broken({id: 'c'});
  assert.deepEqual(await client, {type: 'error', message: 'Error: broken'});
  assert.deepEqual(await server, {type: 'error', message: 'Error: broken'});
  assert.equal(n(a), undefined);
  assert.equal(a.pendingCount, 0);
  // The next one gets the ID the broken one did not use.
  await a.mutate.bump({id: 'c'}).server;
  assert.equal(w.backend.groups.values().next().value!.lmids.get(a.clientID), 1);
});

test('what the server refuses is taken back, and the tab is told why', async () => {
  setup();
  w.backend.refuses.add('refused');
  const a = w.openTab();
  const b = w.openTab();
  a.materialize(tableQuery('counter'));
  b.materialize(tableQuery('counter'));
  await a.run(tableQuery('counter'), {type: 'complete'});
  const {client, server} = a.mutate.refused({id: 'c'});
  assert.deepEqual(await client, {type: 'success'});
  assert.equal(n(a), 1000);
  assert.deepEqual(await server, {
    type: 'error',
    message: 'refused',
    details: undefined,
  });
  await w.settled();
  assert.equal(n(a), undefined);
  assert.equal(n(b), undefined);

  // The hub tells the server it can drop the result.
  await eventually(() => w.backend.acked, [{clientID: a.clientID, id: 1}]);
  await eventually(() => w.backend.groups.values().next().value!.results, []);
});

test('when the socket drops, what is pending is sent again and nothing twice', async () => {
  setup();
  const a = w.openTab();
  const b = w.openTab();
  a.materialize(tableQuery('counter'));
  b.materialize(tableQuery('counter'));
  await a.mutate.bump({id: 'c'}).server;
  await w.settled();

  w.setDown(true);
  await a.mutate.bump({id: 'c'}).client;
  await b.mutate.bump({id: 'c'}).client;
  await w.delivered();
  // Shown everywhere with the server away.
  await until(() => n(a) === 3 && n(b) === 3);
  assert.equal(b.pendingCount, 2);
  await sleep(20);

  w.setDown(false);
  await w.settled();
  assert.deepEqual(w.backend.rows('counter'), [{id: 'c', n: 3}]);
  assert.equal(n(a), 3);
  assert.ok(w.backend.opened >= 2);
});

test('a new tab starts from the hub: rows, pending mutations, views made early', async () => {
  setup();
  w.backend.set('counter', {id: 'c', n: 5});
  const a = w.openTab();
  a.materialize(tableQuery('counter'));
  await eventually(() => n(a), 5);
  w.setDown(true);
  await a.mutate.bump({id: 'c'}).client;
  await a.mutate.bump({id: 'd'}).client;
  await w.delivered();

  const b = w.openTab();
  // Before the tab has anything.
  const view = b.materialize(zql.counter.orderBy('id', 'asc'));
  const seen: unknown[] = [];
  view.addListener(data => seen.push(structuredClone(data)));
  assert.deepEqual(view.data, []);
  await b.ready;
  const expected = [{id: 'c', n: 6}, {id: 'd', n: 1}];
  assert.deepEqual(plain(view.data), expected);
  // In one step: no view of the rows without the mutations.
  assert.deepEqual(seen.at(-1), expected);
  assert.ok(seen.length <= 2, `${seen.length} updates`);
  assert.equal(b.pendingCount, 2);

  w.setDown(false);
  await w.settled();
  assert.deepEqual(plain(view.data), expected);
});

test('a new hub pushes what closed tabs left, then says they are gone', async () => {
  setup();
  const a = w.openTab();
  a.materialize(tableQuery('counter'));
  await a.run(tableQuery('counter'), {type: 'complete'});
  w.setDown(true);
  await a.mutate.bump({id: 'c'}).client;
  await a.mutate.bump({id: 'c'}).client;
  await w.delivered();
  const dead = a.clientID;
  w.killHub();

  w.setDown(false);
  w.openHub();
  const b = w.openTab();
  b.materialize(tableQuery('counter'));
  await b.ready;
  // Stored rows and the dead tab's mutations, before any server.
  assert.equal(b.pendingCount, 2);
  assert.equal(n(b), 2);
  await w.settled();
  assert.deepEqual(w.backend.rows('counter'), [{id: 'c', n: 2}]);
  assert.equal(n(b), 2);
  // It was sent under the dead tab's ID, by a hub that never knew that tab.
  await until(() => w.backend.deleted.includes(dead));
  assert.ok(!w.backend.deleted.includes(b.clientID));
});

test('rows come under the names the app gave tables and columns', async () => {
  setup();
  w.backend.set('issue', {id: 'i1', title: 'one', open: true, rank: 1});
  const a = w.openTab();
  const view = a.materialize(tableQuery('comment'));
  a.materialize(tableQuery('issue'));
  await eventually(() => a.rows('issue').length, 1);
  await a.mutate.comment({id: 'c1', issueID: 'i1', body: 'hi'}).server;
  await w.settled();
  assert.deepEqual(plain(view.data), [{id: 'c1', issueID: 'i1', body: 'hi'}]);
  // A new hub reads them from storage the same way.
  w.killHub();
  w.openHub();
  const b = w.openTab();
  await b.ready;
  assert.deepEqual(b.rows('comment'), [{id: 'c1', issueID: 'i1', body: 'hi'}]);
  w.backend.del('comment', {id: 'c1'});
  b.materialize(tableQuery('comment'));
  await eventually(() => b.rows('comment'), []);
});

test('a table with a primary key of two columns', async () => {
  setup();
  const a = w.openTab();
  const b = w.openTab();
  const view = b.materialize(tableQuery('member'));
  a.materialize(tableQuery('member'));
  await a.mutate.join({org: 'o', user: 'u1', role: 'admin'}).server;
  await a.mutate.join({org: 'o', user: 'u2', role: 'guest'}).server;
  await a.mutate.join({org: 'o', user: 'u1', role: 'owner'}).server;
  await a.mutate.leave({org: 'o', user: 'u2'}).server;
  await w.settled();
  assert.deepEqual(plain(view.data), [{org: 'o', user: 'u1', role: 'owner'}]);
  assert.deepEqual(w.backend.rows('member'), plain(view.data));
  assert.equal((await w.storage.scan('')).length, 1);
});

test('a server that starts over makes the tabs start over', async () => {
  setup();
  w.backend.set('counter', {id: 'c', n: 5});
  w.backend.set('counter', {id: 'd', n: 6});
  const a = w.openTab();
  const view = a.materialize(zql.counter.orderBy('id', 'asc'));
  a.materialize(tableQuery('counter'));
  await eventually(() => view.data.length, 2);

  w.setDown(true);
  await a.mutate.bump({id: 'c'}).client;
  await w.delivered();
  w.backend.del('counter', {id: 'd'});
  w.backend.forget();
  w.setDown(false);
  await w.settled();
  // The row deleted meanwhile is gone, though no poke said so.
  assert.deepEqual(plain(view.data), [{id: 'c', n: 6}]);
  assert.deepEqual(w.backend.rows('counter'), [{id: 'c', n: 6}]);
});

test('the token of a tab is the token of the connection', async () => {
  setup();
  w.backend.token = 'good';
  const needs: string[] = [];
  const a = w.openTab({auth: 'stale', onNeedsAuth: m => needs.push(m)});
  a.materialize(tableQuery('counter'));
  void a.mutate.bump({id: 'c'});
  await eventually(() => needs, ['bad token']);
  // It does not keep trying with a token it knows is refused.
  const {opened} = w.backend;
  await sleep(50);
  assert.equal(w.backend.opened, opened);
  // A tab that comes later hears of it too.
  const b = w.openTab({onNeedsAuth: m => needs.push(m)});
  await eventually(() => needs.length, 2);

  b.setAuth('good');
  await w.settled();
  assert.equal(n(a), 1);
  assert.equal(w.backend.tokens.at(-1), 'good');

  // On a connection that is open, a new token is sent over it.
  const before = w.backend.opened;
  a.setAuth('newer');
  await eventually(() => w.backend.tokens.at(-1), 'newer');
  assert.equal(w.backend.opened, before);
});

for (const seed of [1, 2, 3, 4, 5, 6, 7, 8]) {
  test(`fuzz ${seed}: nothing lost, nothing doubled, all tabs and views agree`, async () => {
    setup();
    const rand = random(seed);
    const pick = <T>(items: Iterable<T>) => {
      const array = [...items];
      return array[Math.floor(rand() * array.length)];
    };
    const views = new Map<AppTab, ReturnType<typeof view>>();
    const view = (tab: AppTab) => ({
      list: tab.materialize(tableQuery('list')),
      counter: tab.materialize(tableQuery('counter')),
      open: tab.materialize(openIssues()),
    });
    const openTab = () => {
      const tab = w.openTab();
      views.set(tab, view(tab));
      return tab;
    };
    openTab();
    let bumps = 0;
    let issues = 0;
    const items: number[] = [];
    const work: Promise<unknown>[] = [];

    for (let step = 0; step < 250; step++) {
      const r = rand();
      const tab = pick(w.tabs);
      if (r < 0.25) {
        bumps++;
        work.push(tab.mutate.bump({id: 'c'}).client);
      } else if (r < 0.45) {
        items.push(step);
        work.push(tab.mutate.add({id: 'l', item: step}).client);
      } else if (r < 0.55) {
        const id = `i${issues++}`;
        work.push(tab.mutate.createIssue({id, title: id, rank: rand()}).client);
      } else if (r < 0.62 && issues > 0) {
        const issueID = `i${Math.floor(rand() * issues)}`;
        work.push(
          tab.mutate.comment({id: `c${step}`, issueID, body: 'b'}).client,
        );
      } else if (r < 0.67 && issues > 0) {
        const id = `i${Math.floor(rand() * issues)}`;
        work.push(tab.mutate.closeIssue({id}).client);
      } else if (r < 0.7) {
        // From elsewhere.
        w.backend.set('issue', {id: `x${step}`, title: 'x', open: true, rank: rand()});
      } else if (r < 0.77) {
        openTab();
      } else if (r < 0.82 && w.tabs.size > 1) {
        await Promise.all(work);
        await w.delivered();
        w.closeTab(tab);
      } else if (r < 0.9) {
        w.setDown(!w.backend.down);
      } else if (r < 0.93) {
        await Promise.all(work);
        await w.delivered();
        w.killHub();
        w.openHub();
        openTab();
      } else {
        await sleep(Math.floor(rand() * 5));
      }
    }

    await Promise.all(work);
    w.setDown(false);
    const last = openTab();
    await w.settled();
    await last.run(openIssues(), {type: 'complete'});
    await last.run(tableQuery('list'), {type: 'complete'});
    await last.run(tableQuery('counter'), {type: 'complete'});

    const {backend} = w;
    assert.equal(backend.rows('counter')[0]?.n ?? 0, bumps);
    assert.deepEqual(
      [...((backend.rows('list')[0]?.items as number[]) ?? [])].sort((a, b) => a - b),
      items,
    );
    const comments = backend.rows('comment');
    const expectedOpen = backend
      .rows('issue')
      .filter(issue => issue.open)
      .sort((a, b) => (a.rank as number) - (b.rank as number))
      .map(issue => ({
        ...issue,
        comments: comments.filter(c => c.issueID === issue.id),
      }));
    for (const tab of w.tabs) {
      const v = views.get(tab)!;
      await eventually(() => v.open.data, expectedOpen);
      await eventually(() => v.list.data, backend.rows('list'));
      await eventually(() => v.counter.data, backend.rows('counter'));
      // The views were kept up to date by changes. A query run now, from
      // scratch, has to give the same.
      assert.deepEqual(plain(await tab.run(openIssues())), plain(v.open.data));
      for (const table of ['counter', 'list', 'comment'] as const) {
        assert.deepEqual(tab.rows(table), backend.rows(table));
      }
      assert.deepEqual(
        tab.rows('issue'),
        backend.rows('issue').filter(issue => issue.open),
      );
    }
    assert.equal(
      (await w.storage.scan('')).length,
      ['counter', 'list', 'comment'].reduce(
        (sum, table) => sum + backend.rows(table).length,
        expectedOpen.length,
      ),
    );
    assert.equal(backend.connections.size, 1);
  });
}
