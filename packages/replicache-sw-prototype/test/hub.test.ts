import assert from 'node:assert/strict';
import {afterEach, test} from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import {MemStore} from '../../replicache/src/kv/mem-store.ts';
import type {Store} from '../../replicache/src/kv/store.ts';
import {Backend} from '../demo/backend.ts';
import {mutators} from '../demo/mutators.ts';
import {
  Hub,
  ProxyStore,
  Storage,
  Tabs,
  localPorts,
  Rep,
  type Down,
  type Entry,
  type JSONValue,
  type Puller,
  type PullRequest,
  type PushRequest,
  type Up,
} from '../src/mod.ts';

type Tab = Rep<typeof mutators>;

class CountingStorage extends Storage {
  gets = 0;
  scans = 0;

  override get(key: string) {
    this.gets++;
    return super.get(key);
  }

  override scan(prefix: string) {
    this.scans++;
    return super.scan(prefix);
  }
}

/**
 * Where the store is. `worker`: with the hub. `tab`: every tab has a store
 * object over the same data, and the hub reaches it through one of them.
 */
type Mode = 'worker' | 'tab';
let mode: Mode = 'worker';
/** The hub calls the server itself, as it does when given URLs. */
let direct = false;

/** Every scenario has to hold wherever the store is. */
function scenario(name: string, fn: () => Promise<void>) {
  for (const m of ['worker', 'tab'] as const) {
    test(`${name} [store in ${m}]`, () => {
      mode = m;
      return fn();
    });
  }
}

/** One browser profile: a backend, storage, a hub and any number of tabs. */
class World {
  readonly backend = new Backend();
  readonly storeName = `test${Math.random()}`;
  storage!: CountingStorage;
  /** The last value each tab's subscriptions delivered. */
  readonly shown = new Map<Tab, {k?: Entry[]; list?: JSONValue}>();
  readonly tabs = new Set<Tab>();
  /** Which tab ran each push and pull. */
  readonly asked: Tab[] = [];
  online = true;
  /** For the tabs opened from now on. */
  cacheLimit: number | undefined;
  delay = () => 0;
  hub!: Hub;

  /** The network as a tab sees it. Tests replace these to break it. */
  async call<R>(serve: () => R | Promise<R>): Promise<R> {
    await sleep(this.delay());
    if (!this.online) {
      throw new TypeError('offline');
    }
    const result = await serve();
    await sleep(this.delay());
    if (!this.online) {
      throw new TypeError('offline');
    }
    return result;
  }

  async openHub() {
    // A new worker knows only what the old one wrote.
    const tabs = new Tabs(50);
    this.storage = new CountingStorage(
      mode === 'tab' ? new ProxyStore(tabs) : new MemStore(this.storeName),
    );
    const network = direct
      ? {
          pusher: (r: PushRequest) => this.call(() => this.backend.push(r)),
          puller: (r: PullRequest) =>
            this.call(() => this.backend.pull(r as never)),
        }
      : {};
    this.hub = new Hub(this.storage, {
      ...network,
      pushDelay: 1,
      tabs,
      retryDelay: 2,
      pullInterval: null,
    });
  }

  openTab(
    options: {puller?: Puller; store?: (store: Store) => Store} = {},
  ): Tab {
    const network = options;
    const store = new MemStore(this.storeName);
    const [tabPort, hubPort] = localPorts<Up, Down>();
    this.hub.connect(hubPort);
    const tab: Tab = new Rep({
      port: tabPort,
      mutators,
      pusher: request => {
        this.asked.push(tab);
        return this.call(() => this.backend.push(request));
      },
      puller: request => {
        this.asked.push(tab);
        return (network.puller ?? (r => this.call(() => this.backend.pull(r as never))))(request);
      },
      store: mode === 'tab' ? (options.store?.(store) ?? store) : undefined,
      cacheLimit: this.cacheLimit,
    });
    this.tabs.add(tab);
    const shown: {k?: Entry[]; list?: JSONValue} = {};
    this.shown.set(tab, shown);
    tab.subscribe(tx => tx.scan({prefix: 'k'}), v => (shown.k = v));
    tab.subscribe(tx => tx.get('list'), v => (shown.list = v ?? null));
    return tab;
  }

  closeTab(tab: Tab) {
    tab.close();
    this.tabs.delete(tab);
  }

  /** What happens when the last tab closes: the worker goes away. */
  killHub() {
    this.tabs.forEach(tab => this.closeTab(tab));
    this.hub.close();
  }

  /** Waits until nothing is pending anywhere. */
  async settled() {
    await this.hub.ready;
    await until(
      () =>
        this.hub.pendingCount === 0 &&
        [...this.tabs].every(tab => tab.pendingCount === 0),
    );
  }
}

async function until(condition: () => boolean | Promise<boolean>) {
  for (let i = 0; i < 2000; i++) {
    if (await condition()) {
      return;
    }
    await sleep(1);
  }
  assert.fail('timed out');
}

const all = (tab: Tab): Promise<Entry[]> => tab.query(tx => tx.scan());
const get = (tab: Tab, key: string) => tab.query(tx => tx.get(key));

let world: World;

async function setup(m?: Mode, network: 'tabs' | 'hub' = 'tabs') {
  mode = m ?? mode;
  direct = network === 'hub';
  world = new World();
  await world.openHub();
  return world;
}

afterEach(() => world.killHub());

scenario('a mutation shows at once, reaches the other tab, then the server', async () => {
  const w = await setup();
  w.online = false;
  const a = w.openTab();
  const b = w.openTab();

  assert.equal(await a.mutate.increment({key: 'n', delta: 2}), 2);
  assert.equal(await get(a, 'n'), 2);
  // No server involved: the hub forwards the mutation and b runs it.
  await until(async () => (await get(b, 'n')) === 2);
  assert.equal(w.backend.pushes, 0);
  assert.equal(b.pendingCount, 1);

  w.online = true;
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['n', 2]]);
  assert.deepEqual(await all(a), [['n', 2]]);
  assert.deepEqual(await all(b), [['n', 2]]);
});

scenario('concurrent tabs converge on the hub order', async () => {
  const w = await setup();
  w.online = false;
  const a = w.openTab();
  const b = w.openTab();
  await Promise.all([a.ready, b.ready]);

  // Each tab first sees its own items, before the other's arrive.
  await Promise.all([
    a.mutate.append({key: 'l', item: 'a1'}),
    b.mutate.append({key: 'l', item: 'b1'}),
    a.mutate.append({key: 'l', item: 'a2'}),
    b.mutate.append({key: 'l', item: 'b2'}),
  ]);
  await until(() => a.pendingCount === 4 && b.pendingCount === 4);
  const offline = await get(a, 'l');
  assert.equal((offline as JSONValue[]).length, 4);
  assert.deepEqual(await get(b, 'l'), offline);

  w.online = true;
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['l', offline]]);
  assert.deepEqual(await get(a, 'l'), offline);
  assert.deepEqual(await get(b, 'l'), offline);
});

scenario('pending mutations of closed tabs survive a restart and get pushed', async () => {
  const w = await setup();
  w.online = false;
  const a = w.openTab();
  await a.mutate.increment({key: 'n', delta: 5});
  await a.mutate.touch({at: 1});
  await until(() => a.unackedCount === 0);
  const deadClientID = a.clientID;
  w.killHub();

  await w.openHub();
  const b = w.openTab();
  // b replays the dead tab's mutations under the dead tab's client ID.
  assert.deepEqual(await all(b), [
    ['n', 5],
    [`seen/${deadClientID}`, 1],
  ]);
  assert.equal(await b.mutate.increment({key: 'n', delta: 1}), 6);

  w.online = true;
  await w.settled();
  assert.equal(w.backend.clients.get(deadClientID)?.lastMutationID, 2);
  assert.deepEqual(w.backend.entries(), await all(b));
  assert.equal(await get(b, 'n'), 6);
});

scenario('a tab that closes right after mutating does not lose the mutation', async () => {
  const w = await setup();
  const a = w.openTab();
  const b = w.openTab();
  await a.mutate.increment({key: 'n', delta: 1});
  w.closeTab(a);
  await until(async () => (await get(b, 'n')) === 1);
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['n', 1]]);
});

scenario('server changes rebase pending mutations', async () => {
  const w = await setup();
  const a = w.openTab();
  await a.ready;
  await w.settled();
  // Another device increments on the server, while we are offline.
  w.online = false;
  const other = {clientID: 'other', id: 1, name: 'increment', timestamp: 0};
  await w.backend.push({
    clientGroupID: 'g2',
    mutations: [{...other, args: {key: 'n', delta: 10}}],
  });
  assert.equal(await a.mutate.increment({key: 'n', delta: 1}), 1);

  w.online = true;
  await w.settled();
  assert.equal(await get(a, 'n'), 11);
  assert.deepEqual(w.backend.entries(), [['n', 11]]);
});

scenario('subscriptions fire for the keys they read, once per change', async () => {
  const w = await setup();
  const a = w.openTab();
  const b = w.openTab();
  const seen: unknown[] = [];
  const lists: unknown[] = [];
  b.subscribe(tx => tx.get('n'), v => seen.push(v));
  b.subscribe(tx => tx.scan({prefix: 'item/'}), v => lists.push(v));

  await a.mutate.increment({key: 'n', delta: 1});
  await a.mutate.put({key: 'other', value: true});
  await a.mutate.put({key: 'item/1', value: 'x'});
  await w.settled();
  await a.mutate.increment({key: 'n', delta: 1});
  await w.settled();
  await until(() => seen.length === 3);

  // The confirming pulls change nothing visible, so they fire nothing.
  assert.deepEqual(seen, [undefined, 1, 2]);
  assert.deepEqual(lists, [[], [['item/1', 'x']]]);
});

scenario('requests do not grow with the number of tabs', async () => {
  const w = await setup();
  const tabs = Array.from({length: 10}, () => w.openTab());
  await Promise.all(tabs.map(tab => tab.ready));
  // Each hello asks for a pull. They coalesce; let those finish first.
  await sleep(20);
  assert.ok(w.backend.pulls <= 2, `${w.backend.pulls} pulls for 10 tabs`);
  const pulls = w.backend.pulls;
  await tabs[0].mutate.increment({key: 'n', delta: 1});
  await w.settled();
  await until(async () => (await get(tabs[9], 'n')) === 1);
  assert.equal(w.backend.pushes, 1);
  assert.equal(w.backend.pulls - pulls, 1);
});

/** Another device: changes the server without going through our hub. */
function elsewhere(w: World, id: number, entries: Record<string, JSONValue>) {
  return w.backend.push({
    clientGroupID: 'elsewhere',
    mutations: [
      {clientID: 'elsewhere', id, name: 'putAll', args: entries, timestamp: 0},
    ],
  });
}

scenario('a tab reads only the rows it asks for', async () => {
  const w = await setup();
  const entries: Record<string, JSONValue> = {};
  for (let i = 0; i < 1000; i++) {
    entries[`row/${i}`] = i;
  }
  await elsewhere(w, 1, entries);
  await elsewhere(w, 2, {'other/1': 'x', 'other/2': 'y'});
  const a = w.openTab();
  a.pull();
  await until(async () => (await w.storage.scan('')).length === 1002);
  w.killHub();
  await w.openHub();
  w.storage.gets = w.storage.scans = 0;

  const b = w.openTab();
  assert.equal(await get(b, 'row/7'), 7);
  assert.equal(await get(b, 'row/7'), 7);
  assert.equal(await get(b, 'row/nope'), undefined);
  assert.equal(await get(b, 'row/nope'), undefined);
  const others = () => b.query(tx => tx.scan({prefix: 'other/'}));
  assert.deepEqual(await others(), [
    ['other/1', 'x'],
    ['other/2', 'y'],
  ]);
  assert.equal(await get(b, 'other/1'), 'x');
  assert.equal(await get(b, 'other/3'), undefined);
  // 'list' is read by the subscription every test tab has, 'k' is scanned.
  assert.deepEqual([w.storage.gets, w.storage.scans], [3, 2]);

  // Changes to rows it knows arrive with the pull, without reading again.
  await elsewhere(w, 3, {'row/7': 'seven', 'other/3': 'z', 'row/8': 'unread'});
  b.pull();
  await until(async () => (await get(b, 'row/7')) === 'seven');
  assert.equal((await others()).length, 3);
  assert.deepEqual([w.storage.gets, w.storage.scans], [3, 2]);
  assert.equal(await get(b, 'row/8'), 'unread');
  assert.equal(w.storage.gets, 4);
});

scenario('a key written without being read still notifies when the server differs', async () => {
  const w = await setup();
  const a = w.openTab();
  await a.ready;
  w.online = false;
  await a.mutate.put({key: 'z', value: 1});
  const seen: unknown[] = [];
  // Served from the pending write. The tab never asks the hub for 'z'.
  a.subscribe(tx => tx.get('z'), v => seen.push(v));
  await until(() => seen.length === 1);

  // Another device overwrites it after our push lands, before our pull.
  w.delay = () => 20;
  w.online = true;
  await until(() => w.backend.rows.get('z')?.value === 1);
  await elsewhere(w, 1, {z: 5});
  await w.settled();
  await until(() => seen.length === 2);
  assert.deepEqual(seen, [1, 5]);
});

scenario('a transaction never sees two snapshots', async () => {
  const w = await setup();
  const a = w.openTab();
  await a.ready;
  let mixed = 0;
  let sawNew = 0;
  for (let i = 0; i < 150; i++) {
    // Both keys change in one server transaction, while the query is
    // between its two reads, neither of which the tab has cached.
    const query = a.query(async tx => {
      const x = await tx.get(`x${i}`);
      await sleep(i % 3);
      const y = await tx.get(`y${i}`);
      return [x, y];
    });
    await elsewhere(w, i + 1, {[`x${i}`]: i, [`y${i}`]: i});
    a.pull();
    const [x, y] = await query;
    mixed += x === y ? 0 : 1;
    sawNew += y === i ? 1 : 0;
  }
  assert.equal(mixed, 0);
  // Otherwise this test shows nothing.
  assert.ok(sawNew > 10, `only ${sawNew} queries saw the new snapshot`);
});

scenario('the tab last used talks to the server, and another takes over', async () => {
  const w = await setup();
  const a = w.openTab();
  const b = w.openTab();
  await Promise.all([a.ready, b.ready]);
  await sleep(20);
  w.asked.length = 0;

  await a.mutate.increment({key: 'n', delta: 1});
  await w.settled();
  assert.deepEqual(new Set(w.asked), new Set([a]));

  w.asked.length = 0;
  await b.mutate.increment({key: 'n', delta: 1});
  await w.settled();
  assert.deepEqual(new Set(w.asked), new Set([b]));

  // b goes away while it is pulling. a finishes the job.
  w.delay = () => 10;
  void b.mutate.increment({key: 'n', delta: 1});
  await until(() => w.backend.rows.get('n')?.value === 3);
  w.closeTab(b);
  w.delay = () => 0;
  await w.settled();
  assert.equal(await get(a, 'n'), 3);
});

scenario('a tab that never answers is passed over', async () => {
  const w = await setup();
  const a = w.openTab();
  await a.ready;
  await sleep(20);
  // Like a tab the browser froze: it is there, and nothing comes back.
  const frozen = w.openTab({puller: () => new Promise(() => {})});
  await frozen.mutate.increment({key: 'n', delta: 1});
  await until(async () => (await get(a, 'n')) === 1);
  await until(() => a.pendingCount === 0);
  assert.deepEqual(w.backend.entries(), [['n', 1]]);
});

scenario('rows no subscription reads are forgotten, and read again when needed', async () => {
  const w = await setup();
  const entries: Record<string, JSONValue> = {};
  for (let i = 0; i < 500; i++) {
    entries[`row/${i}`] = 'x'.repeat(100) + i;
  }
  await elsewhere(w, 1, entries);
  w.cacheLimit = 2000;
  const a = w.openTab();
  a.pull();
  await until(async () => (await w.storage.scan('row/')).length === 500);

  for (let i = 0; i < 500; i++) {
    assert.equal(await get(a, `row/${i}`), entries[`row/${i}`]);
    assert.ok(a.cacheSize <= 2000, `${a.cacheSize} bytes after ${i} reads`);
  }
  assert.ok(a.cacheSize > 1000, `${a.cacheSize} bytes: it should keep some`);
  assert.equal((await a.query(tx => tx.scan({prefix: 'row/'}))).length, 500);
  assert.ok(a.cacheSize <= 2000);

  // Forgotten, so asked for again. The last one read is still there, which
  // after the scan is the last in key order.
  const {gets} = w.storage;
  assert.equal(await get(a, 'row/99'), entries['row/99']);
  assert.equal(w.storage.gets, gets);
  assert.equal(await get(a, 'row/0'), entries['row/0']);
  assert.equal(w.storage.gets, gets + 1);

  // A change to a forgotten row is not missed, only not kept.
  await elsewhere(w, 2, {'row/7': 'seven'});
  a.pull();
  await until(async () => (await w.storage.get('row/7')) === 'seven');
  assert.equal(await get(a, 'row/7'), 'seven');
});

scenario('what subscriptions read is kept and they still hear of changes', async () => {
  const w = await setup();
  const entries: Record<string, JSONValue> = {list: [1]};
  for (let i = 0; i < 100; i++) {
    entries[`row/${i}`] = i;
    entries[`k${i}`] = i;
  }
  await elsewhere(w, 1, entries);
  // Nothing is kept unless a subscription needs it.
  w.cacheLimit = 0;
  const a = w.openTab();
  a.pull();
  await until(() => w.shown.get(a)?.k?.length === 100);
  // Everything is read at once. The subscribed scan of `k` is part of it,
  // and has to remain known in full when the rest is forgotten.
  assert.equal((await all(a)).length, 201);
  const kept = a.cacheSize;
  assert.ok(kept > 0);
  assert.equal(await get(a, 'row/5'), 5);
  assert.equal(a.cacheSize, kept);

  const {gets, scans} = w.storage;
  await elsewhere(w, 2, {k5: 'five', kNew: 'new', list: [1, 2], 'row/5': 'x'});
  a.pull();
  await until(() => w.shown.get(a)?.k?.length === 101);
  const shown = new Map(w.shown.get(a)!.k);
  assert.equal(shown.get('k5'), 'five');
  assert.equal(shown.get('kNew'), 'new');
  assert.deepEqual(w.shown.get(a)!.list, [1, 2]);
  // From memory: the subscriptions were told without asking the hub.
  assert.deepEqual([w.storage.gets, w.storage.scans], [gets, scans]);
  assert.equal(await get(a, 'row/5'), 'x');
});

test('given the means, the hub talks to the server and asks no tab', async () => {
  const w = await setup('worker', 'hub');
  const a = w.openTab();
  // Not even a tab that would never answer gets in the way.
  const frozen = w.openTab({puller: () => new Promise(() => {})});
  await frozen.mutate.increment({key: 'n', delta: 1});
  await a.mutate.increment({key: 'n', delta: 1});
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['n', 2]]);
  assert.equal(await get(a, 'n'), 2);

  w.online = false;
  await a.mutate.increment({key: 'n', delta: 1});
  await until(() => a.unackedCount === 0);
  assert.equal(a.pendingCount, 1);
  w.online = true;
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['n', 3]]);
  assert.deepEqual(w.asked, []);
});

/** A store that takes its time before each write, like a tab that was frozen. */
const slow = (store: Store, delay: () => number): Store => ({
  read: () => store.read(),
  write: async () => {
    await sleep(delay());
    return store.write();
  },
  close: () => store.close(),
  closed: false,
});

test('the tab holding the store closes during a write, and another finishes it', async () => {
  const w = await setup('tab');
  const a = w.openTab();
  const b = w.openTab({store: s => slow(s, () => 10)});
  await Promise.all([a.ready, b.ready]);
  await sleep(20);
  b.active();
  void a.mutate.increment({key: 'n', delta: 1});
  // The write is with b now, and b does not live to finish it.
  await sleep(5);
  w.closeTab(b);
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['n', 1]]);

  w.killHub();
  await w.openHub();
  assert.equal(await get(w.openTab(), 'n'), 1);
});

test('a write that a thawed tab applies late does not undo later writes', async () => {
  const w = await setup('tab');
  w.online = false;
  const a = w.openTab();
  let delay = 0;
  const b = w.openTab({store: s => slow(s, () => delay)});
  await Promise.all([a.ready, b.ready]);
  await sleep(20);
  b.active();
  // b gets the write of the first mutation and sits on it past the timeout.
  // a then does that write and the next one, and only then b does its own.
  // (A tab that mutates becomes the one the hub asks, hence b mutates.)
  delay = 120;
  await b.mutate.append({key: 'list', item: 1});
  await until(() => b.unackedCount === 0);
  delay = 0;
  await a.mutate.append({key: 'list', item: 2});
  await until(() => a.unackedCount === 0);
  await sleep(150);

  w.killHub();
  await w.openHub();
  assert.deepEqual(await get(w.openTab(), 'list'), [1, 2]);
});

function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

for (const seed of [1, 2, 3, 4, 5, 6, 7, 8]) {
  scenario(`fuzz ${seed}: nothing lost, nothing doubled, all tabs agree`, async () => {
    // Seeds 3 and 4 with the hub talking to the server itself.
    const w = await setup(undefined, seed === 3 || seed === 4 ? 'hub' : 'tabs');
    const rand = random(seed);
    const pick = <T>(items: Iterable<T>) => {
      const array = [...items];
      return array[Math.floor(rand() * array.length)];
    };
    w.delay = () => Math.floor(rand() * 4);
    // Every other seed with tabs that keep next to nothing in memory.
    w.cacheLimit = seed % 2 ? 50 : undefined;
    w.openTab();
    let increments = 0;
    const items: number[] = [];
    const work: Promise<unknown>[] = [];

    // Ports deliver asynchronously. A real tab or worker that dies can lose
    // what is still in flight; here we only kill once it has arrived.
    const delivered = () =>
      until(() => [...w.tabs].every(tab => tab.unackedCount === 0));

    for (let step = 0; step < 300; step++) {
      const r = rand();
      const tab = pick(w.tabs);
      const key = `k${Math.floor(rand() * 5)}`;
      if (r < 0.3) {
        increments++;
        work.push(tab.mutate.increment({key: 'count', delta: 1}));
      } else if (r < 0.55) {
        items.push(step);
        work.push(tab.mutate.append({key: 'list', item: step}));
      } else if (r < 0.7) {
        work.push(tab.mutate.put({key, value: step}));
      } else if (r < 0.76) {
        work.push(tab.mutate.del({key}));
      } else if (r < 0.81) {
        work.push(tab.query(tx => tx.get(key)));
        work.push(tab.query(tx => tx.scan({prefix: 'k1'})));
      } else if (r < 0.84) {
        w.openTab();
      } else if (r < 0.88 && w.tabs.size > 1) {
        await Promise.all(work);
        await delivered();
        w.closeTab(tab);
      } else if (r < 0.94) {
        w.online = !w.online;
      } else if (r < 0.96) {
        await Promise.all(work);
        await delivered();
        w.killHub();
        await w.openHub();
        w.openTab();
      } else {
        await sleep(Math.floor(rand() * 5));
      }
    }

    await Promise.all(work);
    w.online = true;
    w.openTab();
    await w.settled();

    const server = w.backend.entries();
    const state = new Map(server);
    assert.equal(state.get('count'), increments);
    assert.deepEqual(
      [...(state.get('list') as number[])].sort((a, b) => a - b),
      items,
    );
    for (const tab of w.tabs) {
      // What subscriptions last delivered, before anything reads it all.
      assert.deepEqual(
        w.shown.get(tab)!.k,
        server.filter(([key]) => key.startsWith('k')),
      );
      assert.deepEqual(w.shown.get(tab)!.list, state.get('list') ?? null);
      assert.deepEqual(await all(tab), server);
    }
    assert.deepEqual((await w.storage.load()).log, []);
    assert.deepEqual(
      await w.storage.scan(''),
      server,
    );
  });
}
