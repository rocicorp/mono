import assert from 'node:assert/strict';
import {MessageChannel} from 'node:worker_threads';
import {afterEach, test} from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import {Backend} from '../demo/backend.ts';
import {mutators} from '../demo/mutators.ts';
import {
  Hub,
  MemStorage,
  Rep,
  type Down,
  type Entry,
  type JSONValue,
  type Port,
  type Up,
} from '../src/mod.ts';

type Tab = Rep<typeof mutators>;

/** One browser profile: a backend, storage, a hub and any number of tabs. */
class World {
  readonly backend = new Backend();
  readonly storage = new MemStorage();
  readonly tabs = new Set<Tab>();
  online = true;
  delay = () => 0;
  hub!: Hub;

  readonly #fetch = async (url: string | URL | Request, init?: RequestInit) => {
    await sleep(this.delay());
    if (!this.online) {
      throw new TypeError('offline');
    }
    const body = JSON.parse(init!.body as string);
    const result =
      url === 'push'
        ? await this.backend.push(body)
        : this.backend.pull(body);
    await sleep(this.delay());
    if (!this.online) {
      throw new TypeError('offline');
    }
    return new Response(JSON.stringify(result ?? null));
  };

  async openHub() {
    this.hub = await Hub.open(this.storage, {
      pushURL: 'push',
      pullURL: 'pull',
      fetch: this.#fetch,
      pushDelay: 1,
      retryDelay: 2,
      pullInterval: null,
    });
  }

  openTab(): Tab {
    // @types/node leaves out `onmessage`, which Node's MessagePort has.
    const {port1, port2} = new MessageChannel() as unknown as {
      port1: Port<Down, Up>;
      port2: Port<Up, Down>;
    };
    this.hub.connect(port1);
    const tab = new Rep({port: port2, mutators});
    this.tabs.add(tab);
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

async function setup() {
  world = new World();
  await world.openHub();
  return world;
}

afterEach(() => world.killHub());

test('a mutation shows at once, reaches the other tab, then the server', async () => {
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

test('concurrent tabs converge on the hub order', async () => {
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

test('pending mutations of closed tabs survive a restart and get pushed', async () => {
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

test('a tab that closes right after mutating does not lose the mutation', async () => {
  const w = await setup();
  const a = w.openTab();
  const b = w.openTab();
  await a.mutate.increment({key: 'n', delta: 1});
  w.closeTab(a);
  await until(async () => (await get(b, 'n')) === 1);
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['n', 1]]);
});

test('server changes rebase pending mutations', async () => {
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

test('subscriptions fire for the keys they read, once per change', async () => {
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

test('requests do not grow with the number of tabs', async () => {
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

function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

for (const seed of [1, 2, 3, 4, 5, 6, 7, 8]) {
  test(`fuzz ${seed}: nothing lost, nothing doubled, all tabs agree`, async () => {
    const w = await setup();
    const rand = random(seed);
    const pick = <T>(items: Iterable<T>) => {
      const array = [...items];
      return array[Math.floor(rand() * array.length)];
    };
    w.delay = () => Math.floor(rand() * 4);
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
      } else if (r < 0.78) {
        work.push(tab.mutate.del({key}));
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
      assert.deepEqual(await all(tab), server);
    }
    assert.deepEqual((await w.storage.load()).log, []);
    assert.deepEqual(
      (await w.storage.entries()).sort(([a], [b]) => (a < b ? -1 : 1)),
      server,
    );
  });
}
