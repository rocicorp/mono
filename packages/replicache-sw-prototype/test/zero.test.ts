// The hub with one WebSocket to a Zero-like server, instead of push and pull.
import assert from 'node:assert/strict';
import {afterEach, test} from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import {MemStore} from '../../replicache/src/kv/mem-store.ts';
import {ZeroBackend} from '../demo/zero-backend.ts';
import {tableQuery, zeroMutators} from '../demo/zero-mutators.ts';
import {
  Hub,
  Storage,
  localPorts,
  Rep,
  type Down,
  type Entry,
  type Up,
} from '../src/mod.ts';
import {zeroLink, type Socket} from '../src/zero-link.ts';

type Tab = Rep<typeof zeroMutators>;

/** Two ends of a socket in memory. Messages arrive later, in order. */
function socketPair(): [Socket, Socket] {
  let open = true;
  const end = (other: () => Socket): Socket => ({
    binaryType: 'arraybuffer',
    onmessage: null,
    onclose: null,
    onerror: null,
    send(data) {
      setTimeout(() => open && other().onmessage?.({data}));
    },
    close() {
      if (open) {
        open = false;
        setTimeout(() => {
          a.onclose?.();
          b.onclose?.();
        });
      }
    },
  });
  const a: Socket = end(() => b);
  const b: Socket = end(() => a);
  return [a, b];
}

class World {
  readonly backend = new ZeroBackend();
  readonly storeName = `zero${Math.random()}`;
  readonly tabs = new Set<Tab>();
  storage!: Storage;
  hub!: Hub;

  openHub() {
    this.storage = new Storage(new MemStore(this.storeName));
    this.hub = new Hub(this.storage, {
      pushDelay: 1,
      retryDelay: 2,
      pullInterval: null,
      link: zeroLink({
        server: 'ws://zero.test',
        connectTimeout: 50,
        open: url => {
          const [client, server] = socketPair();
          this.backend.connect(url, server);
          return client;
        },
      }),
    });
  }

  openTab(...tables: string[]): Tab {
    const [tabPort, hubPort] = localPorts<Up, Down>();
    this.hub.connect(hubPort);
    const tab: Tab = new Rep({port: tabPort, mutators: zeroMutators});
    tables.forEach(table => tab.desire(tableQuery(table)));
    this.tabs.add(tab);
    return tab;
  }

  closeTab(tab: Tab) {
    tab.close();
    this.tabs.delete(tab);
  }

  killHub() {
    this.tabs.forEach(tab => this.closeTab(tab));
    this.hub.close();
  }

  setDown(down: boolean) {
    this.backend.down = down;
    if (down) {
      this.backend.dropAll();
    }
  }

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

const rows = (tab: Tab, table = ''): Promise<Entry[]> =>
  tab.query(tx => tx.scan({prefix: `e/${table}`}));
const n = async (tab: Tab, id: string) =>
  ((await tab.query(tx => tx.get(`e/counter/${id}`))) as {n: number} | undefined)?.n;

let world: World;
function setup() {
  world = new World();
  world.openHub();
  return world;
}
afterEach(() => world.killHub());

test('one connection for all tabs, syncing the union of what they want', async () => {
  const w = setup();
  w.backend.set('issue', {id: '1', title: 'a'});
  w.backend.set('comment', {id: '7', body: 'b'});
  w.backend.set('secret', {id: 'x'});
  const a = w.openTab('issue');
  const b = w.openTab('comment');
  await Promise.all([a.got('table:issue'), b.got('table:comment')]);

  assert.equal(w.backend.opened, 1);
  assert.equal(w.backend.connections.size, 1);
  // What b wanted is there for a too. What nobody wanted is not.
  assert.deepEqual(await rows(a), [
    ['e/comment/7', {id: '7', body: 'b'}],
    ['e/issue/1', {id: '1', title: 'a'}],
  ]);
  assert.equal((await w.storage.scan('')).length, 2);

  // The server knows one client that wants things: the hub, not a tab.
  const [group] = w.backend.groups.values();
  assert.equal(group.desired.size, 1);
  const [hubClientID] = group.desired.keys();
  assert.ok(hubClientID !== a.clientID && hubClientID !== b.clientID);
  assert.deepEqual([...group.desired.get(hubClientID)!.values()].sort(), [
    'comment',
    'issue',
  ]);
});

test('a tab that closes takes what only it wanted with it', async () => {
  const w = setup();
  w.backend.set('issue', {id: '1'});
  w.backend.set('comment', {id: '7'});
  const a = w.openTab('issue');
  const b = w.openTab('comment', 'issue');
  await b.got('table:comment');
  assert.equal((await rows(a)).length, 2);

  w.closeTab(b);
  await until(async () => (await w.storage.scan('')).length === 1);
  assert.deepEqual(await rows(a), [['e/issue/1', {id: '1'}]]);
  assert.equal(w.backend.opened, 1);
});

test('mutations of every tab go over the one socket under their own IDs', async () => {
  const w = setup();
  const a = w.openTab('counter');
  const b = w.openTab('counter');
  await a.mutate.bump({table: 'counter', id: 'c'});
  await b.mutate.bump({table: 'counter', id: 'c'});
  await b.mutate.bump({table: 'counter', id: 'c'});
  await w.settled();

  assert.deepEqual(w.backend.entries(), [['e/counter/c', {id: 'c', n: 3}]]);
  const [group] = w.backend.groups.values();
  assert.equal(group.lmids.get(a.clientID), 1);
  assert.equal(group.lmids.get(b.clientID), 2);
  assert.equal(await n(a, 'c'), 3);
  assert.equal(await n(b, 'c'), 3);
  assert.equal(w.backend.opened, 1);
});

test('a change on the server reaches every tab from one poke', async () => {
  const w = setup();
  const a = w.openTab('counter');
  const b = w.openTab('counter');
  const shown = new Map<Tab, unknown>();
  for (const tab of [a, b]) {
    tab.subscribe(tx => tx.get('e/counter/c'), v => shown.set(tab, v));
  }
  await a.got('table:counter');
  w.backend.set('counter', {id: 'c', n: 41});
  await until(() => [a, b].every(tab => (shown.get(tab) as any)?.n === 41));
  w.backend.set('counter', undefined, 'c');
  await until(() => [a, b].every(tab => shown.get(tab) === undefined));
});

test('when the socket drops, what is pending is sent again and nothing twice', async () => {
  const w = setup();
  const a = w.openTab('counter');
  const b = w.openTab('counter');
  await a.mutate.bump({table: 'counter', id: 'c'});
  await w.settled();

  w.setDown(true);
  await a.mutate.bump({table: 'counter', id: 'c'});
  await b.mutate.bump({table: 'counter', id: 'c'});
  await until(() => a.unackedCount + b.unackedCount === 0);
  // Shown everywhere with the server away.
  await until(async () => (await n(b, 'c')) === 3);
  assert.equal(b.pendingCount, 2);
  await sleep(20);

  w.setDown(false);
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['e/counter/c', {id: 'c', n: 3}]]);
  assert.equal(await n(a, 'c'), 3);
  assert.ok(w.backend.opened >= 2);
});

test('a new hub pushes what closed tabs left, then says they are gone', async () => {
  const w = setup();
  const a = w.openTab('counter');
  await a.got('table:counter');
  w.setDown(true);
  await a.mutate.bump({table: 'counter', id: 'c'});
  await a.mutate.bump({table: 'counter', id: 'c'});
  await until(() => a.unackedCount === 0);
  const dead = a.clientID;
  w.killHub();

  w.setDown(false);
  w.openHub();
  const b = w.openTab('counter');
  await w.settled();
  assert.deepEqual(w.backend.entries(), [['e/counter/c', {id: 'c', n: 2}]]);
  assert.equal(await n(b, 'c'), 2);
  // It was sent under the dead tab's ID, by a hub that never knew that tab.
  await until(() => w.backend.deleted.includes(dead));
  assert.ok(!w.backend.deleted.includes(b.clientID));
});

function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

for (const seed of [1, 2, 3, 4, 5, 6]) {
  test(`fuzz ${seed}: nothing lost, nothing doubled, all tabs agree`, async () => {
    const w = setup();
    const rand = random(seed);
    const pick = <T>(items: Iterable<T>) => {
      const array = [...items];
      return array[Math.floor(rand() * array.length)];
    };
    w.openTab('counter', 'list');
    let bumps = 0;
    const items: number[] = [];
    const work: Promise<unknown>[] = [];
    const delivered = () =>
      until(() => [...w.tabs].every(tab => tab.unackedCount === 0));

    for (let step = 0; step < 250; step++) {
      const r = rand();
      const tab = pick(w.tabs);
      if (r < 0.35) {
        bumps++;
        work.push(tab.mutate.bump({table: 'counter', id: 'c'}));
      } else if (r < 0.65) {
        items.push(step);
        work.push(tab.mutate.add({table: 'list', id: 'l', item: step}));
      } else if (r < 0.72) {
        work.push(rows(tab));
      } else if (r < 0.77) {
        w.openTab('counter', 'list');
      } else if (r < 0.82 && w.tabs.size > 1) {
        await Promise.all(work);
        await delivered();
        w.closeTab(tab);
      } else if (r < 0.9) {
        w.setDown(!w.backend.down);
      } else if (r < 0.93) {
        await Promise.all(work);
        await delivered();
        w.killHub();
        w.openHub();
        w.openTab('counter', 'list');
      } else {
        await sleep(Math.floor(rand() * 5));
      }
    }

    await Promise.all(work);
    w.setDown(false);
    const last = w.openTab('counter', 'list');
    await w.settled();
    await last.got('table:list');

    const server = new Map(w.backend.entries());
    assert.equal((server.get('e/counter/c') as any).n, bumps);
    assert.deepEqual(
      [...(server.get('e/list/l') as any).items].sort((a, b) => a - b),
      items,
    );
    for (const tab of w.tabs) {
      await until(async () => {
        try {
          assert.deepEqual(await rows(tab), w.backend.entries());
          return true;
        } catch {
          return false;
        }
      });
    }
    assert.deepEqual(await w.storage.scan(''), w.backend.entries());
    assert.equal(w.backend.connections.size, 1);
  });
}
