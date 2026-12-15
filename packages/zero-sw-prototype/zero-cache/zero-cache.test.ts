// The hub's socket link against the real zero-cache, from the published
// @rocicorp/zero package, with Postgres behind it. See README.md here for
// what it needs. The scenarios are those of ../test/zero.test.ts.
import assert from 'node:assert/strict';
import {spawn, type ChildProcess} from 'node:child_process';
import {mkdtempSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {after, afterEach, before, test} from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import postgres from 'postgres';
import {MemStore} from '../../replicache/src/kv/mem-store.ts';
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
import {clientSchema, createTables, startAPI} from './app.ts';

const PG = process.env.ZC_PG ?? 'postgres://postgres@127.0.0.1:5433';
const here = import.meta.dirname;
const database = `zc_${Date.now().toString(36)}`;
const upstream = `${PG}/${database}`;

let sql: postgres.Sql;
let zeroCache: ChildProcess;
let server: string;
let api: Awaited<ReturnType<typeof startAPI>>;
const log: string[] = [];

before(async () => {
  const admin = postgres(`${PG}/postgres`, {onnotice: () => {}});
  await admin.unsafe(`CREATE DATABASE ${database}`);
  await admin.end();
  sql = postgres(upstream, {onnotice: () => {}});
  await sql.unsafe(createTables);

  api = await startAPI(upstream);
  const apiPort = api.port;
  // Three ports in a row: zero-cache uses the next two as well.
  const port = 4000 + Math.floor(Math.random() * 20000);
  server = `ws://127.0.0.1:${port}`;
  const dir = mkdtempSync(join(tmpdir(), 'zc-'));
  writeFileSync(join(dir, 'log'), '');
  zeroCache = spawn(join(here, 'node_modules/.bin/zero-cache'), [], {
    env: {
      ...process.env,
      NODE_OPTIONS: `--import ${join(here, 'ipv4.mjs')}`,
      ZERO_UPSTREAM_DB: upstream,
      ZERO_REPLICA_FILE: join(dir, 'replica.db'),
      ZERO_MUTATE_URL: `http://localhost:${apiPort}/mutate`,
      ZERO_QUERY_URL: `http://localhost:${apiPort}/query`,
      ZERO_PORT: String(port),
      ZERO_ADMIN_PASSWORD: 'pw',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  zeroCache.stdout!.on('data', data => log.push(String(data)));
  zeroCache.stderr!.on('data', data => log.push(String(data)));
  for (let i = 0; ; i++) {
    const ok = await fetch(`http://127.0.0.1:${port}/keepalive`).then(
      r => r.ok,
      () => false,
    );
    if (ok) {
      break;
    }
    if (i > 600 || zeroCache.exitCode !== null) {
      console.error(log.join('').slice(-4000));
      assert.fail('zero-cache did not start');
    }
    await sleep(100);
  }
});

after(async () => {
  // zero-cache is several processes, which it stops when asked to stop.
  if (zeroCache?.pid) {
    const exited = new Promise(resolve => zeroCache.once('exit', resolve));
    zeroCache.kill('SIGTERM');
    await Promise.race([exited, sleep(10_000)]);
    zeroCache.stdout!.destroy();
    zeroCache.stderr!.destroy();
  }
  await api?.close();
  await sql?.end({timeout: 1});
});

type Tab = Rep<typeof zeroMutators>;

class World {
  readonly storeName = `zc${Math.random()}`;
  readonly tabs = new Set<Tab>();
  readonly sockets = new Set<WebSocket>();
  /** Connections ever opened. */
  opened = 0;
  down = false;
  storage!: Storage;
  hub!: Hub;

  openHub() {
    this.storage = new Storage(new MemStore(this.storeName));
    this.hub = new Hub(this.storage, {
      pushDelay: 1,
      retryDelay: 2,
      pullInterval: null,
      link: zeroLink({
        server,
        clientSchema,
        connectTimeout: 2000,
        open: (url, protocol) => {
          if (this.down) {
            // Somewhere that refuses.
            return new WebSocket('ws://127.0.0.1:9', protocol) as Socket;
          }
          this.opened++;
          const socket = new WebSocket(url, protocol);
          this.sockets.add(socket);
          if (process.env.TRACE) {
            const n = this.opened;
            const {send} = socket;
            socket.send = data => {
              console.log(n, '>', String(data).slice(0, 300));
              send.call(socket, data);
            };
            socket.addEventListener('message', e =>
              console.log(
                n,
                '<',
                typeof e.data === 'string'
                  ? e.data.slice(0, 300)
                  : new TextDecoder().decode(e.data).slice(0, 300),
              ),
            );
            socket.addEventListener('close', e =>
              console.log(n, 'closed', e.code, e.reason),
            );
          }
          return socket as Socket;
        },
      }),
    });
  }

  openTab(...tables: string[]): Tab {
    const [tabPort, hubPort] = localPorts<Up, Down>();
    this.hub.connect(hubPort);
    const tab: Tab = new Rep({port: tabPort, mutators: zeroMutators});
    // Without a TTL of zero, rows of a query nobody wants any more would
    // stay for five minutes.
    tables.forEach(table => tab.desire({...tableQuery(table), ttl: 0}));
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
    this.down = down;
    if (down) {
      this.sockets.forEach(socket => socket.close());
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

async function until(condition: () => boolean | Promise<boolean>, ms = 20_000) {
  for (const start = Date.now(); Date.now() - start < ms; ) {
    if (await condition()) {
      return;
    }
    await sleep(5);
  }
  assert.fail('timed out');
}

const rows = (tab: Tab, table = ''): Promise<Entry[]> =>
  tab.query(tx => tx.scan({prefix: `e/${table}`}));
const n = async (tab: Tab, id: string) =>
  ((await tab.query(tx => tx.get(`e/counter/${id}`))) as {n: number} | undefined)?.n;

/** What Postgres holds, as the entries tabs should end up with. */
async function upstreamEntries(...tables: string[]): Promise<Entry[]> {
  const entries: Entry[] = [];
  for (const table of tables) {
    for (const row of await sql`SELECT * FROM ${sql(table)}`) {
      entries.push([`e/${table}/${row.id}`, {...row}]);
    }
  }
  return entries.sort(([a], [b]) => (a < b ? -1 : 1));
}

const lmids = async (...clientIDs: string[]) =>
  new Map(
    (
      await sql`SELECT "clientID", "lastMutationID" FROM zero_0.clients
        WHERE "clientID" IN ${sql(clientIDs)}`
    ).map(row => [row.clientID as string, Number(row.lastMutationID)]),
  );

let world: World;
async function setup() {
  await sql`TRUNCATE issue, comment, secret, counter, list`;
  world = new World();
  world.openHub();
  return world;
}
afterEach(() => world.killHub());

test('one connection for all tabs, syncing the union of what they want', async () => {
  const w = await setup();
  await sql`INSERT INTO issue VALUES ('1', 'a')`;
  await sql`INSERT INTO comment VALUES ('7', 'b')`;
  await sql`INSERT INTO secret VALUES ('x')`;
  const a = w.openTab('issue');
  const b = w.openTab('comment');
  await Promise.all([a.got('table:issue'), b.got('table:comment')]);

  assert.equal(w.opened, 1);
  // What b wanted is there for a too. What nobody wanted is not.
  const want = [
    ['e/comment/7', {id: '7', body: 'b'}],
    ['e/issue/1', {id: '1', title: 'a'}],
  ];
  await until(async () => (await rows(a)).length === 2);
  assert.deepEqual(await rows(a), want);
  assert.deepEqual(await rows(b), want);
});

test('a tab that closes takes what only it wanted with it', async () => {
  const w = await setup();
  await sql`INSERT INTO issue VALUES ('1', 'a')`;
  await sql`INSERT INTO comment VALUES ('7', 'b')`;
  const a = w.openTab('issue');
  const b = w.openTab('comment', 'issue');
  await b.got('table:comment');
  await until(async () => (await rows(a)).length === 2);

  w.closeTab(b);
  await until(async () => (await w.storage.scan('')).length === 1);
  assert.deepEqual(await rows(a), [['e/issue/1', {id: '1', title: 'a'}]]);
  assert.equal(w.opened, 1);
});

test('mutations of every tab go over the one socket under their own IDs', async () => {
  const w = await setup();
  const a = w.openTab('counter');
  const b = w.openTab('counter');
  await a.mutate.bump({table: 'counter', id: 'c'});
  await b.mutate.bump({table: 'counter', id: 'c'});
  await b.mutate.bump({table: 'counter', id: 'c'});
  await w.settled();

  assert.deepEqual(await upstreamEntries('counter'), [
    ['e/counter/c', {id: 'c', n: 3}],
  ]);
  // Neither tab ever connected to zero-cache. The hub did, under its own ID.
  assert.deepEqual(
    await lmids(a.clientID, b.clientID),
    new Map([
      [a.clientID, 1],
      [b.clientID, 2],
    ]),
  );
  await until(async () => (await n(a, 'c')) === 3 && (await n(b, 'c')) === 3);
  assert.equal(w.opened, 1);
});

test('a change on the server reaches every tab from one poke', async () => {
  const w = await setup();
  const a = w.openTab('counter');
  const b = w.openTab('counter');
  const shown = new Map<Tab, unknown>();
  for (const tab of [a, b]) {
    tab.subscribe(tx => tx.get('e/counter/c'), v => shown.set(tab, v));
  }
  await a.got('table:counter');
  await sql`INSERT INTO counter VALUES ('c', 41)`;
  await until(() => [a, b].every(tab => (shown.get(tab) as any)?.n === 41));
  await sql`DELETE FROM counter`;
  await until(() => [a, b].every(tab => shown.get(tab) === undefined));
});

test('when the socket drops, what is pending is sent again and nothing twice', async () => {
  const w = await setup();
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
  assert.deepEqual(await upstreamEntries('counter'), [
    ['e/counter/c', {id: 'c', n: 3}],
  ]);
  await until(async () => (await n(a, 'c')) === 3);
  assert.ok(w.opened >= 2);
});

test('a new hub pushes what closed tabs left behind', async () => {
  const w = await setup();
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
  assert.deepEqual(await upstreamEntries('counter'), [
    ['e/counter/c', {id: 'c', n: 2}],
  ]);
  await until(async () => (await n(b, 'c')) === 2);
  // Sent under the dead tab's ID, by a hub that never knew that tab.
  assert.deepEqual(await lmids(dead), new Map([[dead, 2]]));
});

function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

for (const seed of [1, 2, 3]) {
  test(`fuzz ${seed}: nothing lost, nothing doubled, all tabs agree`, async () => {
    const w = await setup();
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
        w.setDown(!w.down);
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

    const entries = await upstreamEntries('counter', 'list');
    const upstreamRows = new Map(entries);
    assert.equal((upstreamRows.get('e/counter/c') as any).n, bumps);
    assert.deepEqual(
      [...(upstreamRows.get('e/list/l') as any).items].sort((a, b) => a - b),
      items,
    );
    for (const tab of w.tabs) {
      await until(async () => {
        try {
          assert.deepEqual(await rows(tab), entries);
          return true;
        } catch {
          return false;
        }
      });
    }
    assert.deepEqual(await w.storage.scan(''), entries);
    assert.equal(
      [...w.sockets].filter(s => s.readyState === WebSocket.OPEN).length,
      1,
    );
  });
}
