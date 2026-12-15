// Tabs and a hub against the real zero-cache, from the published
// @rocicorp/zero package, with Postgres behind it. See README.md here for
// what it needs. The scenarios are those of ../test/zero.test.ts, where a
// mock stands in for the server.
import assert from 'node:assert/strict';
import {spawn, type ChildProcess} from 'node:child_process';
import {mkdtempSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {after, afterEach, before, test} from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import postgres from 'postgres';
import type {Row} from '../src/protocol.ts';
import type {Socket} from '../src/zero-link.ts';
import {openIssues, tableQuery, zql, type TableName} from '../test/app.ts';
import {
  eventually,
  plain,
  random,
  until,
  World,
  type AppTab,
} from '../test/world.ts';
import {createTables, startAPI, tables, type API} from './app.ts';

const PG = process.env.ZC_PG ?? 'postgres://postgres@127.0.0.1:5433';
const here = import.meta.dirname;
const database = `zc_${Date.now().toString(36)}`;
const upstream = `${PG}/${database}`;

let sql: postgres.Sql;
let zeroCache: ChildProcess;
let server: string;
let api: API;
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

/** Real sockets to zero-cache, which the test can cut and keep from opening. */
class Net {
  readonly sockets = new Set<WebSocket>();
  /** Connections ever opened. */
  opened = 0;
  down = false;
  readonly server = {
    url: server,
    open: (url: string, protocol: string): Socket => {
      if (this.down) {
        // Somewhere that refuses.
        return new WebSocket('ws://127.0.0.1:9', protocol) as Socket;
      }
      const n = ++this.opened;
      const socket = new WebSocket(url, protocol);
      this.sockets.add(socket);
      if (process.env.TRACE) {
        const {send} = socket;
        socket.send = data => {
          console.log(n, '>', String(data).slice(0, 400));
          send.call(socket, data);
        };
        socket.addEventListener('message', e =>
          console.log(
            n,
            '<',
            (typeof e.data === 'string'
              ? e.data
              : new TextDecoder().decode(e.data)
            ).slice(0, 400),
          ),
        );
        socket.addEventListener('close', e =>
          console.log(n, 'closed', e.code, e.reason),
        );
      }
      return socket as Socket;
    },
    setDown: (down: boolean) => {
      this.down = down;
      if (down) {
        this.sockets.forEach(socket => socket.close());
      }
    },
  };
}

/** What Postgres holds, under the names the app has for it. */
async function inPostgres(table: TableName): Promise<Row[]> {
  const rows =
    table === 'comment'
      ? sql`SELECT id, issue_id AS "issueID", body FROM comments ORDER BY id`
      : table === 'member'
        ? sql`SELECT * FROM member ORDER BY org, "user"`
        : sql`SELECT * FROM ${sql(table)} ORDER BY id`;
  return [...(await rows)].map(row => ({...row}));
}

const lmids = async (...clientIDs: string[]) =>
  new Map(
    (
      await sql`SELECT "clientID", "lastMutationID" FROM zero_0.clients
        WHERE "clientID" IN ${sql(clientIDs)}`
    ).map(row => [row.clientID as string, Number(row.lastMutationID)]),
  );

const n = (tab: AppTab, id = 'c') =>
  tab.rows('counter').find(row => row.id === id)?.n;

let net: Net;
let w: World;
async function setup() {
  await sql.unsafe(`TRUNCATE ${tables.map(t => `"${t}"`).join()}`);
  api.token = undefined;
  api.calls.length = 0;
  net = new Net();
  w = new World(net.server);
}
afterEach(() => w.killHub());

test('one connection for all tabs, syncing the union of what they want', async () => {
  await setup();
  await sql`INSERT INTO issue VALUES ('1', 'a', true, 1)`;
  await sql`INSERT INTO counter VALUES ('c', 7)`;
  await sql`INSERT INTO secret VALUES ('x')`;
  const a = w.openTab();
  const b = w.openTab();
  const issues = a.materialize(tableQuery('issue'));
  b.materialize(tableQuery('counter'));
  await eventually(() => [issues.data, b.rows('counter')], [
    [{id: '1', title: 'a', open: true, rank: 1}],
    [{id: 'c', n: 7}],
  ]);
  assert.equal(net.opened, 1);
  // What b wanted is there for a too. What nobody wanted is not.
  assert.deepEqual(a.rows('counter'), [{id: 'c', n: 7}]);
  assert.deepEqual(a.rows('secret'), []);
});

test('a query is complete once zero-cache has sent its rows', async () => {
  await setup();
  await sql`INSERT INTO counter VALUES ('c', 7)`;
  const a = w.openTab();
  const rows = await a.run(tableQuery('counter'), {type: 'complete'});
  assert.deepEqual(plain(rows), [{id: 'c', n: 7}]);
});

test('a tab that closes takes what only it wanted with it', async () => {
  await setup();
  await sql`INSERT INTO issue VALUES ('1', 'a', true, 1)`;
  await sql`INSERT INTO counter VALUES ('c', 7)`;
  const a = w.openTab();
  const b = w.openTab();
  // Without `ttl`, zero-cache keeps the rows of a query nobody wants any
  // more for five minutes.
  a.materialize(tableQuery('issue'), undefined, {ttl: 'none'});
  b.materialize(tableQuery('issue'), undefined, {ttl: 'none'});
  b.materialize(tableQuery('counter'), undefined, {ttl: 'none'});
  await eventually(() => a.rows('counter').length + a.rows('issue').length, 2);

  w.closeTab(b);
  await eventually(() => [a.rows('counter'), a.rows('issue').length], [[], 1]);
  assert.equal((await w.storage.scan('')).length, 1);
  assert.equal(net.opened, 1);
});

test('mutations of every tab go over the one socket under their own IDs', async () => {
  await setup();
  const a = w.openTab();
  const b = w.openTab();
  a.materialize(tableQuery('counter'));
  b.materialize(tableQuery('counter'));
  await a.mutate.bump({id: 'c'}).client;
  assert.equal(n(a), 1);
  assert.deepEqual(await a.mutate.bump({id: 'd'}).server, {type: 'success'});
  await b.mutate.bump({id: 'c'}).server;
  await b.mutate.bump({id: 'c'}).server;
  await w.settled();

  assert.deepEqual(await inPostgres('counter'), [{id: 'c', n: 3}, {id: 'd', n: 1}]);
  // Neither tab ever connected to zero-cache. The hub did, under its own ID.
  assert.deepEqual(
    await lmids(a.clientID, b.clientID),
    new Map([
      [a.clientID, 2],
      [b.clientID, 2],
    ]),
  );
  await until(() => n(a) === 3 && n(b) === 3);
  assert.equal(net.opened, 1);
});

test('a ZQL view with a filter, an order and a relationship', async () => {
  await setup();
  await sql`INSERT INTO issue VALUES ('i1', 'one', true, 2), ('i2', 'two', false, 1)`;
  await sql`INSERT INTO comments VALUES ('c1', 'i1', 'hi')`;
  const a = w.openTab();
  const b = w.openTab();
  const view = a.materialize(openIssues());
  b.materialize(openIssues());
  const titles = () =>
    view.data.map(issue => [issue.title, issue.comments.map(c => c.body)]);
  await eventually(titles, [['one', ['hi']]]);
  // Only what the query needs was sent.
  assert.deepEqual(a.rows('issue').map(issue => issue.id), ['i1']);

  // Another tab's mutations show here, optimistically, with the server away.
  w.setDown(true);
  await b.mutate.createIssue({id: 'i0', title: 'zero', rank: 0}).client;
  await b.mutate.comment({id: 'c2', issueID: 'i0', body: 'first'}).client;
  await b.mutate.closeIssue({id: 'i1'}).client;
  await eventually(titles, [['zero', ['first']]]);

  w.setDown(false);
  await w.settled();
  await eventually(titles, [['zero', ['first']]]);
  assert.deepEqual(
    (await inPostgres('issue')).map(issue => [issue.id, issue.open]),
    [['i0', true], ['i1', false], ['i2', false]],
  );
  // From elsewhere, into the view.
  await sql`UPDATE issue SET open = true, rank = -1 WHERE id = 'i2'`;
  await eventually(titles, [['two', []], ['zero', ['first']]]);
});

test('a change on the server rebases what is pending', async () => {
  await setup();
  await sql`INSERT INTO issue VALUES ('i1', 'one', true, 1)`;
  const a = w.openTab();
  a.materialize(tableQuery('counter'));
  a.materialize(tableQuery('issue'));
  a.materialize(tableQuery('comment'));
  await eventually(() => a.rows('issue').length, 1);

  w.setDown(true);
  await a.mutate.bump({id: 'c'}).client;
  await a.mutate.comment({id: 'c1', issueID: 'i1', body: 'hi'}).client;
  assert.equal(n(a), 1);
  assert.equal(a.rows('comment').length, 1);
  await w.delivered();

  // Meanwhile, elsewhere: the counter moved and the issue was closed.
  await sql`INSERT INTO counter VALUES ('c', 10)`;
  await sql`UPDATE issue SET open = false`;
  w.setDown(false);
  await w.settled();
  // The bump lands on the new value. The comment no longer happens.
  await eventually(() => [n(a), a.rows('comment')], [11, []]);
  assert.deepEqual(await inPostgres('comment'), []);
});

test('what the server refuses is taken back, and the tab is told why', async () => {
  await setup();
  const a = w.openTab();
  a.materialize(tableQuery('counter'));
  await a.run(tableQuery('counter'), {type: 'complete'});
  const {client, server: result} = a.mutate.refused({id: 'c'});
  assert.deepEqual(await client, {type: 'success'});
  assert.equal(n(a), 1000);
  assert.deepEqual(await result, {
    type: 'error',
    message: 'refused: refused',
    details: undefined,
  });
  await w.settled();
  await eventually(() => n(a), undefined);
  assert.deepEqual(await lmids(a.clientID), new Map([[a.clientID, 1]]));
  // The hub acknowledged the result, so zero-cache has the app drop it.
  await until(() =>
    api.calls.some(call => call.names.includes('_zero_cleanupResults')),
  );
});

test('when the socket drops, what is pending is sent again and nothing twice', async () => {
  await setup();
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
  assert.deepEqual(await inPostgres('counter'), [{id: 'c', n: 3}]);
  await eventually(() => n(a), 3);
  assert.ok(net.opened >= 2);
});

test('a new hub pushes what closed tabs left', async () => {
  await setup();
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
  assert.equal(b.pendingCount, 2);
  assert.equal(n(b), 2);
  await w.settled();
  assert.deepEqual(await inPostgres('counter'), [{id: 'c', n: 2}]);
  await eventually(() => n(b), 2);
  // Sent under the dead tab's ID, by a hub that never knew that tab.
  assert.deepEqual(await lmids(dead), new Map([[dead, 2]]));
});

test('a table with a primary key of two columns', async () => {
  await setup();
  const a = w.openTab();
  const b = w.openTab();
  const view = b.materialize(tableQuery('member'));
  a.materialize(tableQuery('member'));
  await a.mutate.join({org: 'o', user: 'u1', role: 'admin'}).server;
  await a.mutate.join({org: 'o', user: 'u2', role: 'guest'}).server;
  await a.mutate.join({org: 'o', user: 'u1', role: 'owner'}).server;
  await a.mutate.leave({org: 'o', user: 'u2'}).server;
  await w.settled();
  await eventually(() => view.data, [{org: 'o', user: 'u1', role: 'owner'}]);
  assert.deepEqual(plain(await inPostgres('member')), plain(view.data));
  await sql`DELETE FROM member`;
  await eventually(() => view.data, []);
  assert.equal((await w.storage.scan('')).length, 0);
});

test('a query sent as ZQL', {skip: 'needs permissions deployed'}, async () => {
  await setup();
  const a = w.openTab();
  await a.run(zql.counter, {type: 'complete'});
});

test('the token of a tab is what the app server gets', async () => {
  await setup();
  const a = w.openTab({auth: 'first'});
  a.materialize(tableQuery('counter'));
  await a.mutate.bump({id: 'c'}).server;
  const tokens = (path: string) => [
    ...new Set(api.calls.filter(c => c.path === path).map(c => c.token)),
  ];
  assert.deepEqual(tokens('/query'), ['first']);
  assert.deepEqual(tokens('/mutate'), ['first']);

  // A new token goes over the open connection.
  a.setAuth('second');
  await sleep(100);
  await a.mutate.bump({id: 'c'}).server;
  assert.equal(api.calls.at(-1)!.token, 'second');
  assert.equal(net.opened, 1);
});

test('a token the app server refuses', async () => {
  await setup();
  api.token = 'good';
  const needs: string[] = [];
  const a = w.openTab({auth: 'stale', onNeedsAuth: m => needs.push(m)});
  a.materialize(tableQuery('counter'));
  void a.mutate.bump({id: 'c'});
  await until(() => needs.length > 0);
  a.setAuth('good');
  await w.settled();
  await eventually(() => n(a), 1);
});

for (const seed of [1, 2, 3]) {
  test(`fuzz ${seed}: nothing lost, nothing doubled, all tabs and views agree`, async () => {
    await setup();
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

    for (let step = 0; step < 150; step++) {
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
        await sql`INSERT INTO issue VALUES (${`x${step}`}, 'x', true, ${rand()})`;
      } else if (r < 0.77) {
        openTab();
      } else if (r < 0.82 && w.tabs.size > 1) {
        await Promise.all(work);
        await w.delivered();
        w.closeTab(tab);
      } else if (r < 0.9) {
        w.setDown(!net.down);
      } else if (r < 0.93) {
        await Promise.all(work);
        await w.delivered();
        w.killHub();
        w.openHub();
        openTab();
      } else {
        await sleep(Math.floor(rand() * 30));
      }
    }

    await Promise.all(work);
    w.setDown(false);
    const last = openTab();
    await w.settled();
    await last.run(openIssues(), {type: 'complete'});

    assert.equal((await inPostgres('counter'))[0]?.n ?? 0, bumps);
    assert.deepEqual(
      [...(((await inPostgres('list'))[0]?.items as number[]) ?? [])].sort(
        (a, b) => a - b,
      ),
      items,
    );
    const comments = plain(await inPostgres('comment'));
    const expectedOpen = plain(await inPostgres('issue'))
      .filter(issue => issue.open)
      .sort((a, b) => (a.rank as number) - (b.rank as number))
      .map(issue => ({
        ...issue,
        comments: comments.filter(c => c.issueID === issue.id),
      }));
    for (const tab of w.tabs) {
      const v = views.get(tab)!;
      await eventually(() => v.open.data, expectedOpen);
      await eventually(() => v.list.data, plain(await inPostgres('list')));
      await eventually(() => v.counter.data, plain(await inPostgres('counter')));
      assert.deepEqual(plain(await tab.run(openIssues())), plain(v.open.data));
    }
  });
}
