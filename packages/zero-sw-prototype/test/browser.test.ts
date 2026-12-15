// Real Chromium: SharedWorker, IndexedDB, Web Locks and WebSocket, with the
// mock Zero server. Run `npm run test:browser`.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {start} from './browser/server.ts';

// Playwright is installed globally in the dev container, not as a dependency.
type Page = {
  goto(url: string): Promise<unknown>;
  click(selector: string): Promise<void>;
  close(): Promise<void>;
  evaluate<R>(fn: () => R | Promise<R>): Promise<R>;
  waitForFunction(fn: () => unknown): Promise<unknown>;
  on(event: string, listener: (arg: {text(): string}) => void): void;
};
const {chromium} = createRequire(import.meta.url)('playwright');

const server = await start();
const browser = await chromium.launch();
const context = await browser.newContext();

async function open(query = ''): Promise<Page> {
  const page: Page = await context.newPage();
  page.on('console', m => console.log('  [page]', m.text()));
  page.on('pageerror', e => console.log('  [page error]', e));
  await page.goto(server.url + query);
  await page.waitForFunction(() => 'zero' in window);
  return page;
}

const count = (page: Page, want: number) =>
  page.waitForFunction(
    // Runs in the page, where `want` does not exist: it is inlined below.
    new Function(
      `return document.getElementById('count').textContent === '${want}'`,
    ) as () => unknown,
  );

// What the page put on `window`, as the page sees it.
// oxlint-disable-next-line no-explicit-any
declare const zero: any, issues: any, tableQuery: any, ready: number, big: any;

const pending = (page: Page) => page.evaluate(() => zero.pendingCount as number);
const settled = (page: Page) =>
  page.waitForFunction(() => zero.pendingCount === 0);
const delivered = (page: Page) =>
  page.waitForFunction(() => zero.unackedCount === 0);

const locks = (page: Page) =>
  page.evaluate(async () =>
    (await navigator.locks.query()).held!.map(l => l.name!.split(':')[0]),
  );

const databases = (page: Page) =>
  page.evaluate(async () =>
    (await indexedDB.databases()).map(d => d.name!).sort(),
  );

async function step(name: string, fn: () => Promise<void>) {
  await fn();
  console.log('ok -', name);
}

const setDown = (down: boolean) => {
  server.zero.down = down;
  if (down) {
    server.zero.dropAll();
  }
};

try {
  let a = await open();
  let b = await open();

  await step('two tabs, one worker: one hub lock, two tab locks', async () => {
    assert.deepEqual((await locks(a)).sort(), [
      'zero-hub',
      'zero-tab',
      'zero-tab',
    ]);
  });

  await step('a click in one tab shows in the other with the server down', async () => {
    await a.evaluate(() => zero.run(tableQuery('counter'), {type: 'complete'}));
    setDown(true);
    await a.click('#inc');
    await count(a, 1);
    await count(b, 1);
    assert.deepEqual(server.zero.rows('counter'), []);
    await delivered(a);
    assert.equal(await pending(b), 1);
  });

  await step('the server coming back confirms it everywhere, over one socket', async () => {
    const before = server.zero.opened;
    setDown(false);
    await settled(a);
    await settled(b);
    assert.deepEqual(server.zero.rows('counter'), [{id: 'c', n: 1}]);
    assert.equal(server.zero.connections.size, 1);
    assert.equal(server.zero.opened, before + 1);
  });

  await step('ZQL with a relationship, across tabs', async () => {
    await a.evaluate(async () => {
      await zero.mutate.createIssue({id: 'i1', title: 'one', rank: 1}).client;
      await zero.mutate.comment({id: 'c1', issueID: 'i1', body: 'hi'}).server;
    });
    await b.waitForFunction(() => issues.data[0]?.comments.length === 1);
    const shown = await b.evaluate(() =>
      issues.data.map((issue: {title: string; comments: {body: string}[]}) => [
        issue.title,
        issue.comments.map(c => c.body),
      ]),
    );
    assert.deepEqual(shown, [['one', ['hi']]]);
    // The server calls the table and the column something else.
    assert.deepEqual(server.zero.rows('comment'), [
      {id: 'c1', issueID: 'i1', body: 'hi'},
    ]);
  });

  await step('a closed tab gives up its lock, and the socket stays', async () => {
    const {opened} = server.zero;
    // `a` started the worker.
    await a.close();
    await b.waitForFunction(async () => {
      const {held} = await navigator.locks.query();
      return held!.filter(l => l.name!.startsWith('zero-tab')).length === 1;
    });
    await b.click('#inc');
    await settled(b);
    assert.deepEqual(server.zero.rows('counter'), [{id: 'c', n: 2}]);
    assert.equal(server.zero.opened, opened);
  });

  let deadClient = '';
  await step('offline mutations survive every tab closing', async () => {
    setDown(true);
    deadClient = await b.evaluate(() => zero.clientID as string);
    await b.click('#inc');
    await b.click('#inc');
    await count(b, 4);
    await delivered(b);
    await b.close();
    // No tab left, so the worker is gone. Only IndexedDB remembers.
    a = await open();
    await count(a, 4);
    assert.equal(await pending(a), 2);
    assert.deepEqual(server.zero.rows('counter'), [{id: 'c', n: 2}]);
    assert.ok((await databases(a)).includes('zero-hub:test-idb'));
  });

  await step("a new tab's worker pushes the dead tab's mutations", async () => {
    setDown(false);
    await settled(a);
    assert.deepEqual(server.zero.rows('counter'), [{id: 'c', n: 4}]);
    // One before it went offline, two after, all under its own ID.
    assert.equal(server.zero.pushed.get(deadClient), 3);
    await count(a, 4);
    await a.close();
  });

  await step('a store module by URL: the worker loads it and owns the data', async () => {
    a = await open('?store=url');
    b = await open('?store=url');
    await a.evaluate(() => zero.run(tableQuery('counter'), {type: 'complete'}));
    await count(a, 4);
    setDown(true);
    await a.click('#inc');
    await count(b, 5);
    await delivered(a);
    await a.close();
    await b.close();
    a = await open('?store=url');
    await count(a, 5);
    assert.equal(await pending(a), 1);
    assert.ok((await databases(a)).includes('custom:zero-hub:test-url'));
    setDown(false);
    await settled(a);
    await a.close();
  });

  await step('a memory store: shared by the tabs, gone with the worker', async () => {
    a = await open('?store=mem');
    b = await open('?store=mem');
    await a.evaluate(() => zero.run(tableQuery('counter'), {type: 'complete'}));
    await count(a, 5);
    setDown(true);
    await a.click('#inc');
    await count(b, 6);
    await delivered(a);
    assert.ok(!(await databases(a)).includes('zero-hub:test-mem'));
    await a.close();
    await b.close();
    setDown(false);
    a = await open('?store=mem');
    // The increment was never sent, and nothing kept it.
    await a.evaluate(() => zero.run(tableQuery('counter'), {type: 'complete'}));
    await count(a, 5);
    assert.equal(await pending(a), 0);
    await a.close();
  });

  // Not a test: how long a tab takes to start with a lot of rows stored.
  const ROWS = Number(process.env.ROWS ?? 100_000);
  await step(`timing: a tab starting with ${ROWS} rows stored`, async () => {
    const items = Array.from({length: 20}, (_, i) => i);
    for (let i = 0; i < ROWS; i++) {
      server.zero.seed('list', {id: `l${String(i).padStart(7, '0')}`, items});
    }
    a = await open('?big');
    const synced = Date.now();
    await a.evaluate(() => zero.run(tableQuery('list'), {type: 'complete'}));
    console.log(`  first sync of ${ROWS} rows: ${Date.now() - synced} ms`);
    const samples: number[] = [];
    for (let i = 0; i < 5; i++) {
      b = await open('?big');
      assert.equal(await b.evaluate(() => big.data.length), 10);
      samples.push(await b.evaluate(() => ready));
      await b.close();
    }
    console.log(
      '  second tab, worker running, connect() to ready with a view (ms):',
      samples.map(ms => Math.round(ms)).join(' '),
    );
    await a.close();
    // Wait for the worker to go, so the next tab starts one from IndexedDB.
    await new Promise(resolve => setTimeout(resolve, 500));
    const cold: number[] = [];
    for (let i = 0; i < 3; i++) {
      a = await open('?big');
      assert.equal(await a.evaluate(() => big.data.length), 10);
      cold.push(await a.evaluate(() => ready));
      await a.close();
      await new Promise(resolve => setTimeout(resolve, 500));
    }
    console.log(
      '  only tab, new worker, connect() to ready with a view (ms):',
      cold.map(ms => Math.round(ms)).join(' '),
    );
  });

  console.log('all browser steps passed');
} finally {
  await browser.close();
  server.close();
}
