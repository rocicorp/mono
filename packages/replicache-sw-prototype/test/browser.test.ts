// Real Chromium: SharedWorker, IndexedDB and Web Locks. Run `npm run test:browser`.
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {start} from '../demo/server.ts';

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

const server = await start(0);
const browser = await chromium.launch();
const context = await browser.newContext();

async function open(query = ''): Promise<Page> {
  const page: Page = await context.newPage();
  page.on('console', m => console.log('  [page]', m.text()));
  page.on('pageerror', e => console.log('  [page error]', e));
  await page.goto(server.url + query);
  await page.waitForFunction(() => 'rep' in window);
  return page;
}

const count = (page: Page, want: number) =>
  page.waitForFunction(
    // Runs in the page, where `want` does not exist: it is inlined below.
    new Function(
      `return document.getElementById('count').textContent === '${want}'`,
    ) as () => unknown,
  );

const pending = (page: Page) =>
  page.evaluate(() => (window as any).rep.pendingCount as number);

const locks = (page: Page) =>
  page.evaluate(async () =>
    (await navigator.locks.query()).held!.map(l => l.name!.split(':')[0]),
  );

async function step(name: string, fn: () => Promise<void>) {
  await fn();
  console.log('ok -', name);
}

try {
  let a = await open();
  let b = await open();

  await step('two tabs, one worker: one db lock, two tab locks', async () => {
    assert.deepEqual((await locks(a)).sort(), ['rep-db', 'rep-tab', 'rep-tab']);
  });

  await step('a click in one tab shows in the other with the server down', async () => {
    server.state.failing = true;
    await a.click('#inc');
    await count(a, 1);
    await count(b, 1);
    assert.equal(server.backend.pushes, 0);
    assert.equal(await pending(b), 1);
  });

  await step('the server coming back confirms it everywhere', async () => {
    server.state.failing = false;
    await a.evaluate(() => (window as any).rep.pull());
    await a.waitForFunction(() => (window as any).rep.pendingCount === 0);
    await b.waitForFunction(() => (window as any).rep.pendingCount === 0);
    assert.deepEqual(server.backend.entries(), [['count', 1]]);
  });

  await step('a closed tab gives up its lock', async () => {
    await b.close();
    await a.waitForFunction(async () => {
      const {held} = await navigator.locks.query();
      return held!.filter(l => l.name!.startsWith('rep-tab')).length === 1;
    });
  });

  let deadClient = '';
  await step('offline mutations survive every tab closing', async () => {
    server.state.failing = true;
    deadClient = await a.evaluate(() => (window as any).rep.clientID as string);
    await a.click('#inc');
    await a.click('#inc');
    await a.waitForFunction(() => (window as any).rep.unackedCount === 0);
    await a.close();
    // No tab left, so the worker is gone. Only IndexedDB remembers.
    a = await open();
    await count(a, 3);
    assert.equal(await pending(a), 2);
    assert.deepEqual(server.backend.entries(), [['count', 1]]);
  });

  await step('a new tab pushes the dead tab\'s mutations', async () => {
    server.state.failing = false;
    await a.evaluate(() => (window as any).rep.pull());
    await a.waitForFunction(() => (window as any).rep.pendingCount === 0);
    assert.deepEqual(server.backend.entries(), [['count', 3]]);
    // One from the first step, two made offline.
    assert.equal(server.backend.clients.get(deadClient)?.lastMutationID, 3);
    await count(a, 3);
  });

  await step('requests come from one place', async () => {
    b = await open();
    const c = await open();
    await new Promise(resolve => setTimeout(resolve, 300));
    const before = server.backend.pulls;
    await new Promise(resolve => setTimeout(resolve, 4500));
    const pulls = server.backend.pulls - before;
    // pullInterval is 2s. Three tabs each pulling would make 6 or more.
    assert.ok(pulls >= 2 && pulls <= 3, `${pulls} pulls in 4.5s with 3 tabs`);
    await c.close();
  });

  await step('with URLs, every request so far came from the worker', async () => {
    assert.ok(server.state.from.length > 5);
    const others = server.state.from.filter(r => !r.endsWith('/worker.js'));
    assert.deepEqual(others, []);
  });

  await b.close();
  await a.close();

  await step('with functions, the tab makes the requests', async () => {
    const t = await open('?net=tab');
    // The worker of the tabs just closed may still be finishing a request.
    await t.waitForFunction(async () => {
      const {held} = await navigator.locks.query();
      return held!.filter(l => l.name!.startsWith('rep-db')).length === 1;
    });
    server.state.from.length = 0;
    await t.click('#inc');
    await t.waitForFunction(() => (window as any).rep.unackedCount === 0);
    await t.evaluate(() => (window as any).rep.pull());
    await t.waitForFunction(() => (window as any).rep.pendingCount === 0);
    assert.equal(new Map(server.backend.entries()).get('count'), 4);
    assert.ok(server.state.from.length >= 2);
    assert.deepEqual(
      server.state.from.filter(r => !r.endsWith('/?net=tab')),
      [],
    );
    await t.close();
  });

  const databases = (page: Page) =>
    page.evaluate(async () =>
      (await indexedDB.databases()).map(d => d.name!).sort(),
    );
  const confirmed = async (page: Page) => {
    await page.evaluate(() => (window as any).rep.pull());
    await page.waitForFunction(() => (window as any).rep.pendingCount === 0);
  };
  // All kinds of store talk to the one server, so the count carries over.
  let n = 4;

  await step('a store object in the tabs: the worker keeps its data there', async () => {
    a = await open('?store=tab');
    b = await open('?store=tab');
    await count(a, n);
    await a.click('#inc');
    await count(b, ++n);
    await confirmed(a);
    const names = await databases(a);
    assert.ok(names.includes('custom:rep:demo-tab'), String(names));
    assert.ok(!names.includes('rep:demo-tab'), String(names));
  });

  await step('the tab whose store was used closes, the other carries on', async () => {
    await a.close();
    await b.click('#inc');
    await count(b, ++n);
    await confirmed(b);
    assert.equal(new Map(server.backend.entries()).get('count'), n);
  });

  await step('offline mutations in a tab store survive every tab closing', async () => {
    server.state.failing = true;
    await b.click('#inc');
    await b.waitForFunction(() => (window as any).rep.unackedCount === 0);
    await b.close();
    a = await open('?store=tab');
    await count(a, ++n);
    assert.equal(await pending(a), 1);
    server.state.failing = false;
    await confirmed(a);
    assert.equal(new Map(server.backend.entries()).get('count'), n);
    await a.close();
  });

  await step('a store module by URL: the worker loads it and owns the data', async () => {
    a = await open('?store=url');
    b = await open('?store=url');
    await count(a, n);
    server.state.failing = true;
    await a.click('#inc');
    await count(b, ++n);
    await a.waitForFunction(() => (window as any).rep.unackedCount === 0);
    await a.close();
    await b.close();
    a = await open('?store=url');
    await count(a, n);
    assert.equal(await pending(a), 1);
    assert.ok((await databases(a)).includes('custom:rep:demo-url'));
    server.state.failing = false;
    await confirmed(a);
    await a.close();
  });

  await step('a memory store: shared by the tabs, gone with the worker', async () => {
    a = await open('?store=mem');
    b = await open('?store=mem');
    await count(a, n);
    server.state.failing = true;
    await a.click('#inc');
    await count(b, n + 1);
    await a.waitForFunction(() => (window as any).rep.unackedCount === 0);
    assert.ok(!(await databases(a)).includes('rep:demo-mem'));
    await a.close();
    await b.close();
    server.state.failing = false;
    a = await open('?store=mem');
    // The increment was never pushed, and nothing kept it.
    await count(a, n);
    assert.equal(await pending(a), 0);
  });

  await a.close();
  await b.close();
  const zero = (query = '') => open(`zero.html${query}`);

  await step('Zero: two tabs, one WebSocket, held by the worker', async () => {
    a = await zero();
    b = await zero();
    await a.click('#inc');
    await count(b, 1);
    await b.click('#inc');
    await count(a, 2);
    await a.waitForFunction(() => (window as any).rep.pendingCount === 0);
    assert.deepEqual(server.zero.entries(), [['e/counter/c', {id: 'c', n: 2}]]);
    assert.equal(server.zero.opened, 1);
    assert.equal(server.zero.connections.size, 1);
  });

  await step('Zero: the socket outlives the tab that opened the worker', async () => {
    await a.close();
    await b.click('#inc');
    await b.waitForFunction(() => (window as any).rep.pendingCount === 0);
    assert.equal(server.zero.opened, 1);
    assert.deepEqual(server.zero.entries(), [['e/counter/c', {id: 'c', n: 3}]]);
  });

  await step('Zero: mutations made with the server away survive and are sent', async () => {
    server.zero.down = true;
    server.zero.dropAll();
    await b.click('#inc');
    await count(b, 4);
    await b.waitForFunction(() => (window as any).rep.unackedCount === 0);
    await b.close();
    assert.deepEqual(server.zero.entries(), [['e/counter/c', {id: 'c', n: 3}]]);
    server.zero.down = false;
    a = await zero();
    await count(a, 4);
    await a.waitForFunction(() => (window as any).rep.pendingCount === 0);
    assert.deepEqual(server.zero.entries(), [['e/counter/c', {id: 'c', n: 4}]]);
  });

  console.log('all browser steps passed');
} finally {
  await browser.close();
  server.close();
}
