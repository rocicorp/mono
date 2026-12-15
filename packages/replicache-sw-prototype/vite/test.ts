// Does the prototype survive Vite, both as the npm package's build and as
// the build of an app that installed it? Run `node test.ts` here.
import assert from 'node:assert/strict';
import {cp, rm} from 'node:fs/promises';
import {createServer as createHTTPServer} from 'node:http';
import {createRequire} from 'node:module';
import type {AddressInfo} from 'node:net';
import {resolve} from 'node:path';
import {build, createServer, preview, type InlineConfig} from 'vite';
import {Backend} from '../demo/backend.ts';

const here = import.meta.dirname;
const {chromium} = createRequire(import.meta.url)('playwright');

// The push and pull endpoints, which Vite proxies to.
const backend = new Backend();
const api = createHTTPServer(async (req, res) => {
  let text = '';
  for await (const chunk of req) {
    text += chunk;
  }
  const body = JSON.parse(text);
  const result = req.url === '/push' ? await backend.push(body) : backend.pull(body);
  res.writeHead(200, {'content-type': 'application/json'});
  res.end(JSON.stringify(result ?? {}));
});
await new Promise<void>(resolve => api.listen(0, resolve));
const target = `http://localhost:${(api.address() as AddressInfo).port}`;

// 1. The package, as packages/zero/tool/build.ts would build it, installed
//    into the app as a copy, like from npm.
await import('./build-package.ts');
const installed = resolve(here, 'app/node_modules/sw-pkg');
await rm(installed, {recursive: true, force: true});
await cp(resolve(here, 'pkg'), installed, {recursive: true});
await cp(resolve(here, 'pkg-package.json'), resolve(installed, 'package.json'));

const config: InlineConfig = {
  configFile: false,
  root: resolve(here, 'app'),
  logLevel: 'warn',
  cacheDir: resolve(here, 'app/node_modules/.vite'),
  worker: {format: 'es'},
  // INCLUDE=1 tells Vite ahead of time what the app's worker script imports.
  ...(process.env.INCLUDE
    ? {
        optimizeDeps: {
          include: ['sw-pkg/run-worker', 'sw-pkg/out/replicache/src/kv/idb-store.js'],
        },
      }
    : {}),
  build: {target: 'es2022', outDir: resolve(here, 'app/dist'), emptyOutDir: true},
  server: {proxy: {'/push': target, '/pull': target}},
  preview: {proxy: {'/push': target, '/pull': target}},
};

const browser = await chromium.launch();
let failed = 0;

async function check(name: string, origin: string, query: string, works = true) {
  const context = await browser.newContext();
  const errors: string[] = [];
  const open = async () => {
    const page = await context.newPage();
    page.on('console', (m: {type(): string; text(): string}) => {
      if (m.type() === 'error') {
        errors.push(m.text());
      }
    });
    page.on('pageerror', (e: Error) => errors.push(String(e)));
    await page.goto(origin + query);
    return page;
  };
  try {
    const a = await open();
    const b = await open();
    const ready = {timeout: 8000};
    await a.waitForFunction(() => 'rep' in window, undefined, ready);
    await b.waitForFunction(() => 'rep' in window, undefined, ready);
    const before = Number(await a.textContent('#count'));
    await a.click('#inc');
    await b.waitForFunction(
      (want: number) => document.getElementById('count')!.textContent === String(want),
      before + 1,
      ready,
    );
    await a.waitForFunction(() => (window as any).rep.pendingCount === 0, undefined, ready);
    const locks: string[] = await a.evaluate(async () =>
      (await navigator.locks.query()).held!.map(l => l.name!.split(':')[0]).sort(),
    );
    assert.deepEqual(locks, ['rep-db', 'rep-tab', 'rep-tab']);
    // The app's store puts its data in a database of this name.
    const custom: boolean = await a.evaluate(async () =>
      (await indexedDB.databases()).some(db => db.name!.startsWith('custom:')),
    );
    assert.equal(custom, query !== '', 'whose store was used');
    console.log(works ? 'ok -' : 'not ok - (works, but was known not to)', name);
    failed += works ? 0 : 1;
  } catch (e) {
    if (!works) {
      console.log('ok - does NOT work:', name);
      return;
    }
    failed++;
    console.log('not ok -', name);
    console.log('  ', String(e).split('\n')[0]);
    [...new Set(errors)].slice(0, 4).forEach(error => console.log('   [page]', error.slice(0, 300)));
  } finally {
    await context.close();
  }
}

// 2. The app, built.
await build(config);
const built = await preview(config);
const builtURL = built.resolvedUrls!.local[0];
await check('build: two tabs share the worker Vite bundled', builtURL, '');
await check('build: a worker script of the app, with its store', builtURL, '?store=worker');
// Vite builds it as a worker script and drops its exports.
await check('build: a store module by ?worker&url', builtURL, '?store=url', false);
// Vite inlines the TypeScript source as a data: URL.
await check('build: a store module by new URL(…, import.meta.url)', builtURL, '?store=raw', false);
await built.close();

// 3. The app, on Vite's dev server.
await rm(config.cacheDir!, {recursive: true, force: true});
const dev = await createServer(config);
await dev.listen(0);
const devURL = dev.resolvedUrls!.local[0];
await check('dev: two tabs share the worker', devURL, '');
// Vite finds the imports of the app's worker script only when it serves
// it, then bundles them and reloads the page.
await check(
  'dev, first load: a worker script of the app, with its store',
  devURL,
  '?store=worker',
  Boolean(process.env.INCLUDE),
);
await check('dev, second load: a worker script of the app, with its store', devURL, '?store=worker');
await check('dev: a store module by ?worker&url', devURL, '?store=url');
await check('dev: a store module by new URL(…, import.meta.url)', devURL, '?store=raw');
await dev.close();

await browser.close();
api.close();
process.exit(failed ? 1 : 0);
