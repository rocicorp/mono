// The in-process setup must not need anything only a browser has, because
// React Native has none of it. This file takes those things away first.
import assert from 'node:assert/strict';
import {test} from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';

const missing = (name: string) => ({
  configurable: true,
  get() {
    throw new Error(`${name} is not available here`);
  },
});
for (const name of [
  'MessageChannel',
  'MessagePort',
  'BroadcastChannel',
  'SharedWorker',
  'Worker',
  'structuredClone',
  'indexedDB',
  'crypto',
  'fetch',
  'navigator',
  'document',
]) {
  Object.defineProperty(globalThis, name, missing(name));
}
// Hermes may not have it.
Object.defineProperty(Promise, 'withResolvers', {value: undefined});

const {MemStore} = await import('../../replicache/src/kv/mem-store.ts');
const {Backend} = await import('../demo/backend.ts');
const {mutators} = await import('../demo/mutators.ts');
const {ZeroBackend} = await import('../demo/zero-backend.ts');
const {tableQuery, zeroMutators} = await import('../demo/zero-mutators.ts');
const {closeLocal, connectLocal} = await import('../src/mod.ts');

async function until(condition: () => boolean | Promise<boolean>) {
  for (let i = 0; i < 1000; i++) {
    if (await condition()) {
      return;
    }
    await sleep(1);
  }
  assert.fail('timed out');
}

test('two clients share one hub without any browser API', async () => {
  const backend = new Backend();
  const storeName = `in-process${Math.random()}`;
  let online = false;
  const open = () =>
    connectLocal({
      name: 'app',
      // Stands in for a custom kvStore, such as expo-sqlite.
      store: () => new MemStore(storeName),
      mutators,
      pusher: async request => {
        assert.ok(online, 'offline');
        await backend.push(request);
      },
      puller: async request => {
        assert.ok(online, 'offline');
        return backend.pull(request as never);
      },
      hub: {pushDelay: 1, retryDelay: 2, pullInterval: null},
    });
  const a = open();
  const b = open();
  const seen: unknown[] = [];
  b.subscribe(tx => tx.get('n'), v => seen.push(v));

  assert.equal(await a.mutate.increment({key: 'n', delta: 2}), 2);
  // The other client hears of it through the hub, a moment later.
  for (let i = 0; seen.at(-1) !== 2; i++) {
    assert.ok(i < 1000, 'timed out');
    await sleep(1);
  }
  assert.equal(await b.mutate.increment({key: 'n', delta: 3}), 5);
  for (let i = 0; a.pendingCount < 2; i++) {
    assert.ok(i < 1000, 'timed out');
    await sleep(1);
  }
  assert.equal(await a.query(tx => tx.get('n')), 5);

  online = true;
  a.pull();
  for (let i = 0; a.pendingCount + b.pendingCount > 0; i++) {
    assert.ok(i < 1000, 'timed out');
    await sleep(1);
  }
  assert.deepEqual(backend.entries(), [['n', 5]]);
  assert.deepEqual(await b.query(tx => tx.scan()), [['n', 5]]);
  assert.deepEqual(seen, [undefined, 2, 5]);
  a.close();
  b.close();
});

test('the in-process hub holds the one WebSocket to a Zero server', async () => {
  const backend = new ZeroBackend();
  // React Native has WebSocket. This one's other end is the mock server.
  class FakeWebSocket {
    onmessage: ((event: {data: unknown}) => void) | null = null;
    onclose: (() => void) | null = null;
    onerror: (() => void) | null = null;
    #open = true;
    binaryType = '';
    readonly #server = {
      binaryType: 'arraybuffer',
      onmessage: null as ((event: {data: unknown}) => void) | null,
      onclose: null as (() => void) | null,
      onerror: null,
      send: (data: string | ArrayBuffer) =>
        void setTimeout(() => this.#open && this.onmessage?.({data})),
      close: () => this.close(),
    };
    constructor(url: string) {
      backend.connect(url, this.#server);
    }
    send(data: string | ArrayBuffer) {
      setTimeout(() => this.#open && this.#server.onmessage?.({data}));
    }
    close() {
      if (this.#open) {
        this.#open = false;
        setTimeout(() => {
          this.onclose?.();
          this.#server.onclose?.();
        });
      }
    }
  }
  Object.defineProperty(globalThis, 'WebSocket', {
    configurable: true,
    value: FakeWebSocket,
  });

  const storeName = `in-process-zero${Math.random()}`;
  const open = () =>
    connectLocal({
      name: 'zero-app',
      store: () => new MemStore(storeName),
      mutators: zeroMutators,
      zero: 'ws://zero.test',
      hub: {pushDelay: 1, retryDelay: 2, pullInterval: null},
    });
  backend.set('issue', {id: '1', title: 'a'});
  backend.set('secret', {id: 'x'});
  const a = open();
  const b = open();
  a.desire(tableQuery('issue'));
  b.desire(tableQuery('counter'));
  await Promise.all([a.got('table:issue'), b.got('table:counter')]);
  assert.equal(backend.opened, 1);

  await a.mutate.bump({table: 'counter', id: 'n'});
  await b.mutate.bump({table: 'counter', id: 'n'});
  await until(() => a.pendingCount + b.pendingCount === 0);
  const rows = [
    ['e/counter/n', {id: 'n', n: 2}],
    ['e/issue/1', {id: '1', title: 'a'}],
  ];
  assert.deepEqual(await a.query(tx => tx.scan()), rows);
  assert.deepEqual(await b.query(tx => tx.scan()), rows);
  assert.deepEqual(
    backend.entries().filter(([key]) => key.startsWith('e/counter/')),
    [rows[0]],
  );
  assert.equal(backend.opened, 1);
  a.close();
  b.close();
  closeLocal('zero-app');
});
