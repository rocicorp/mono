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
const {connectLocal} = await import('../src/mod.ts');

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
