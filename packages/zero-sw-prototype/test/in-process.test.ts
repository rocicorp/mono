// The setup for React Native: no workers, so the hub runs in the same
// context as its clients. Nothing a browser provides is there but WebSocket.
import assert from 'node:assert/strict';
import {after, test} from 'node:test';
import {setTimeout as sleep} from 'node:timers/promises';
import {MemStore} from '../../replicache/src/kv/mem-store.ts';
import {closeLocal, connectLocal} from '../src/mod.ts';
import type {Socket} from '../src/zero-link.ts';
import {mutators, rowsOf, schema, tableQuery} from './app.ts';
import {MockZero} from './mock-zero.ts';
import {socketPair} from './world.ts';

const backend = new MockZero(schema, mutators, rowsOf);

const removed = [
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
] as const;
const globals = globalThis as Record<string, unknown>;
const saved = Object.fromEntries(
  [...removed, 'WebSocket'].map(name => [
    name,
    Object.getOwnPropertyDescriptor(globalThis, name),
  ]),
);
for (const name of removed) {
  Object.defineProperty(globalThis, name, {value: undefined, configurable: true});
}
// The platform's WebSocket, reaching the mock server.
Object.defineProperty(globalThis, 'WebSocket', {
  configurable: true,
  value: function (url: string, protocol: string): Socket {
    const [client, server] = socketPair();
    backend.connect(url, protocol, server);
    return client;
  },
});
after(() => {
  closeLocal('rn');
  for (const [name, descriptor] of Object.entries(saved)) {
    if (descriptor) {
      Object.defineProperty(globalThis, name, descriptor);
    }
  }
});

test('two clients share a hub that runs next to them', async () => {
  assert.equal(globals.structuredClone, undefined);
  const options = {
    name: 'rn',
    server: 'ws://zero.test',
    store: () => new MemStore(`rn${Math.random()}`),
    schema,
    mutators,
    hub: {pushDelay: 1},
  };
  const a = connectLocal(options);
  const b = connectLocal(options);
  const view = b.materialize(tableQuery('counter'));
  a.materialize(tableQuery('counter'));
  backend.set('counter', {id: 'c', n: 40});
  await a.run(tableQuery('counter'), {type: 'complete'});

  await a.mutate.bump({id: 'c'}).client;
  await b.mutate.bump({id: 'c'}).server;
  for (let i = 0; i < 1000 && a.pendingCount + b.pendingCount > 0; i++) {
    await sleep(1);
  }
  assert.deepEqual(backend.rows('counter'), [{id: 'c', n: 42}]);
  assert.equal((view.data[0] as {n?: number}).n, 42);
  assert.deepEqual(a.rows('counter'), [{id: 'c', n: 42}]);
  // One hub, one connection, for both.
  assert.equal(backend.opened, 1);
});
