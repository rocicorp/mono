/// <reference lib="webworker" />
import {IDBStore} from '../../replicache/src/kv/idb-store.ts';
import {MemStore} from '../../replicache/src/kv/mem-store.ts';
import type {Store} from '../../replicache/src/kv/store.ts';
import type {Hub} from './hub.ts';
import {makeHub} from './local.ts';
import type {HubConfig} from './protocol.ts';

declare const self: SharedWorkerGlobalScope;

export type WorkerConfig = HubConfig & {
  /**
   * `idb` and `mem` are Zero's own stores. `url` is a module the worker
   * loads, exporting `create(name)` that returns a store.
   */
  kvStore: 'idb' | 'mem' | {url: string};
};

// The config is the worker's name, so tabs that disagree about it, say on
// the schema, get different workers instead of silently sharing the first.
const config: WorkerConfig = JSON.parse(self.name);

async function openStore(): Promise<Store> {
  const {kvStore} = config;
  const name = `zero-hub:${config.name}`;
  if (kvStore === 'idb') {
    return new IDBStore(name);
  }
  if (kvStore === 'mem') {
    // In the worker, so unlike today all tabs see the same memory store.
    return new MemStore(name);
  }
  const module: {create(name: string): Store} = await import(kvStore.url);
  return module.create(name);
}

const whenLockFree = (lockName: string) =>
  navigator.locks.request(lockName, () => {});

// Only one worker may own a database. A second one, say from a new build
// whose worker script has a different URL, waits here until the first is gone.
const hub = new Promise<Hub>(resolve => {
  void navigator.locks.request(`zero-hub:${config.name}`, async () => {
    resolve(makeHub(config, await openStore(), {whenGone: whenLockFree}));
    await new Promise(() => {});
  });
});

self.onconnect = async e => {
  const [port] = e.ports;
  // Messages wait in the port until the hub sets `onmessage`.
  (await hub).connect(port);
};
