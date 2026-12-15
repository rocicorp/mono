/// <reference lib="webworker" />
import {IDBStore} from '../../replicache/src/kv/idb-store.ts';
import {MemStore} from '../../replicache/src/kv/mem-store.ts';
import type {Store} from '../../replicache/src/kv/store.ts';
import {Hub, type HubOptions} from './hub.ts';
import {httpPuller, httpPusher} from './http.ts';
import {ProxyStore} from './proxy-store.ts';
import {Storage} from './storage.ts';
import {Tabs} from './tabs.ts';
import {zeroLink} from './zero-link.ts';

declare const self: SharedWorkerGlobalScope;

export type WorkerConfig = {
  name: string;
  /**
   * `idb` and `mem` are in the worker. `tab` is a store object that the app
   * gave to the tabs, reached through one of them. `url` is a module the
   * worker loads, exporting `create(name)` that returns a store. `worker`
   * is the store the worker script was started with, see `runWorker`.
   */
  kvStore: 'idb' | 'mem' | 'tab' | 'worker' | {url: string};
  /** Absolute. If given, the worker calls the server itself. */
  pushURL?: string | undefined;
  pullURL?: string | undefined;
  /** A Zero server. The worker then holds the one WebSocket to it. */
  zero?: string | undefined;
} & Pick<HubOptions, 'schemaVersion' | 'pullInterval'>;

/**
 * The whole of a worker script. `worker.ts` is one that calls this with
 * nothing. An app that brings its own store writes its own script, which
 * imports the store and passes it here, so that its bundler builds the two
 * together.
 */
export function runWorker(
  options: {createStore?: ((name: string) => Store) | undefined} = {},
): void {
  // The config is the worker's name, so tabs that disagree about it get
  // different workers instead of silently sharing the first one's.
  const config: WorkerConfig = JSON.parse(self.name);
  const tabs = new Tabs();

  async function openStore(): Promise<Store> {
    const {kvStore} = config;
    const name = `rep:${config.name}`;
    if (kvStore === 'idb') {
      return new IDBStore(name);
    }
    if (kvStore === 'mem') {
      // In the worker, so unlike today all tabs see the same memory store.
      return new MemStore(name);
    }
    if (kvStore === 'tab') {
      return new ProxyStore(tabs);
    }
    if (kvStore === 'worker') {
      if (!options.createStore) {
        throw new Error('this worker script was not given a store');
      }
      return options.createStore(name);
    }
    const module: {create(name: string): Store} = await import(kvStore.url);
    return module.create(name);
  }

  const whenLockFree = (lockName: string) =>
    navigator.locks.request(lockName, () => {});

  // Only one worker may own a database. A second one, say from a new build
  // whose worker script has a different URL, waits here until the first is gone.
  const hub = new Promise<Hub>(resolve => {
    void navigator.locks.request(`rep-db:${config.name}`, async () => {
      const storage = new Storage(await openStore());
      const {pushURL, pullURL} = config;
      resolve(
        new Hub(storage, {
          ...config,
          tabs,
          whenGone: whenLockFree,
          pusher: pushURL === undefined ? undefined : httpPusher(pushURL),
          puller: pullURL === undefined ? undefined : httpPuller(pullURL),
          link: config.zero === undefined ? undefined : zeroLink({server: config.zero}),
        }),
      );
      await new Promise(() => {});
    });
  });

  self.onconnect = async e => {
    const [port] = e.ports;
    // Messages wait in the port until the hub sets `onmessage`.
    (await hub).connect(port);
  };
}
