/// <reference lib="webworker" />
import {Hub, type HubOptions} from './hub.ts';
import {IDBStore} from '../../replicache/src/kv/idb-store.ts';
import {Storage} from './storage.ts';

declare const self: SharedWorkerGlobalScope;

export type WorkerConfig = {name: string} & Pick<
  HubOptions,
  'pushURL' | 'pullURL' | 'schemaVersion' | 'pullInterval'
>;

// The config is the worker's name, so tabs that disagree about it get
// different workers instead of silently sharing the first one's.
const config: WorkerConfig = JSON.parse(self.name);

const whenLockFree = (lockName: string) =>
  navigator.locks.request(lockName, () => {});

// Only one worker may own a database. A second one, say from a new build
// whose worker script has a different URL, waits here until the first is gone.
const hub = new Promise<Hub>(resolve => {
  void navigator.locks.request(`rep-db:${config.name}`, async () => {
    const storage = new Storage(new IDBStore(`rep:${config.name}`));
    resolve(await Hub.open(storage, {...config, whenGone: whenLockFree}));
    await new Promise(() => {});
  });
});

self.onconnect = async e => {
  const [port] = e.ports;
  // Messages wait in the port until the hub sets `onmessage`.
  (await hub).connect(port);
};
