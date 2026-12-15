import type {Store} from '../../replicache/src/kv/store.ts';
import {Rep, type Mutators} from './client.ts';
import {Hub, type HubOptions} from './hub.ts';
import {localPorts, type Down, type Puller, type Pusher, type Up} from './protocol.ts';
import {Storage} from './storage.ts';

/** One hub per database name in this JavaScript context. */
const hubs = new Map<string, Hub>();

/**
 * Connects to a hub running in this JavaScript context, starting it if this
 * is the first client for `name`. This is the whole setup where there is one
 * context: React Native, Node, or a page without SharedWorker that accepts
 * not sharing with other tabs. It uses nothing a browser has to provide.
 */
export function connectLocal<M extends Mutators>(options: {
  name: string;
  /** What `kvStore.create(name)` returns today. */
  store: () => Store;
  mutators: M;
  pusher: Pusher;
  puller: Puller;
  hub?: HubOptions | undefined;
  cacheLimit?: number | undefined;
}): Rep<M> {
  const {name, store, mutators, pusher, puller} = options;
  let hub = hubs.get(name);
  if (!hub) {
    hub = new Hub(new Storage(store()), options.hub);
    hubs.set(name, hub);
  }
  const [tabPort, hubPort] = localPorts<Up, Down>();
  hub.connect(hubPort);
  return new Rep({
    port: tabPort,
    mutators,
    pusher,
    puller,
    cacheLimit: options.cacheLimit,
  });
}
