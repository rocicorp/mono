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

type Fetch = (url: string, init: RequestInit) => Promise<Response>;

async function post(url: string, body: unknown, fetcher: Fetch = fetch) {
  const response = await fetcher(url, {
    method: 'POST',
    headers: {'content-type': 'application/json'},
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    throw new Error(`${url}: HTTP ${response.status}`);
  }
  return response;
}

/** What `pushURL` means today. Runs wherever the pusher is called: a tab. */
export const httpPusher =
  (url: string, fetcher?: Fetch): Pusher =>
  async request => {
    await post(url, request, fetcher);
  };

/** What `pullURL` means today. */
export const httpPuller =
  (url: string, fetcher?: Fetch): Puller =>
  async request =>
    (await post(url, request, fetcher)).json();
