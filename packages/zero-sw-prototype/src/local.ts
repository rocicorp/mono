import type {Store} from '../../replicache/src/kv/store.ts';
import type {Schema} from '../../zero-types/src/schema.ts';
import {Hub, type HubOptions} from './hub.ts';
import {localPorts, type Down, type HubConfig, type Up} from './protocol.ts';
import {Storage} from './storage.ts';
import {Tab, type Mutators, type TabOptions} from './tab.ts';
import {zeroLink} from './zero-link.ts';

/** What makes a hub, wherever it runs. */
export function makeHub(
  config: HubConfig,
  store: Store,
  options: Partial<HubOptions> = {},
): Hub {
  const {server, tables, userID} = config;
  return new Hub(new Storage(store), tables, {
    link: zeroLink({server, tables, userID}),
    ...options,
  });
}

/** One hub per database name in this JavaScript context. */
const hubs = new Map<string, Hub>();

/**
 * Connects to a hub running in this JavaScript context, starting it if this
 * is the first client for `name`. This is the whole setup where there is one
 * context: React Native, Node, or a page without SharedWorker that accepts
 * not sharing with other tabs. `WebSocket` is the only thing it needs the
 * platform to have.
 *
 * The first client's `store`, `server` and `hub` are the hub's; later
 * clients for the same `name` only join it.
 */
export function connectLocal<S extends Schema, M extends Mutators<S>>(
  options: Omit<TabOptions<S, M>, 'port' | 'lockName'> & {
    name: string;
    server: string;
    userID?: string | undefined;
    /** What `kvStore.create(name)` returns today. */
    store: () => Store;
    hub?: Partial<HubOptions> | undefined;
  },
): Tab<S, M> {
  const {name, server, userID, store, schema} = options;
  let hub = hubs.get(name);
  if (!hub) {
    hub = makeHub(
      {name, server, userID, tables: schema.tables},
      store(),
      options.hub,
    );
    hubs.set(name, hub);
  }
  const [tabPort, hubPort] = localPorts<Up, Down>();
  hub.connect(hubPort);
  return new Tab({...options, port: tabPort});
}

/** Stops the hub for `name`, and with it its connection to the server. */
export function closeLocal(name: string): void {
  hubs.get(name)?.close();
  hubs.delete(name);
}
