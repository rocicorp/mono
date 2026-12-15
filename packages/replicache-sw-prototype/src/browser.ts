import type {Store} from '../../replicache/src/kv/store.ts';
import {Rep, type Mutators} from './client.ts';
import type {HubOptions} from './hub.ts';
import type {Puller, Pusher} from './protocol.ts';
import type {WorkerConfig} from './worker.ts';

export type ConnectOptions<M extends Mutators> = {
  workerURL: string | URL;
  name: string;
  mutators: M;
  /**
   * With a URL the worker calls the server itself, and no tab is involved.
   * A function has to run in a tab, so the worker asks one to call it.
   */
  pushURL?: string | undefined;
  pullURL?: string | undefined;
  pusher?: Pusher | undefined;
  puller?: Puller | undefined;
  /**
   * A Zero server, for example `wss://zero.example.com`. Instead of pushing
   * and pulling, the worker holds one WebSocket to it for all tabs.
   */
  zero?: string | undefined;
  /**
   * `'idb'` (the default) and `'mem'` are run inside the worker. A URL is a
   * module the worker loads, exporting `create(name)`. An object with
   * `create` is what `kvStore` takes today: its store stays in the tabs, and
   * the worker reaches it through one of them.
   */
  /** See `Rep`. Per tab. */
  cacheLimit?: number | undefined;
  kvStore?: 'idb' | 'mem' | URL | {create: (name: string) => Store} | undefined;
} & Pick<HubOptions, 'schemaVersion' | 'pullInterval'>;

/** Everything a tab does to join: start or find the worker, and hold a lock. */
export async function connect<M extends Mutators>(
  options: ConnectOptions<M>,
): Promise<Rep<M>> {
  const {workerURL, name, kvStore = 'idb', schemaVersion, pullInterval} = options;
  const inTab = typeof kvStore === 'object' && 'create' in kvStore;
  // The worker would resolve a relative URL against its own script.
  const absolute = (url: string | undefined) =>
    url === undefined ? undefined : new URL(url, document.baseURI).href;
  const config: WorkerConfig = {
    name,
    // A function wins over a URL, as in Replicache.
    pushURL: options.pusher ? undefined : absolute(options.pushURL),
    pullURL: options.puller ? undefined : absolute(options.pullURL),
    zero: options.zero,
    schemaVersion,
    pullInterval,
    kvStore: inTab
      ? 'tab'
      : kvStore instanceof URL
        ? {url: kvStore.href}
        : kvStore,
  };
  const worker = new SharedWorker(workerURL, {
    type: 'module',
    name: JSON.stringify(config),
  });
  // A MessagePort has no close event. The tab holds this lock for as long as
  // it lives, and the worker learns of its death by being granted the lock.
  const lockName = `rep-tab:${crypto.randomUUID()}`;
  await new Promise<void>(held => {
    void navigator.locks.request(lockName, () => {
      held();
      return new Promise(() => {});
    });
  });
  const rep = new Rep({
    port: worker.port,
    mutators: options.mutators,
    pusher: options.pusher,
    puller: options.puller,
    store: inTab ? kvStore.create(`rep:${name}`) : undefined,
    cacheLimit: options.cacheLimit,
    lockName,
  });
  // The hub has the tab the user last looked at do things for it: a tab in
  // the background is throttled and may be frozen.
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') {
      rep.active();
    }
  });
  return rep;
}
