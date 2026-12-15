import type {Schema} from '../../zero-types/src/schema.ts';
import {Tab, type Mutators, type TabOptions} from './tab.ts';
import type {WorkerConfig} from './worker.ts';

export type ConnectOptions<S extends Schema, M extends Mutators<S>> = Omit<
  TabOptions<S, M>,
  'port' | 'lockName'
> & {
  workerURL: string | URL;
  name: string;
  /** For example `wss://zero.example.com`. */
  server: string;
  userID?: string | undefined;
  /**
   * `'idb'` (the default) and `'mem'` run inside the worker. A URL is a
   * module the worker loads, exporting `create(name)`. A store object, which
   * `kvStore` also takes today, cannot be sent to a worker and has no place
   * here: it is for `connectLocal`.
   */
  kvStore?: 'idb' | 'mem' | URL | undefined;
};

/** Everything a tab does to join: start or find the worker, and hold a lock. */
export async function connect<S extends Schema, M extends Mutators<S>>(
  options: ConnectOptions<S, M>,
): Promise<Tab<S, M>> {
  const {workerURL, name, server, schema, kvStore = 'idb'} = options;
  const config: WorkerConfig = {
    name,
    server,
    userID: options.userID,
    tables: schema.tables,
    kvStore: kvStore instanceof URL ? {url: kvStore.href} : kvStore,
  };
  const worker = new SharedWorker(workerURL, {
    type: 'module',
    name: JSON.stringify(config),
  });
  // A MessagePort has no close event. The tab holds this lock for as long as
  // it lives, and the worker learns of its death by being granted the lock.
  const lockName = `zero-tab:${crypto.randomUUID()}`;
  await new Promise<void>(held => {
    void navigator.locks.request(lockName, () => {
      held();
      return new Promise(() => {});
    });
  });
  return new Tab({...options, port: worker.port, lockName});
}
