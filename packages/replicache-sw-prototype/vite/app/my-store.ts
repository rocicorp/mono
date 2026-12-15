// Stands in for an app's own store, loaded by the worker.
import {IDBStore} from 'sw-pkg/out/replicache/src/kv/idb-store.js';

export function create(name: string) {
  return new IDBStore(`custom:${name}`);
}
