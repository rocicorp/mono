import {IDBStore} from '../../replicache/src/kv/idb-store.ts';
import type {Store} from '../../replicache/src/kv/store.ts';

/**
 * Stands in for an app's own store. The demo uses it both ways: handed to
 * the tab as an object, and built as a module of its own that the worker
 * loads by URL.
 */
export function create(name: string): Store {
  return new IDBStore(`custom:${name}`);
}
