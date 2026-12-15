import type {ReadonlyJSONValue} from '../../shared/src/json.ts';
import type {Read, Store, Write} from '../../replicache/src/kv/store.ts';
import type {JSONValue} from './protocol.ts';
import type {Tabs} from './tabs.ts';

/** Where a store keeps the highest write `seq` it has applied. */
export const FENCE = 'fence';

type Value = ReadonlyJSONValue | undefined;

/**
 * A store for the hub whose data is in a store object that the app gave to
 * a tab, which is how `kvStore` is passed today. Each transaction is sent to
 * one tab as a whole and run there on the real store.
 *
 * If that tab fails or does not answer, the same transaction is sent to
 * another tab. This is safe because the hub is the only writer, a write is
 * the same puts and deletes however often it is applied, and a write that
 * arrives late is refused by the store itself (see `seq` in the protocol).
 */
export class ProxyStore implements Store {
  readonly #tabs: Tabs;
  #seq: Promise<number> | undefined;
  closed = false;

  constructor(tabs: Tabs) {
    this.#tabs = tabs;
  }

  async #request<R>(what: Parameters<Tabs['request']>[0]): Promise<R> {
    for (;;) {
      try {
        return (await this.#tabs.request(what)) as R;
      } catch {
        // Another tab, or the same one again if it is the only one.
      }
    }
  }

  /** Gets in the same turn of the event loop travel as one request. */
  #batch: {keys: string[]; values: Promise<Value[]>} | undefined;

  #get(key: string): Promise<Value> {
    if (!this.#batch) {
      const keys: string[] = [];
      const values = Promise.resolve().then(() => {
        this.#batch = undefined;
        return this.#request<Value[]>({get: keys});
      });
      this.#batch = {keys, values};
    }
    const {keys, values} = this.#batch;
    const index = keys.push(key) - 1;
    return values.then(all => all[index]);
  }

  read(): Promise<Read> {
    // The hub does one thing at a time and nobody else writes, so reads
    // need no transaction of their own to see a consistent store.
    return Promise.resolve({
      get: key => this.#get(key),
      has: async key => (await this.#get(key)) !== undefined,
      release: () => {},
      closed: false,
    });
  }

  write(): Promise<Write> {
    const writes = new Map<string, Value>();
    const get = (key: string) =>
      writes.has(key) ? Promise.resolve(writes.get(key)) : this.#get(key);
    return Promise.resolve({
      get,
      has: async key => (await get(key)) !== undefined,
      put: (key, value) => {
        writes.set(key, value);
        return Promise.resolve();
      },
      del: key => {
        writes.set(key, undefined);
        return Promise.resolve();
      },
      commit: async () => {
        // Continue after the last write of whichever hub was here before.
        this.#seq ??= this.#get(FENCE).then(seq => (seq as number) ?? 0);
        const seq = (await this.#seq) + 1;
        this.#seq = Promise.resolve(seq);
        const put: [string, JSONValue][] = [];
        const del: string[] = [];
        for (const [key, value] of writes) {
          if (value === undefined) {
            del.push(key);
          } else {
            put.push([key, value as JSONValue]);
          }
        }
        await this.#request({seq, put, del});
      },
      release: () => {},
      closed: false,
    });
  }

  close(): Promise<void> {
    this.closed = true;
    return Promise.resolve();
  }
}
