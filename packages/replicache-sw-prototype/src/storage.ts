import type {Entry, JSONValue, Mutation, PatchOp} from './protocol.ts';

export type Meta = {clientGroupID: string; cookie: JSONValue};
export type LogEntry = {seq: number; mutation: Mutation};

/**
 * Everything the hub persists: the last server snapshot as flat key/value
 * rows, one meta row, and the ordered log of pending mutations.
 */
export interface Storage {
  load(): Promise<{meta: Meta | undefined; log: LogEntry[]}>;
  setMeta(meta: Meta): Promise<void>;
  get(key: string): Promise<JSONValue | undefined>;
  /** In key order. */
  scan(prefix: string): Promise<Entry[]>;
  append(entry: LogEntry): Promise<void>;
  /** One atomic step: patch the snapshot, move the cookie, drop confirmed mutations. */
  applyPull(patch: PatchOp[], meta: Meta, confirmed: number[]): Promise<void>;
}

export class MemStorage implements Storage {
  #meta: Meta | undefined;
  #data = new Map<string, JSONValue>();
  #log = new Map<number, Mutation>();

  load() {
    const log = [...this.#log].map(([seq, mutation]) => ({seq, mutation}));
    return Promise.resolve({meta: this.#meta, log});
  }

  setMeta(meta: Meta) {
    this.#meta = meta;
    return Promise.resolve();
  }

  get(key: string) {
    return Promise.resolve(this.#data.get(key));
  }

  scan(prefix: string) {
    const entries = [...this.#data].filter(([key]) => key.startsWith(prefix));
    return Promise.resolve(entries.sort(([a], [b]) => (a < b ? -1 : 1)));
  }

  append({seq, mutation}: LogEntry) {
    this.#log.set(seq, mutation);
    return Promise.resolve();
  }

  applyPull(patch: PatchOp[], meta: Meta, confirmed: number[]) {
    for (const op of patch) {
      if (op.op === 'put') {
        this.#data.set(op.key, op.value);
      } else if (op.op === 'del') {
        this.#data.delete(op.key);
      } else {
        this.#data.clear();
      }
    }
    this.#meta = meta;
    for (const seq of confirmed) {
      this.#log.delete(seq);
    }
    return Promise.resolve();
  }
}

const DATA = 'data';
const META = 'meta';
const LOG = 'log';

function done(tx: IDBTransaction): Promise<void> {
  return new Promise((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = tx.onerror = () => reject(tx.error);
  });
}

function result<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

export class IDBStorage implements Storage {
  readonly #db: IDBDatabase;

  private constructor(db: IDBDatabase) {
    this.#db = db;
  }

  static async open(name: string): Promise<IDBStorage> {
    const request = indexedDB.open(name, 1);
    request.onupgradeneeded = () => {
      const db = request.result;
      db.createObjectStore(DATA);
      db.createObjectStore(META);
      db.createObjectStore(LOG, {keyPath: 'seq'});
    };
    return new IDBStorage(await result(request));
  }

  async load() {
    const tx = this.#db.transaction([META, LOG]);
    const [meta, log] = await Promise.all([
      result<Meta | undefined>(tx.objectStore(META).get(META)),
      result<LogEntry[]>(tx.objectStore(LOG).getAll()),
    ]);
    return {meta, log};
  }

  setMeta(meta: Meta) {
    const tx = this.#db.transaction(META, 'readwrite');
    tx.objectStore(META).put(meta, META);
    return done(tx);
  }

  get(key: string) {
    const store = this.#db.transaction(DATA).objectStore(DATA);
    return result<JSONValue | undefined>(store.get(key));
  }

  async scan(prefix: string) {
    const store = this.#db.transaction(DATA).objectStore(DATA);
    // IndexedDB orders string keys by UTF-16 code unit, as `<` does in JS.
    const range = IDBKeyRange.bound(prefix, prefix + '\uffff', false, true);
    const [keys, values] = await Promise.all([
      result(store.getAllKeys(range)),
      result<JSONValue[]>(store.getAll(range)),
    ]);
    return keys.map((key, i): Entry => [key as string, values[i]]);
  }

  append(entry: LogEntry) {
    const tx = this.#db.transaction(LOG, 'readwrite');
    tx.objectStore(LOG).put(entry);
    return done(tx);
  }

  applyPull(patch: PatchOp[], meta: Meta, confirmed: number[]) {
    const tx = this.#db.transaction([DATA, META, LOG], 'readwrite');
    const data = tx.objectStore(DATA);
    for (const op of patch) {
      if (op.op === 'put') {
        data.put(op.value, op.key);
      } else if (op.op === 'del') {
        data.delete(op.key);
      } else {
        data.clear();
      }
    }
    tx.objectStore(META).put(meta, META);
    for (const seq of confirmed) {
      tx.objectStore(LOG).delete(seq);
    }
    return done(tx);
  }
}
