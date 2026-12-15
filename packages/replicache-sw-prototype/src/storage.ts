import type {Entry, JSONValue, Mutation, PatchOp} from './protocol.ts';

export type Meta = {clientGroupID: string; cookie: JSONValue};
export type LogEntry = {seq: number; mutation: Mutation};

type Store = 'pages' | 'meta' | 'log';
type Row = {store: Store; key: string | number; value?: unknown};

/** The little that is asked of IndexedDB, or of a Map in tests. */
export interface KV {
  get(store: Store, keys: (string | number)[]): Promise<unknown[]>;
  values(store: Store): Promise<unknown[]>;
  /**
   * Atomic. A row without a value is deleted. `clearPages` empties the
   * `pages` store before anything is written.
   */
  write(rows: Row[], clearPages?: boolean): Promise<void>;
}

/** Page `id` holds the rows from key `first` up to the next page's `first`. */
type Directory = {first: string; id: number}[];

const byKey = ([a]: Entry, [b]: Entry) => (a < b ? -1 : a > b ? 1 : 0);

/**
 * Everything the hub persists: the last server snapshot, one meta row, and
 * the ordered log of pending mutations.
 *
 * The snapshot is stored as pages of neighboring rows, because IndexedDB
 * charges per put far more than per byte. A directory, kept in memory and
 * stored as one row, says which page holds which keys. With one owner and no
 * old versions to keep, pages are simply overwritten in place.
 */
export class Storage {
  readonly #kv: KV;
  readonly #pageSize: number;
  #directory: Directory = [{first: '', id: 0}];
  #nextPageID = 1;

  constructor(kv: KV, pageSize = 32) {
    this.#kv = kv;
    this.#pageSize = pageSize;
  }

  /** Call first. */
  async load(): Promise<{meta: Meta | undefined; log: LogEntry[]}> {
    const [meta, directory] = (await this.#kv.get('meta', ['meta', 'dir'])) as [
      Meta | undefined,
      Directory | undefined,
    ];
    if (directory) {
      this.#directory = directory;
      this.#nextPageID = Math.max(...directory.map(page => page.id)) + 1;
    }
    return {meta, log: (await this.#kv.values('log')) as LogEntry[]};
  }

  setMeta(meta: Meta): Promise<void> {
    return this.#kv.write([{store: 'meta', key: 'meta', value: meta}]);
  }

  append(entry: LogEntry): Promise<void> {
    return this.#kv.write([{store: 'log', key: entry.seq, value: entry}]);
  }

  async get(key: string): Promise<JSONValue | undefined> {
    const {id} = this.#directory[this.#pageIndex(this.#directory, key)];
    const [page] = await this.#pages([id]);
    return page.find(entry => entry[0] === key)?.[1];
  }

  /** In key order. */
  async scan(prefix: string): Promise<Entry[]> {
    const directory = this.#directory;
    const start = this.#pageIndex(directory, prefix);
    let end = start + 1;
    // Keys with the prefix are neighbors, and so are the pages they start.
    while (directory[end]?.first.startsWith(prefix)) {
      end++;
    }
    const pages = await this.#pages(
      directory.slice(start, end).map(page => page.id),
    );
    return pages.flat().filter(([key]) => key.startsWith(prefix));
  }

  /** One atomic step: patch the snapshot, move the cookie, drop confirmed mutations. */
  async applyPull(
    patch: PatchOp[],
    meta: Meta,
    confirmed: number[],
  ): Promise<void> {
    const lastClear = patch.findLastIndex(op => op.op === 'clear');
    const cleared = lastClear !== -1;
    const directory = cleared ? [{first: '', id: 0}] : this.#directory;
    let nextPageID = cleared ? 1 : this.#nextPageID;

    const opsByPage = new Map<Directory[number], PatchOp[]>();
    for (const op of patch.slice(lastClear + 1)) {
      if (op.op !== 'clear') {
        const page = directory[this.#pageIndex(directory, op.key)];
        opsByPage.set(page, [...(opsByPage.get(page) ?? []), op]);
      }
    }
    const touched = [...opsByPage.keys()];
    const before = cleared
      ? touched.map((): Entry[] => [])
      : await this.#pages(touched.map(page => page.id));

    const rows: Row[] = [];
    const newDirectory = directory.filter(page => !opsByPage.has(page));
    touched.forEach((page, i) => {
      const map = new Map(before[i]);
      for (const op of opsByPage.get(page)!) {
        if (op.op === 'put') {
          map.set(op.key, op.value);
        } else if (op.op === 'del') {
          map.delete(op.key);
        }
      }
      const entries = [...map].sort(byKey);
      if (entries.length === 0) {
        rows.push({store: 'pages', key: page.id});
        // The first page stays in the directory, so every key has a page.
        if (page.first === '') {
          newDirectory.push(page);
        }
        return;
      }
      // A page that grew too big is split into equal parts. Pages are never
      // merged: one that shrinks stays small until it is empty.
      const parts = Math.ceil(entries.length / this.#pageSize);
      const size = Math.ceil(entries.length / parts);
      for (let part = 0; part < parts; part++) {
        const value = entries.slice(part * size, (part + 1) * size);
        const id = part === 0 ? page.id : nextPageID++;
        rows.push({store: 'pages', key: id, value});
        newDirectory.push({first: part === 0 ? page.first : value[0][0], id});
      }
    });
    newDirectory.sort((a, b) => (a.first < b.first ? -1 : 1));

    rows.push(
      {store: 'meta', key: 'meta', value: meta},
      {store: 'meta', key: 'dir', value: newDirectory},
      ...confirmed.map((seq): Row => ({store: 'log', key: seq})),
    );
    await this.#kv.write(rows, cleared);
    this.#directory = newDirectory;
    this.#nextPageID = nextPageID;
  }

  /** The index of the last page that starts at or before `key`. */
  #pageIndex(directory: Directory, key: string): number {
    let low = 0;
    let high = directory.length - 1;
    while (low < high) {
      const middle = (low + high + 1) >> 1;
      if (directory[middle].first <= key) {
        low = middle;
      } else {
        high = middle - 1;
      }
    }
    return low;
  }

  async #pages(ids: number[]): Promise<Entry[][]> {
    const pages = (await this.#kv.get('pages', ids)) as (Entry[] | undefined)[];
    return pages.map(page => page ?? []);
  }
}

export class MemKV implements KV {
  readonly #stores = {
    pages: new Map<string | number, unknown>(),
    meta: new Map<string | number, unknown>(),
    log: new Map<string | number, unknown>(),
  };

  get(store: Store, keys: (string | number)[]) {
    return Promise.resolve(keys.map(key => this.#stores[store].get(key)));
  }

  values(store: Store) {
    return Promise.resolve([...this.#stores[store].values()]);
  }

  write(rows: Row[], clearPages = false) {
    if (clearPages) {
      this.#stores.pages.clear();
    }
    for (const {store, key, value} of rows) {
      if (value === undefined) {
        this.#stores[store].delete(key);
      } else {
        this.#stores[store].set(key, value);
      }
    }
    return Promise.resolve();
  }
}

function result<T>(request: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

export class IDBKV implements KV {
  readonly #db: IDBDatabase;

  private constructor(db: IDBDatabase) {
    this.#db = db;
  }

  static async open(name: string): Promise<IDBKV> {
    const request = indexedDB.open(name, 1);
    request.onupgradeneeded = () => {
      for (const store of ['pages', 'meta', 'log']) {
        request.result.createObjectStore(store);
      }
    };
    return new IDBKV(await result(request));
  }

  get(store: Store, keys: (string | number)[]) {
    const objectStore = this.#db.transaction(store).objectStore(store);
    return Promise.all(keys.map(key => result(objectStore.get(key))));
  }

  values(store: Store) {
    return result(this.#db.transaction(store).objectStore(store).getAll());
  }

  write(rows: Row[], clearPages = false) {
    const tx = this.#db.transaction(['pages', 'meta', 'log'], 'readwrite');
    if (clearPages) {
      tx.objectStore('pages').clear();
    }
    for (const {store, key, value} of rows) {
      if (value === undefined) {
        tx.objectStore(store).delete(key);
      } else {
        tx.objectStore(store).put(value, key);
      }
    }
    return new Promise<void>((resolve, reject) => {
      tx.oncomplete = () => resolve();
      tx.onabort = tx.onerror = () => reject(tx.error);
    });
  }
}
