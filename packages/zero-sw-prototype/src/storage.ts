import type {Read, Store, Write} from '../../replicache/src/kv/store.ts';
import {withRead, withWrite} from '../../replicache/src/with-transactions.ts';
import {getSizeOfValue} from '../../shared/src/size-of-value.ts';
import type {JSONValue, Mutation} from './protocol.ts';

export type Entry = [key: string, value: JSONValue];
export type PatchOp =
  | {op: 'put'; key: string; value: JSONValue}
  | {op: 'del'; key: string}
  | {op: 'clear'};

export type Meta = {clientGroupID: string; cookie: JSONValue};
export type LogEntry = {seq: number; mutation: Mutation};

/** Page `id` holds the rows from key `first` up to the next page's `first`. */
type Directory = {first: string; id: number}[];

const META = 'meta';
const DIRECTORY = 'dir';
/** `{first, next}`: log entries have a `seq` in that range. Some are gone. */
const LOG_RANGE = 'log';
const logKey = (seq: number) => `l/${seq}`;
const pageKey = (id: number) => `p/${id}`;

const byKey = ([a]: Entry, [b]: Entry) => (a < b ? -1 : a > b ? 1 : 0);

/**
 * Everything the hub persists: the last server snapshot, one meta row, and
 * the ordered log of pending mutations. It is written through the `Store`
 * interface that Zero's `kvStore` option takes, so the stores there are
 * (IndexedDB, memory, sqlite on React Native) work here.
 *
 * The snapshot is stored as pages of neighboring rows, because stores charge
 * per write far more than per byte. A directory, kept in memory and stored
 * as one row, says which page holds which keys. With one owner and no old
 * versions to keep, pages are simply overwritten in place.
 */
export class Storage {
  readonly #store: Store;
  readonly #pageBytes: number;
  #directory: Directory = [{first: '', id: 0}];
  #nextPageID = 1;
  #nextSeq = 1;
  /** The `seq` of every log entry there is, in order. */
  #seqs: number[] = [];

  /** `pageBytes` is the upper size of a B+tree chunk in today's storage. */
  constructor(store: Store, pageBytes = 16 * 1024) {
    this.#store = store;
    this.#pageBytes = pageBytes;
  }

  /** Call first. */
  async load(): Promise<{meta: Meta | undefined; log: LogEntry[]}> {
    return withRead(this.#store, async read => {
      const meta = (await read.get(META)) as Meta | undefined;
      const directory = (await read.get(DIRECTORY)) as Directory | undefined;
      if (directory) {
        this.#directory = directory;
        this.#nextPageID = directory.reduce((m, {id}) => Math.max(m, id), 0) + 1;
      }
      const range = (await read.get(LOG_RANGE)) as
        | {first: number; next: number}
        | undefined;
      const log: LogEntry[] = [];
      for (let seq = range?.first ?? 1; seq < (range?.next ?? 1); seq++) {
        const mutation = (await read.get(logKey(seq))) as Mutation | undefined;
        if (mutation) {
          log.push({seq, mutation});
        }
      }
      this.#seqs = log.map(entry => entry.seq);
      this.#nextSeq = range?.next ?? 1;
      return {meta, log};
    });
  }

  setMeta(meta: Meta): Promise<void> {
    return withWrite(this.#store, write => write.put(META, meta));
  }

  async append(mutation: Mutation): Promise<LogEntry> {
    const seq = this.#nextSeq;
    await withWrite(this.#store, async write => {
      await write.put(logKey(seq), mutation);
      await this.#putLogRange(write, [...this.#seqs, seq], seq + 1);
    });
    this.#seqs.push(seq);
    this.#nextSeq = seq + 1;
    return {seq, mutation};
  }

  #putLogRange(write: Write, seqs: number[], next: number): Promise<void> {
    return write.put(LOG_RANGE, {first: seqs[0] ?? next, next});
  }

  async get(key: string): Promise<JSONValue | undefined> {
    const {id} = this.#directory[this.#pageIndex(this.#directory, key)];
    const page = await withRead(this.#store, read => this.#page(read, id));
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
    const pages = await withRead(this.#store, read =>
      Promise.all(
        directory.slice(start, end).map(({id}) => this.#page(read, id)),
      ),
    );
    return pages.flat().filter(([key]) => key.startsWith(prefix));
  }

  /** One atomic step: patch the snapshot, move the cookie, drop confirmed mutations. */
  async applyPull(
    patch: PatchOp[],
    meta: Meta,
    confirmed: number[],
  ): Promise<void> {
    const lastClear = patch.map(op => op.op).lastIndexOf('clear');
    const cleared = lastClear !== -1;
    const directory = cleared ? [{first: '', id: 0}] : this.#directory;
    let nextPageID = this.#nextPageID;

    const opsByPage = new Map<Directory[number], PatchOp[]>();
    for (const op of patch.slice(lastClear + 1)) {
      if (op.op !== 'clear') {
        const page = directory[this.#pageIndex(directory, op.key)];
        const ops = opsByPage.get(page);
        if (ops) {
          ops.push(op);
        } else {
          opsByPage.set(page, [op]);
        }
      }
    }
    const newDirectory = directory.filter(page => !opsByPage.has(page));
    const seqs = this.#seqs.filter(seq => !confirmed.includes(seq));

    await withWrite(this.#store, async write => {
      if (cleared) {
        // The store interface has no way to list or clear. The directory
        // knows every page there is.
        for (const {id} of this.#directory) {
          await write.del(pageKey(id));
        }
      }
      const touched = [...opsByPage];
      const before = cleared
        ? []
        : await Promise.all(touched.map(([{id}]) => this.#page(write, id)));
      for (const [i, [page, ops]] of touched.entries()) {
        const rows = new Map(before[i]);
        for (const op of ops) {
          if (op.op === 'put') {
            rows.set(op.key, op.value);
          } else if (op.op === 'del') {
            rows.delete(op.key);
          }
        }
        const parts = this.#split([...rows].sort(byKey));
        if (parts.length === 0) {
          await write.del(pageKey(page.id));
          // The first page stays in the directory, so every key has a page.
          if (page.first === '') {
            newDirectory.push(page);
          }
        }
        for (const [i, part] of parts.entries()) {
          const id = i === 0 ? page.id : nextPageID++;
          await write.put(pageKey(id), part);
          newDirectory.push({first: i === 0 ? page.first : part[0][0], id});
        }
      }
      newDirectory.sort((a, b) => (a.first < b.first ? -1 : 1));
      await write.put(DIRECTORY, newDirectory);
      await write.put(META, meta);
      for (const seq of confirmed) {
        await write.del(logKey(seq));
      }
      await this.#putLogRange(write, seqs, this.#nextSeq);
    });
    this.#directory = newDirectory;
    this.#nextPageID = nextPageID;
    this.#seqs = seqs;
  }

  /**
   * Cuts sorted rows into pages of at most `pageBytes`, except that a row
   * bigger than that gets a page to itself. Pages are never merged: one that
   * shrinks stays small until it is empty.
   */
  #split(entries: Entry[]): Entry[][] {
    const parts: Entry[][] = [];
    let size = Infinity;
    for (const entry of entries) {
      const entrySize = getSizeOfValue(entry);
      if (size + entrySize > this.#pageBytes) {
        parts.push([]);
        size = 0;
      }
      parts[parts.length - 1].push(entry);
      size += entrySize;
    }
    return parts;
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

  async #page(read: Read, id: number): Promise<Entry[]> {
    return ((await read.get(pageKey(id))) as Entry[] | undefined) ?? [];
  }
}
