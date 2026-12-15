import {Lock} from '@rocicorp/lock';
import type {Read, Store, Write} from '../../../../replicache/src/kv/store.ts';
import {assert} from '../../../../shared/src/asserts.ts';
import type {ReadonlyJSONValue} from '../../../../shared/src/json.ts';
import {getSizeOfValue} from '../../../../shared/src/size-of-value.ts';
import * as v from '../../../../shared/src/valita.ts';
import {
  nullableVersionSchema,
  type NullableVersion,
} from '../../../../zero-protocol/src/version.ts';
import {pendingMutationSchema, type PendingMutation} from './hub-protocol.ts';

/** One key of the snapshot with its value. */
export type StorageEntry = readonly [key: string, value: ReadonlyJSONValue];

/** What the hub stores once per database. */
export type StorageMeta = {
  readonly clientGroupID: string;
  readonly cookie: NullableVersion;
};

/** A pending mutation at its place in the log: a higher `seq` is later. */
export type LogEntry = {
  readonly seq: number;
  readonly mutation: PendingMutation;
};

/** The size a page is split at: the size of a B+tree chunk in Replicache. */
export const DEFAULT_PAGE_BYTES = 16 * 1024;

const FORMAT = 1;
const META_KEY = 'meta';
const DIRECTORY_KEY = 'dir';
const LOG_RANGE_KEY = 'log';
const logKey = (seq: number) => `l/${seq}`;
const pageKey = (id: number) => `p/${id}`;

const metaSchema = v.readonlyObject({
  format: v.number(),
  clientGroupID: v.string(),
  cookie: nullableVersionSchema,
});

/** Page `id` has the keys from `first` up to the `first` of the next page. */
type DirectoryEntry = {readonly first: string; readonly id: number};
type Directory = readonly DirectoryEntry[];

const directorySchema: v.Type<Directory> = v.readonlyArray(
  v.readonlyObject({first: v.string(), id: v.number()}),
);

/** Log entries have a `seq` from `first` up to `next`. Some may be gone. */
const logRangeSchema = v.readonlyObject({
  first: v.number(),
  next: v.number(),
});

const pageSchema = v.readonlyArray(v.tuple([v.string(), v.unknown()]));

const FIRST_PAGE: DirectoryEntry = {first: '', id: 0};
const EMPTY_DIRECTORY: Directory = [FIRST_PAGE];

const deleted = Symbol();
type PendingValue = ReadonlyJSONValue | typeof deleted;

/** The storage does not have the format this code reads and writes. */
export class StorageFormatError extends Error {
  override readonly name = 'StorageFormatError';
}

/** The changes one {@link Storage.write} makes. They are stored together. */
export interface StorageWrite {
  /**
   * The value of `key` in the snapshot, as this transaction has changed it
   * so far.
   */
  get(key: string): Promise<ReadonlyJSONValue | undefined>;
  put(key: string, value: ReadonlyJSONValue): void;
  del(key: string): void;
  /** Removes every key of the snapshot. Not the meta, and not the log. */
  clear(): void;
  setMeta(meta: StorageMeta): void;
  /** Adds `mutation` at the end of the log. */
  appendMutation(mutation: PendingMutation): LogEntry;
  /** Removes the log entries with these `seq`. */
  removeMutations(seqs: Iterable<number>): void;
}

type State = {
  readonly directory: Directory;
  readonly nextPageID: number;
  /** The `seq` of every log entry there is, in order. */
  readonly seqs: readonly number[];
  readonly nextSeq: number;
};

/**
 * Everything the hub persists: the server snapshot as a sorted map from
 * string keys to JSON values, one meta value, and the ordered log of pending
 * mutations. It is written through the `Store` interface that Zero's
 * `kvStore` option names, so every store there is can hold it.
 *
 * The snapshot is stored as pages of neighbouring keys, because stores
 * charge per write far more than per byte. A directory, kept in memory and
 * stored as one value, says which page has which keys. The hub is the one
 * owner of its storage and keeps no old versions, so pages are overwritten
 * in place. A page that grows over the page size is split evenly, and one
 * that shrinks under a quarter of it takes in the page after it.
 *
 * Operations run one at a time, in the order they were started.
 */
export class Storage {
  readonly #store: Store;
  readonly #pageBytes: number;
  readonly #lock = new Lock();
  #state: State | undefined;

  /**
   * @param pageBytes The size a page is split at. A single entry larger than
   *   this has a page to itself.
   */
  constructor(store: Store, pageBytes = DEFAULT_PAGE_BYTES) {
    assert(pageBytes > 0, 'pageBytes must be positive');
    this.#store = store;
    this.#pageBytes = pageBytes;
  }

  /**
   * Reads what is stored. Must have resolved before anything else is called.
   * `meta` is `undefined` when nothing was stored yet.
   */
  open(): Promise<{meta: StorageMeta | undefined; log: LogEntry[]}> {
    return this.#lock.withLock(() =>
      this.#withRead(async read => {
        const storedMeta = await read.get(META_KEY);
        let meta: StorageMeta | undefined;
        if (storedMeta !== undefined) {
          const {format, clientGroupID, cookie} = v.parse(
            storedMeta,
            metaSchema,
            'passthrough',
          );
          if (format !== FORMAT) {
            throw new StorageFormatError(
              `Storage has format ${format}, expected ${FORMAT}`,
            );
          }
          meta = {clientGroupID, cookie};
        }

        const storedDirectory = await read.get(DIRECTORY_KEY);
        const directory =
          storedDirectory === undefined
            ? EMPTY_DIRECTORY
            : v.parse(storedDirectory, directorySchema);
        assert(
          directory.length > 0 && directory[0].first === '',
          'The directory must start with the page of the first keys',
        );

        const storedRange = await read.get(LOG_RANGE_KEY);
        const range =
          storedRange === undefined
            ? {first: 1, next: 1}
            : v.parse(storedRange, logRangeSchema);
        const log: LogEntry[] = [];
        for (let seq = range.first; seq < range.next; seq++) {
          const stored = await read.get(logKey(seq));
          if (stored !== undefined) {
            log.push({seq, mutation: v.parse(stored, pendingMutationSchema)});
          }
        }

        this.#state = {
          directory,
          nextPageID: directory.reduce((max, {id}) => Math.max(max, id), 0) + 1,
          seqs: log.map(entry => entry.seq),
          nextSeq: range.next,
        };
        return {meta, log};
      }),
    );
  }

  /** The value of `key` in the snapshot. */
  get(key: string): Promise<ReadonlyJSONValue | undefined> {
    return this.#lock.withLock(() =>
      this.#withRead(async read => {
        const {directory} = this.#opened();
        const {id} = directory[pageIndex(directory, key)];
        return find(await readPage(read, id), key);
      }),
    );
  }

  /** The entries of the snapshot whose key starts with `prefix`, in order. */
  scan(prefix: string): Promise<StorageEntry[]> {
    return this.#lock.withLock(() =>
      this.#withRead(async read => {
        const {directory} = this.#opened();
        const entries: StorageEntry[] = [];
        const start = pageIndex(directory, prefix);
        // Keys with the prefix are neighbours: they go on into the next page
        // exactly when that page starts with one.
        for (
          let i = start;
          i < directory.length &&
          (i === start || directory[i].first.startsWith(prefix));
          i++
        ) {
          for (const entry of await readPage(read, directory[i].id)) {
            if (entry[0].startsWith(prefix)) {
              entries.push(entry);
            }
          }
        }
        return entries;
      }),
    );
  }

  /**
   * The entries of one page that have a key from `from` up to `end`, in
   * order, and the key to read the page after it from: `next` is `undefined`
   * when no key from `next` up to `end` can be there.
   *
   * Reading from `from` until there is no `next` gives every entry of the
   * range, each as it was when its chunk was read. Writes can be made in
   * between.
   */
  readChunk(
    from: string,
    end: string,
  ): Promise<{entries: StorageEntry[]; next: string | undefined}> {
    return this.#lock.withLock(() =>
      this.#withRead(async read => {
        const {directory} = this.#opened();
        const i = pageIndex(directory, from);
        const entries = (await readPage(read, directory[i].id)).filter(
          ([key]) => key >= from && key < end,
        );
        const next = directory[i + 1]?.first;
        return {
          entries,
          next: next !== undefined && next < end ? next : undefined,
        };
      }),
    );
  }

  /**
   * Makes the changes of `body` in one transaction of the store: all of
   * them are stored when this resolves, and none when it rejects, which it
   * does with what `body` throws.
   */
  write<R>(body: (tx: StorageWrite) => R | Promise<R>): Promise<R> {
    return this.#lock.withLock(async () => {
      const state = this.#opened();
      const kvWrite = await this.#store.write();
      try {
        const tx = new WriteTransaction(kvWrite, state, this.#pageBytes);
        const result = await body(tx);
        const nextState = await tx.flush();
        await kvWrite.commit();
        this.#state = nextState;
        return result;
      } finally {
        kvWrite.release();
      }
    });
  }

  #opened(): State {
    assert(this.#state, 'Storage is not open');
    return this.#state;
  }

  async #withRead<R>(body: (read: Read) => Promise<R>): Promise<R> {
    const read = await this.#store.read();
    try {
      return await body(read);
    } finally {
      read.release();
    }
  }
}

class WriteTransaction implements StorageWrite {
  readonly #kvWrite: Write;
  readonly #state: State;
  readonly #pageBytes: number;
  readonly #pending = new Map<string, PendingValue>();
  readonly #pages = new Map<number, readonly StorageEntry[]>();
  #cleared = false;
  #meta: StorageMeta | undefined;
  readonly #appended: LogEntry[] = [];
  readonly #removed = new Set<number>();
  #nextSeq: number;
  #flushed = false;

  constructor(kvWrite: Write, state: State, pageBytes: number) {
    this.#kvWrite = kvWrite;
    this.#state = state;
    this.#pageBytes = pageBytes;
    this.#nextSeq = state.nextSeq;
  }

  async get(key: string): Promise<ReadonlyJSONValue | undefined> {
    this.#assertOpen();
    const pending = this.#pending.get(key);
    if (pending !== undefined) {
      return pending === deleted ? undefined : pending;
    }
    if (this.#cleared) {
      return undefined;
    }
    const {directory} = this.#state;
    return find(
      await this.#readPage(directory[pageIndex(directory, key)].id),
      key,
    );
  }

  put(key: string, value: ReadonlyJSONValue): void {
    this.#assertOpen();
    this.#pending.set(key, value);
  }

  del(key: string): void {
    this.#assertOpen();
    this.#pending.set(key, deleted);
  }

  clear(): void {
    this.#assertOpen();
    this.#cleared = true;
    this.#pending.clear();
  }

  setMeta(meta: StorageMeta): void {
    this.#assertOpen();
    this.#meta = meta;
  }

  appendMutation(mutation: PendingMutation): LogEntry {
    this.#assertOpen();
    const entry = {seq: this.#nextSeq++, mutation};
    this.#appended.push(entry);
    return entry;
  }

  removeMutations(seqs: Iterable<number>): void {
    this.#assertOpen();
    for (const seq of seqs) {
      this.#removed.add(seq);
    }
  }

  #assertOpen(): void {
    assert(!this.#flushed, 'The storage transaction is over');
  }

  async #readPage(id: number): Promise<readonly StorageEntry[]> {
    let page = this.#pages.get(id);
    if (!page) {
      page = await readPage(this.#kvWrite, id);
      this.#pages.set(id, page);
    }
    return page;
  }

  /** Writes everything to the store's transaction. */
  async flush(): Promise<State> {
    this.#flushed = true;
    const kvWrite = this.#kvWrite;
    const {directory, nextPageID} = await this.#flushPages();

    if (this.#meta) {
      const {clientGroupID, cookie} = this.#meta;
      await kvWrite.put(META_KEY, {format: FORMAT, clientGroupID, cookie});
    }

    let {seqs} = this.#state;
    if (this.#appended.length > 0 || this.#removed.size > 0) {
      for (const {seq, mutation} of this.#appended) {
        if (!this.#removed.has(seq)) {
          await kvWrite.put(logKey(seq), mutation);
        }
      }
      const live: number[] = [];
      for (const seq of seqs) {
        if (this.#removed.has(seq)) {
          await kvWrite.del(logKey(seq));
        } else {
          live.push(seq);
        }
      }
      for (const {seq} of this.#appended) {
        if (!this.#removed.has(seq)) {
          live.push(seq);
        }
      }
      seqs = live;
      await kvWrite.put(LOG_RANGE_KEY, {
        first: seqs[0] ?? this.#nextSeq,
        next: this.#nextSeq,
      });
    }

    return {directory, nextPageID, seqs, nextSeq: this.#nextSeq};
  }

  async #flushPages(): Promise<{directory: Directory; nextPageID: number}> {
    const kvWrite = this.#kvWrite;
    const cleared = this.#cleared;
    let {nextPageID} = this.#state;
    if (cleared) {
      // The store interface has no way to list or clear its keys. The
      // directory names every page there is.
      for (const {id} of this.#state.directory) {
        await kvWrite.del(pageKey(id));
      }
    }
    const base = cleared ? EMPTY_DIRECTORY : this.#state.directory;
    const ops = [...this.#pending];
    ops.sort(compareEntries);
    const load = async (id: number): Promise<readonly StorageEntry[]> =>
      cleared ? [] : await this.#readPage(id);

    const directory: DirectoryEntry[] = [];
    let directoryChanged = cleared;
    let op = 0;
    // The ops of page `d`, which are those up to the first key of the page
    // after it.
    const takeOps = (d: number): number => {
      const upper = base[d + 1]?.first;
      let end = op;
      while (end < ops.length && (upper === undefined || ops[end][0] < upper)) {
        end++;
      }
      return end;
    };

    for (let d = 0; d < base.length; d++) {
      const page = base[d];
      let end = takeOps(d);
      if (end === op) {
        directory.push(page);
        continue;
      }
      const merged = merge(await load(page.id), ops, op, end);
      op = end;
      if (!merged.changed) {
        directory.push(page);
        continue;
      }
      let {entries} = merged;
      // A page that got small takes in the pages after it, so that pages
      // do not stay small for good.
      while (d + 1 < base.length && sizeOf(entries) < this.#pageBytes / 4) {
        const absorbed = base[++d];
        end = takeOps(d);
        entries = [
          ...entries,
          ...merge(await load(absorbed.id), ops, op, end).entries,
        ];
        op = end;
        await kvWrite.del(pageKey(absorbed.id));
        directoryChanged = true;
      }

      const parts = split(entries, this.#pageBytes);
      if (parts.length === 0) {
        await kvWrite.del(pageKey(page.id));
        // The first page stays in the directory, so every key has a page.
        if (page.first === '') {
          directory.push(page);
        } else {
          directoryChanged = true;
        }
        continue;
      }
      for (let i = 0; i < parts.length; i++) {
        if (i === 0) {
          await kvWrite.put(pageKey(page.id), parts[i]);
          directory.push(page);
        } else {
          const id = nextPageID++;
          await kvWrite.put(pageKey(id), parts[i]);
          directory.push({first: parts[i][0][0], id});
          directoryChanged = true;
        }
      }
    }
    assert(op === ops.length, 'Every change has a page');

    if (directoryChanged) {
      await kvWrite.put(DIRECTORY_KEY, directory);
    }
    return {directory, nextPageID};
  }
}

function compareKeys(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function compareEntries(
  a: readonly [string, unknown],
  b: readonly [string, unknown],
): number {
  return compareKeys(a[0], b[0]);
}

function sizeOf(entries: readonly StorageEntry[]): number {
  let size = 0;
  for (const entry of entries) {
    size += getSizeOfValue(entry);
  }
  return size;
}

async function readPage(
  read: Read,
  id: number,
): Promise<readonly StorageEntry[]> {
  const page = await read.get(pageKey(id));
  if (page === undefined) {
    return [];
  }
  // The values are whatever was put: only the shape of the page is checked.
  v.assert(page, pageSchema);
  return page as readonly StorageEntry[];
}

/** The index of the last page that starts at or before `key`. */
function pageIndex(directory: Directory, key: string): number {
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

function find(
  entries: readonly StorageEntry[],
  key: string,
): ReadonlyJSONValue | undefined {
  let low = 0;
  let high = entries.length - 1;
  while (low <= high) {
    const middle = (low + high) >> 1;
    const order = compareKeys(entries[middle][0], key);
    if (order === 0) {
      return entries[middle][1];
    }
    if (order < 0) {
      low = middle + 1;
    } else {
      high = middle - 1;
    }
  }
  return undefined;
}

/**
 * `entries` with the changes `ops[start..end)` made. Both are in key order.
 * `changed` is false when no change did anything that can be told without
 * comparing values: nothing was put, and nothing that is there was deleted.
 */
function merge(
  entries: readonly StorageEntry[],
  ops: readonly (readonly [string, PendingValue])[],
  start: number,
  end: number,
): {entries: StorageEntry[]; changed: boolean} {
  const merged: StorageEntry[] = [];
  let changed = false;
  let e = 0;
  for (let o = start; o < end; o++) {
    const [key, value] = ops[o];
    while (e < entries.length && entries[e][0] < key) {
      merged.push(entries[e++]);
    }
    const exists = e < entries.length && entries[e][0] === key;
    if (exists) {
      e++;
    }
    if (value === deleted) {
      changed ||= exists;
    } else {
      merged.push([key, value]);
      changed = true;
    }
  }
  while (e < entries.length) {
    merged.push(entries[e++]);
  }
  return {entries: merged, changed};
}

/**
 * Cuts `entries` into pages of about the same size, each at most `pageBytes`
 * except that an entry bigger than that has a page to itself.
 */
function split(entries: StorageEntry[], pageBytes: number): StorageEntry[][] {
  if (entries.length === 0) {
    return [];
  }
  const sizes = entries.map(entry => getSizeOfValue(entry));
  const total = sizes.reduce((sum, size) => sum + size, 0);
  if (total <= pageBytes) {
    return [entries];
  }
  // Even parts, so that none starts out small.
  const target = total / Math.ceil(total / pageBytes);
  const parts: StorageEntry[][] = [];
  let part: StorageEntry[] = [];
  let partSize = 0;
  for (let i = 0; i < entries.length; i++) {
    if (
      part.length > 0 &&
      (partSize + sizes[i] > pageBytes || partSize >= target)
    ) {
      parts.push(part);
      part = [];
      partSize = 0;
    }
    part.push(entries[i]);
    partSize += sizes[i];
  }
  parts.push(part);
  return parts;
}
