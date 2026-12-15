import {deepEqual as jsonDeepEqual} from '../../shared/src/json.ts';
import type {Store} from '../../replicache/src/kv/store.ts';
import {withRead, withWrite} from '../../replicache/src/with-transactions.ts';
import {resolver, type Resolver} from '../../shared/src/resolver.ts';
import {getSizeOfValue} from '../../shared/src/size-of-value.ts';
import {FENCE} from './proxy-store.ts';
import {
  randomID,
  type Down,
  type Entry,
  type JSONValue,
  type Message,
  type Mutation,
  type PatchOp,
  type Port,
  type Puller,
  type Pusher,
  type Query,
  type Request,
  type Up,
} from './protocol.ts';

const deepEqual = jsonDeepEqual as (a: unknown, b: unknown) => boolean;

export interface ReadTx {
  readonly clientID: string;
  get(key: string): Promise<JSONValue | undefined>;
  has(key: string): Promise<boolean>;
  scan(options?: {prefix?: string}): Promise<Entry[]>;
}

export interface WriteTx extends ReadTx {
  set(key: string, value: JSONValue): Promise<void>;
  del(key: string): Promise<boolean>;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Mutator = (tx: WriteTx, args: any) => Promise<JSONValue | void>;
export type Mutators = Record<string, Mutator>;

type Mutate<M extends Mutators> = {
  [K in keyof M]: (args: Parameters<M[K]>[1]) => ReturnType<M[K]>;
};

/** `undefined` means the key is absent in this layer. */
type Layer = Map<string, JSONValue | undefined>;

type Fetch = (request: {key: string} | {prefix: string}) => Promise<Entry[]>;

type Subscription = {
  body: (tx: ReadTx) => Promise<unknown>;
  onData: (value: never) => void;
  keys: Set<string>;
  prefixes: string[];
  ran: boolean;
  last: unknown;
};

/**
 * Thrown when rows arrive from a newer snapshot than the one the running
 * transaction started on. The transaction is run again on the newer one.
 */
const RETRY = Symbol('retry');

/** The tab has not read this key, so nothing it showed depends on it. */
const UNKNOWN = Symbol('unknown');
type Peeked = JSONValue | undefined | typeof UNKNOWN;

const sizeOf = (key: string, value: JSONValue | undefined) =>
  key.length + (value === undefined ? 0 : getSizeOfValue(value));

/** Adds `prefix` to prefixes of which none is the start of another. */
function addPrefix(prefixes: string[], prefix: string): string[] {
  if (prefixes.some(p => prefix.startsWith(p))) {
    return prefixes;
  }
  return [...prefixes.filter(p => !p.startsWith(prefix)), prefix];
}

/**
 * The rows of the server snapshot that this tab has read and not forgotten.
 * A row is known because it was read by key, or because all rows with some
 * prefix of its key were read by a scan.
 */
class Base {
  /** Least recently read first. */
  readonly #rows: Layer = new Map();
  #prefixes: string[] = [];
  readonly #fetch: Fetch;
  size = 0;

  constructor(fetch: Fetch) {
    this.#fetch = fetch;
  }

  #set(key: string, value: JSONValue | undefined): void {
    this.#delete(key);
    this.#rows.set(key, value);
    this.size += sizeOf(key, value);
  }

  #delete(key: string): void {
    if (this.#rows.has(key)) {
      this.size -= sizeOf(key, this.#rows.get(key));
      this.#rows.delete(key);
    }
  }

  #covered(keyOrPrefix: string): boolean {
    return this.#prefixes.some(prefix => keyOrPrefix.startsWith(prefix));
  }

  peek(key: string): Peeked {
    if (this.#rows.has(key)) {
      return this.#rows.get(key);
    }
    return this.#covered(key) ? undefined : UNKNOWN;
  }

  /** Like `peek`, for a transaction: the row was of use. */
  read(key: string): Peeked {
    if (this.#rows.has(key)) {
      const value = this.#rows.get(key);
      this.#rows.delete(key);
      this.#rows.set(key, value);
      return value;
    }
    return this.#covered(key) ? undefined : UNKNOWN;
  }

  async get(key: string): Promise<JSONValue | undefined> {
    const known = this.read(key);
    if (known !== UNKNOWN) {
      return known;
    }
    const [entry] = await this.#fetch({key});
    this.#set(key, entry?.[1]);
    return entry?.[1];
  }

  /** Makes all rows with `prefix` known. */
  async load(prefix: string): Promise<void> {
    if (this.#covered(prefix)) {
      return;
    }
    for (const [key, value] of await this.#fetch({prefix})) {
      this.#set(key, value);
    }
    this.#prefixes = addPrefix(this.#prefixes, prefix);
  }

  /**
   * Forgets the rows read longest ago until what is left fits in `limit`
   * bytes. A forgotten row is as if never read: changes to it are dropped
   * and the next read asks the hub. So rows that `pinned` subscriptions read
   * stay, however many: a change to them has to reach the subscription.
   */
  evict(limit: number, pinned: {keys: Set<string>; prefixes: string[]}[]): void {
    const isPinned = (key: string) =>
      pinned.some(
        ({keys, prefixes}) =>
          keys.has(key) || prefixes.some(prefix => key.startsWith(prefix)),
      );
    // Pinned rows go to the back of the line, to not be looked at again
    // first thing next time. Hence the count: the loop would meet them again.
    let unvisited = this.#rows.size;
    for (const [key, value] of this.#rows) {
      if (this.size <= limit || unvisited-- === 0) {
        break;
      }
      this.#delete(key);
      if (isPinned(key)) {
        this.#set(key, value);
        continue;
      }
      const covering = this.#prefixes.find(prefix => key.startsWith(prefix));
      if (covering !== undefined) {
        // Not all rows with this prefix are known any more. Those of the
        // pinned scans inside it are.
        let prefixes = this.#prefixes.filter(prefix => prefix !== covering);
        for (const prefix of pinned.flatMap(p => p.prefixes)) {
          if (prefix.startsWith(covering)) {
            prefixes = addPrefix(prefixes, prefix);
          }
        }
        this.#prefixes = prefixes;
      }
    }
  }

  keys(): Iterable<string> {
    return this.#rows.keys();
  }

  /** A change to a row this tab does not know is dropped. */
  apply(op: PatchOp): void {
    if (op.op === 'clear') {
      this.#rows.clear();
      this.size = 0;
      this.#prefixes = [''];
    } else if (this.#covered(op.key)) {
      if (op.op === 'put') {
        this.#set(op.key, op.value);
      } else {
        this.#delete(op.key);
      }
    } else if (this.#rows.has(op.key)) {
      this.#set(op.key, op.op === 'put' ? op.value : undefined);
    }
  }
}

function peek(overlay: Layer, base: Base, key: string): Peeked {
  return overlay.has(key) ? overlay.get(key) : base.peek(key);
}

/** Buffers writes and records what was read, for subscriptions. */
class Tx implements WriteTx {
  readonly clientID: string;
  readonly keys = new Set<string>();
  readonly prefixes: string[] = [];
  readonly writes: Layer = new Map();
  /** Set if a read hit a newer snapshot, even if the caller caught that. */
  retry = false;
  readonly #overlay: Layer;
  readonly #base: Base;

  constructor(clientID: string, overlay: Layer, base: Base) {
    this.clientID = clientID;
    this.#overlay = overlay;
    this.#base = base;
  }

  async #fromBase<R>(read: Promise<R>): Promise<R> {
    try {
      return await read;
    } catch (e) {
      this.retry ||= e === RETRY;
      throw e;
    }
  }

  async get(key: string) {
    this.keys.add(key);
    for (const layer of [this.writes, this.#overlay]) {
      if (layer.has(key)) {
        return layer.get(key);
      }
    }
    return this.#fromBase(this.#base.get(key));
  }

  async has(key: string) {
    return (await this.get(key)) !== undefined;
  }

  // A real implementation keeps the known rows in a sorted structure. This
  // walks all the tab has in memory, but no longer all of the data.
  async scan({prefix = ''} = {}) {
    this.prefixes.push(prefix);
    await this.#fromBase(this.#base.load(prefix));
    const keys = new Set<string>();
    for (const source of [this.writes, this.#overlay, this.#base]) {
      for (const key of source.keys()) {
        if (key.startsWith(prefix)) {
          keys.add(key);
        }
      }
    }
    const entries: Entry[] = [];
    for (const key of [...keys].sort()) {
      const value = this.writes.has(key)
        ? this.writes.get(key)
        : this.#overlay.has(key)
          ? this.#overlay.get(key)
          : this.#base.read(key);
      if (value !== undefined && value !== UNKNOWN) {
        entries.push([key, value]);
      }
    }
    return entries;
  }

  set(key: string, value: JSONValue) {
    this.writes.set(key, value);
    return Promise.resolve();
  }

  async del(key: string) {
    const had = await this.has(key);
    this.writes.set(key, undefined);
    return had;
  }
}

const same = (a: Mutation, b: Mutation | undefined) =>
  a.clientID === b?.clientID && a.id === b.id;

/**
 * The tab side. It reads rows of the server snapshot from the hub as it
 * needs them and keeps them. Layered on top is an overlay with the writes of
 * every pending mutation: first the ones the hub has ordered, then this
 * tab's own that the hub has not acknowledged yet.
 */
export class Rep<M extends Mutators> {
  readonly clientID: string = randomID();
  readonly ready: Promise<void>;
  readonly mutate: Mutate<M>;

  readonly #port: Port<Up, Down>;
  readonly #mutators: M;
  readonly #subscriptions = new Set<Subscription>();
  readonly #base = new Base(request => this.#fetch(request));
  readonly #cacheLimit: number;
  /** How many pulls the base reflects, counted the way the hub counts. */
  #version = 0;
  #overlay: Layer = new Map();
  /** The mutations the overlay holds the writes of. None before `init`. */
  #replayed: Mutation[] | undefined;
  #acked: Mutation[] = [];
  #unacked: Mutation[] = [];
  #lastMutationID = 0;

  readonly #desired = new Map<string, number>();
  #got = new Set<string>();
  #gotWaiters: (() => void)[] = [];

  /** Hub messages not applied yet. */
  readonly #inbox: Down[] = [];
  readonly #reads = new Map<number, Resolver<Entry[]>>();
  #lastReadID = 0;
  /** What keys held before the changes being applied, to find what changed. */
  readonly #before = new Map<string, Peeked>();
  /** Changed keys that subscriptions have not been told about yet. */
  readonly #changed = new Set<string>();
  #tail: Promise<unknown> = Promise.resolve();

  constructor(options: {
    port: Port<Up, Down>;
    mutators: M;
    /**
     * Called when the hub picks this tab to talk to the server. Not needed
     * if the hub was given the means to do that itself.
     */
    pusher?: Pusher | undefined;
    puller?: Puller | undefined;
    /**
     * A store object, if the hub is in a worker and cannot have it. The hub
     * then keeps its data in this tab's store, or another tab's.
     */
    store?: Store | undefined;
    /**
     * How many bytes of rows to keep in memory beyond those that
     * subscriptions read. 100 MB if not given, as for Replicache's cache.
     */
    cacheLimit?: number | undefined;
    lockName?: string | undefined;
  }) {
    const {port, mutators, lockName} = options;
    this.#cacheLimit = options.cacheLimit ?? 100 * 2 ** 20;
    this.#port = port;
    this.#mutators = mutators;

    const {promise, resolve} = resolver<void>();
    this.ready = promise;
    port.onmessage = ({data}: Message<Down>) => {
      if (data.type === 'rows') {
        // Not queued: the transaction waiting for it holds the queue.
        const read = this.#reads.get(data.id);
        this.#reads.delete(data.id);
        if (data.version === this.#version) {
          read?.resolve(data.entries);
        } else {
          read?.reject(RETRY);
        }
        return;
      }
      if (data.type === 'request') {
        const {id} = data;
        this.#serve(data, options).then(
          result => port.postMessage({type: 'response', id, result}),
          e => port.postMessage({type: 'response', id, error: String(e)}),
        );
        return;
      }
      this.#inbox.push(data);
      void this.#run(() => Promise.resolve()).then(resolve);
    };
    port.postMessage({type: 'hello', clientID: this.clientID, lockName});

    const mutate: Record<string, (args: JSONValue) => Promise<unknown>> = {};
    for (const name of Object.keys(mutators)) {
      mutate[name] = args => this.#mutate(name, args);
    }
    this.mutate = mutate as Mutate<M>;
  }

  /** Mutations the server has not confirmed yet, from any tab. */
  get pendingCount(): number {
    return this.#acked.length + this.#unacked.length;
  }

  /** Bytes of rows of the server snapshot held in memory. */
  get cacheSize(): number {
    return this.#base.size;
  }

  /** Mutations of this tab that the hub has not stored yet. */
  get unackedCount(): number {
    return this.#unacked.length;
  }

  async query<R>(body: (tx: ReadTx) => Promise<R>): Promise<R> {
    await this.ready;
    return this.#run(async () => (await this.#read(body)).value);
  }

  subscribe<R>(
    body: (tx: ReadTx) => Promise<R>,
    onData: (value: R) => void,
  ): () => void {
    const subscription: Subscription = {
      body,
      onData,
      keys: new Set(),
      prefixes: [],
      ran: false,
      last: undefined,
    };
    this.#subscriptions.add(subscription);
    void this.ready.then(() =>
      this.#run(() => this.#runSubscription(subscription)),
    );
    return () => this.#subscriptions.delete(subscription);
  }

  pull(): void {
    this.#port.postMessage({type: 'pull'});
  }

  /**
   * Asks for `query` to be kept in sync, for servers that sync queries. It
   * stays wanted until every caller that asked has called what this returns.
   */
  desire(query: Query): () => void {
    const {hash} = query;
    const count = this.#desired.get(hash) ?? 0;
    this.#desired.set(hash, count + 1);
    if (count === 0) {
      this.#port.postMessage({type: 'queries', put: [query]});
    }
    let released = false;
    return () => {
      if (released) {
        return;
      }
      released = true;
      const left = this.#desired.get(hash)! - 1;
      if (left > 0) {
        this.#desired.set(hash, left);
      } else {
        this.#desired.delete(hash);
        this.#port.postMessage({type: 'queries', del: [hash]});
      }
    };
  }

  /** Resolves once the rows of the query with `hash` are here. */
  async got(hash: string): Promise<void> {
    while (!this.#got.has(hash)) {
      await new Promise<void>(resolve => this.#gotWaiters.push(resolve));
    }
  }

  /** Does for the hub what the hub cannot do itself. */
  async #serve(
    request: Request,
    options: {
      pusher?: Pusher | undefined;
      puller?: Puller | undefined;
      store?: Store | undefined;
    },
  ): Promise<unknown> {
    if ('push' in request) {
      if (!options.pusher) {
        throw new Error('this tab has no pusher');
      }
      return options.pusher(request.push);
    }
    if ('pull' in request) {
      if (!options.puller) {
        throw new Error('this tab has no puller');
      }
      return options.puller(request.pull);
    }
    const store = options.store;
    if (!store) {
      throw new Error('this tab has no store');
    }
    if ('get' in request) {
      return withRead(store, read =>
        Promise.all(request.get.map(key => read.get(key))),
      );
    }
    return withWrite(store, async write => {
      const applied = ((await write.get(FENCE)) as number | undefined) ?? 0;
      if (request.seq <= applied) {
        // The hub gave up on this tab and another one already did this, or
        // more. Doing it now would undo what came after.
        return;
      }
      for (const [key, value] of request.put) {
        await write.put(key, value);
      }
      for (const key of request.del) {
        await write.del(key);
      }
      await write.put(FENCE, request.seq);
    });
  }

  /** Tells the hub the user is looking at this tab. */
  active(): void {
    this.#port.postMessage({type: 'active'});
  }

  close(): void {
    this.#port.postMessage({type: 'bye'});
    this.#port.close();
  }

  #fetch(request: {key: string} | {prefix: string}): Promise<Entry[]> {
    const id = ++this.#lastReadID;
    const read = resolver<Entry[]>();
    this.#reads.set(id, read);
    this.#port.postMessage({type: 'read', id, ...request});
    return read.promise;
  }

  /**
   * Runs `once` on up-to-date state, with nothing else running, then tells
   * subscriptions what changed.
   */
  #run<R>(once: () => Promise<R>): Promise<R> {
    const run = this.#tail.then(async () => {
      try {
        return await this.#upToDate(once);
      } finally {
        await this.#notify();
        // Nothing is running, so nothing is in the middle of using a row.
        this.#base.evict(this.#cacheLimit, [...this.#subscriptions]);
      }
    });
    this.#tail = run.catch(() => {});
    return run;
  }

  async #upToDate<R>(once: () => Promise<R>): Promise<R> {
    for (;;) {
      await this.#catchUp();
      try {
        return await once();
      } catch (e) {
        if (e !== RETRY) {
          throw e;
        }
      }
    }
  }

  async #read<R>(body: (tx: ReadTx) => Promise<R>): Promise<{tx: Tx; value: R}> {
    const tx = new Tx(this.clientID, this.#overlay, this.#base);
    try {
      return {tx, value: await body(tx)};
    } finally {
      if (tx.retry) {
        // oxlint-disable-next-line no-unsafe-finally
        throw RETRY;
      }
    }
  }

  #mutate(name: string, args: JSONValue): Promise<unknown> {
    return this.ready.then(() =>
      this.#run(async () => {
        const mutation: Mutation = {
          clientID: this.clientID,
          id: this.#lastMutationID + 1,
          name,
          args,
          timestamp: Date.now(),
        };
        const result = await this.#apply(mutation, this.#overlay, true);
        this.#lastMutationID++;
        this.#unacked.push(mutation);
        this.#replayed!.push(mutation);
        this.#port.postMessage({type: 'mutate', mutation});
        return result;
      }),
    );
  }

  /** Applies queued hub messages to everything but the overlay. */
  #drain(): void {
    for (const message of this.#inbox.splice(0)) {
      switch (message.type) {
        case 'init':
          this.#version = message.version;
          this.#acked = message.pending;
          this.#setGot(message.got);
          break;

        case 'mutation':
          this.#acked.push(message.mutation);
          if (message.mutation.clientID === this.clientID) {
            // Ours, now at the end of the ordered log, where we had it.
            this.#unacked.shift();
          }
          break;

        case 'sync': {
          const {lastMutationIDChanges, patch} = message;
          for (const op of patch) {
            const keys = op.op === 'clear' ? [...this.#base.keys()] : [op.key];
            keys.forEach(key => this.#note(key));
            this.#base.apply(op);
          }
          this.#acked = this.#acked.filter(
            m => m.id > (lastMutationIDChanges[m.clientID] ?? 0),
          );
          this.#version++;
          // The overlay was computed on the previous snapshot.
          this.#replayed = undefined;
          if (message.got) {
            this.#setGot(message.got);
          }
          break;
        }

        case 'rows':
        case 'request':
          break;
      }
    }
  }

  #setGot(hashes: string[]): void {
    this.#got = new Set(hashes);
    this.#gotWaiters.splice(0).forEach(resolve => resolve());
  }

  /** Remembers what `key` holds now, before it changes. */
  #note(key: string): void {
    if (!this.#before.has(key)) {
      this.#before.set(key, peek(this.#overlay, this.#base, key));
    }
  }

  /**
   * Makes the overlay hold the writes of all pending mutations, in order, on
   * the current snapshot. If the overlay already holds a leading part of
   * them, only the rest run. Otherwise all are replayed into a fresh overlay:
   * that is the rebase, and its cost follows the number of pending
   * mutations, not the size of the data.
   */
  async #catchUp(): Promise<void> {
    if (this.#inbox.length === 0) {
      return;
    }
    for (;;) {
      this.#drain();
      const pending = [...this.#acked, ...this.#unacked];
      const replayed = this.#replayed;
      try {
        if (replayed?.every((m, i) => same(m, pending[i]))) {
          for (const mutation of pending.slice(replayed.length)) {
            await this.#apply(mutation, this.#overlay);
            replayed.push(mutation);
          }
        } else {
          const overlay: Layer = new Map();
          for (const mutation of pending) {
            await this.#apply(mutation, overlay);
          }
          this.#overlay.forEach((_, key) => this.#note(key));
          const old = this.#overlay;
          overlay.forEach((_, key) => {
            if (!this.#before.has(key)) {
              this.#before.set(key, peek(old, this.#base, key));
            }
          });
          this.#overlay = overlay;
          this.#replayed = pending;
        }
        break;
      } catch (e) {
        if (e !== RETRY) {
          throw e;
        }
      }
    }

    for (const [key, before] of this.#before) {
      // A key nobody had read cannot have been shown to anybody.
      if (before !== UNKNOWN) {
        const after = peek(this.#overlay, this.#base, key);
        if (after === UNKNOWN || !deepEqual(before, after)) {
          this.#changed.add(key);
        }
      }
    }
    this.#before.clear();
  }

  /**
   * Runs a mutator against `overlay` and, if it does not throw, moves its
   * writes there.
   */
  async #apply(
    mutation: Mutation,
    overlay: Layer,
    rethrow = false,
  ): Promise<unknown> {
    const tx = new Tx(mutation.clientID, overlay, this.#base);
    let result;
    try {
      result = await this.#mutators[mutation.name](tx, mutation.args);
    } catch (e) {
      if (tx.retry) {
        throw RETRY;
      }
      if (rethrow) {
        throw e;
      }
      // As in Replicache, a mutation that throws on replay has no effect.
      console.error('replaying', mutation, e);
      return undefined;
    }
    if (tx.retry) {
      throw RETRY;
    }
    for (const [key, value] of tx.writes) {
      // Only matters when `overlay` is the live one. Harmless otherwise.
      const before = peek(overlay, this.#base, key);
      if (before !== UNKNOWN && !deepEqual(before, value)) {
        this.#changed.add(key);
      }
      overlay.set(key, value);
    }
    return result;
  }

  async #notify(): Promise<void> {
    while (this.#changed.size > 0) {
      const changed = [...this.#changed];
      this.#changed.clear();
      for (const subscription of this.#subscriptions) {
        const {keys, prefixes, ran} = subscription;
        const affected = (key: string) =>
          keys.has(key) || prefixes.some(prefix => key.startsWith(prefix));
        if (ran && changed.some(affected)) {
          await this.#upToDate(() => this.#runSubscription(subscription));
        }
      }
    }
  }

  async #runSubscription(subscription: Subscription): Promise<void> {
    if (!this.#subscriptions.has(subscription)) {
      return;
    }
    try {
      const {tx, value} = await this.#read(subscription.body);
      subscription.keys = tx.keys;
      subscription.prefixes = tx.prefixes;
      if (!subscription.ran || !deepEqual(value, subscription.last)) {
        subscription.ran = true;
        subscription.last = value;
        subscription.onData(value as never);
      }
    } catch (e) {
      if (e === RETRY) {
        throw e;
      }
      console.error('subscription', e);
    }
  }
}
