import type {
  Down,
  Entry,
  JSONValue,
  Message,
  Mutation,
  PatchOp,
  Port,
  Up,
} from './protocol.ts';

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

/** `undefined` is a tombstone: the key is deleted in this layer. */
type Layer = Map<string, JSONValue | undefined>;

type Subscription = {
  body: (tx: ReadTx) => Promise<unknown>;
  onData: (value: never) => void;
  keys: Set<string>;
  prefixes: string[];
  ran: boolean;
  last: unknown;
};

function read(layers: readonly Layer[], key: string): JSONValue | undefined {
  for (const layer of layers) {
    if (layer.has(key)) {
      return layer.get(key);
    }
  }
  return undefined;
}

export function deepEqual(a: unknown, b: unknown): boolean {
  if (a === b) {
    return true;
  }
  if (typeof a !== 'object' || typeof b !== 'object' || !a || !b) {
    return false;
  }
  if (Array.isArray(a) !== Array.isArray(b)) {
    return false;
  }
  const aKeys = Object.keys(a);
  return (
    aKeys.length === Object.keys(b).length &&
    aKeys.every(
      k =>
        Object.hasOwn(b, k) &&
        deepEqual(
          (a as Record<string, unknown>)[k],
          (b as Record<string, unknown>)[k],
        ),
    )
  );
}

/** Buffers writes and records what was read, for subscriptions. */
class Tx implements WriteTx {
  readonly clientID: string;
  readonly keys = new Set<string>();
  readonly prefixes: string[] = [];
  readonly writes: Layer = new Map();
  readonly #layers: Layer[];

  constructor(clientID: string, layers: Layer[]) {
    this.clientID = clientID;
    this.#layers = [this.writes, ...layers];
  }

  get(key: string) {
    this.keys.add(key);
    return Promise.resolve(read(this.#layers, key));
  }

  async has(key: string) {
    return (await this.get(key)) !== undefined;
  }

  // A real implementation keeps Replicache's in-memory B+tree. This is O(n).
  scan({prefix = ''} = {}) {
    this.prefixes.push(prefix);
    const keys = new Set<string>();
    for (const layer of this.#layers) {
      for (const key of layer.keys()) {
        if (key.startsWith(prefix)) {
          keys.add(key);
        }
      }
    }
    const entries: Entry[] = [];
    for (const key of [...keys].sort()) {
      const value = read(this.#layers, key);
      if (value !== undefined) {
        entries.push([key, value]);
      }
    }
    return Promise.resolve(entries);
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

/**
 * The tab side. It holds the server snapshot in memory and, layered on top,
 * the writes of every pending mutation: first the ones the hub has ordered,
 * then this tab's own that the hub has not acknowledged yet.
 */
export class Rep<M extends Mutators> {
  readonly clientID: string = crypto.randomUUID();
  readonly ready: Promise<void>;
  readonly mutate: Mutate<M>;

  readonly #port: Port<Up, Down>;
  readonly #mutators: M;
  readonly #subscriptions = new Set<Subscription>();
  #base = new Map<string, JSONValue>();
  #overlay: Layer = new Map();
  #acked: Mutation[] = [];
  #unacked: Mutation[] = [];
  #lastMutationID = 0;
  #tail: Promise<unknown> = Promise.resolve();

  constructor(options: {
    port: Port<Up, Down>;
    mutators: M;
    lockName?: string | undefined;
  }) {
    const {port, mutators, lockName} = options;
    this.#port = port;
    this.#mutators = mutators;

    const {promise, resolve} = Promise.withResolvers<void>();
    this.ready = promise;
    port.onmessage = ({data}: Message<Down>) =>
      void this.#serial(() => this.#receive(data)).then(resolve);
    port.postMessage({type: 'hello', lockName});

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

  /** Mutations of this tab that the hub has not stored yet. */
  get unackedCount(): number {
    return this.#unacked.length;
  }

  async query<R>(body: (tx: ReadTx) => Promise<R>): Promise<R> {
    await this.ready;
    return this.#serial(() => body(this.#tx(this.clientID)));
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
      this.#serial(() => this.#runSubscription(subscription)),
    );
    return () => this.#subscriptions.delete(subscription);
  }

  pull(): void {
    this.#port.postMessage({type: 'pull'});
  }

  close(): void {
    this.#port.postMessage({type: 'bye'});
    this.#port.close();
  }

  /** Transactions and hub messages run one at a time, in arrival order. */
  #serial<R>(fn: () => R | Promise<R>): Promise<R> {
    const run = this.#tail.then(fn);
    this.#tail = run.catch(() => {});
    return run;
  }

  #tx(clientID: string, overlay = this.#overlay): Tx {
    return new Tx(clientID, [overlay, this.#base]);
  }

  async #mutate(name: string, args: JSONValue): Promise<unknown> {
    await this.ready;
    return this.#serial(async () => {
      const mutation: Mutation = {
        clientID: this.clientID,
        id: this.#lastMutationID + 1,
        name,
        args,
        timestamp: Date.now(),
      };
      const {result, changed} = await this.#run(mutation, this.#overlay, true);
      this.#lastMutationID++;
      this.#unacked.push(mutation);
      this.#port.postMessage({type: 'mutate', mutation});
      await this.#fire(changed);
      return result;
    });
  }

  async #receive(message: Down): Promise<void> {
    switch (message.type) {
      case 'init':
        this.#base = new Map(message.entries);
        this.#acked = message.pending;
        return this.#rebuild([]);

      case 'mutation': {
        const {mutation} = message;
        this.#acked.push(mutation);
        if (mutation.clientID === this.clientID) {
          // Ours, now at the end of the ordered log, where we already had it.
          this.#unacked.shift();
          return;
        }
        if (this.#unacked.length > 0) {
          // It goes before ours, so ours have to run again on top of it.
          return this.#rebuild([]);
        }
        const {changed} = await this.#run(mutation, this.#overlay);
        return this.#fire(changed);
      }

      case 'sync': {
        const {lastMutationIDChanges} = message;
        this.#acked = this.#acked.filter(
          m => m.id > (lastMutationIDChanges[m.clientID] ?? 0),
        );
        return this.#rebuild(message.patch);
      }
    }
  }

  /**
   * Runs a mutator against `overlay` and, if it does not throw, moves its
   * writes there. Returns the keys whose value changed.
   */
  async #run(
    mutation: Mutation,
    overlay: Layer,
    rethrow = false,
  ): Promise<{result?: unknown; changed: string[]}> {
    const tx = this.#tx(mutation.clientID, overlay);
    let result;
    try {
      result = await this.#mutators[mutation.name](tx, mutation.args);
    } catch (e) {
      if (rethrow) {
        throw e;
      }
      // As in Replicache, a mutation that throws on replay has no effect.
      console.error('replaying', mutation, e);
      return {changed: []};
    }
    const changed: string[] = [];
    for (const [key, value] of tx.writes) {
      if (!deepEqual(read([overlay, this.#base], key), value)) {
        changed.push(key);
      }
      overlay.set(key, value);
    }
    return {result, changed};
  }

  /**
   * The rebase: applies a server patch to the snapshot, then replays every
   * pending mutation into a fresh overlay. Its cost follows the number of
   * pending mutations and the size of the patch, not the size of the data.
   */
  async #rebuild(patch: PatchOp[]): Promise<void> {
    const before = new Map<string, JSONValue | undefined>();
    const note = (key: string) => {
      if (!before.has(key)) {
        before.set(key, read([this.#overlay, this.#base], key));
      }
    };
    this.#overlay.forEach((_, key) => note(key));

    for (const op of patch) {
      if (op.op === 'clear') {
        this.#base.forEach((_, key) => note(key));
        this.#base.clear();
      } else {
        note(op.key);
        if (op.op === 'put') {
          this.#base.set(op.key, op.value);
        } else {
          this.#base.delete(op.key);
        }
      }
    }

    const overlay: Layer = new Map();
    for (const mutation of [...this.#acked, ...this.#unacked]) {
      await this.#run(mutation, overlay);
    }
    // A key only the new overlay touches had its snapshot value before.
    overlay.forEach((_, key) => {
      if (!before.has(key)) {
        before.set(key, this.#base.get(key));
      }
    });
    this.#overlay = overlay;

    const changed: string[] = [];
    for (const [key, value] of before) {
      if (!deepEqual(value, read([overlay, this.#base], key))) {
        changed.push(key);
      }
    }
    return this.#fire(changed);
  }

  async #fire(changed: string[]): Promise<void> {
    for (const subscription of this.#subscriptions) {
      const {keys, prefixes, ran} = subscription;
      const affected = (key: string) =>
        keys.has(key) || prefixes.some(prefix => key.startsWith(prefix));
      if (ran && changed.some(affected)) {
        await this.#runSubscription(subscription);
      }
    }
  }

  async #runSubscription(subscription: Subscription): Promise<void> {
    if (!this.#subscriptions.has(subscription)) {
      return;
    }
    try {
      const tx = this.#tx(this.clientID);
      const value = await subscription.body(tx);
      subscription.keys = tx.keys;
      subscription.prefixes = tx.prefixes;
      if (!subscription.ran || !deepEqual(value, subscription.last)) {
        subscription.ran = true;
        subscription.last = value;
        subscription.onData(value as never);
      }
    } catch (e) {
      console.error('subscription', e);
    }
  }
}
