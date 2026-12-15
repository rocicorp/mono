import {
  randomID,
  type Down,
  type Entry,
  type Message,
  type Port,
  type Puller,
  type Mutation,
  type PullResponse,
  type Pusher,
  type Query,
  type Up,
} from './protocol.ts';
import type {LogEntry, Meta, Storage} from './storage.ts';
import {Tabs} from './tabs.ts';

export type HubOptions = {
  schemaVersion?: string | undefined;
  /** Delay before pushing, so a burst of mutations goes out as one request. */
  pushDelay?: number | undefined;
  pullInterval?: number | null | undefined;
  /** First retry delay after a failed sync. Doubles up to 64x. */
  retryDelay?: number | undefined;
  /**
   * How to reach the server from where the hub runs. Without one, the hub
   * asks a tab to call the function the app gave it there.
   */
  pusher?: Pusher | undefined;
  puller?: Puller | undefined;
  /** Replaces pushing and pulling altogether, say by a socket. */
  link?: MakeLink | undefined;
  /** How long a tab gets to answer a push or pull before another is asked. */
  requestTimeout?: number | undefined;
  /** Pass the one a `ProxyStore` uses, so that both ask the same tabs. */
  tabs?: Tabs | undefined;
  /** Resolves once the tab holding the Web Lock `lockName` is gone. */
  whenGone?: ((lockName: string) => Promise<unknown>) | undefined;
};

/** What the hub has learned from the server, to apply as one step. */
export type Update = PullResponse & {
  /** Changes to the set of queries whose rows the snapshot holds. */
  got?: ({op: 'put' | 'del'; hash: string} | {op: 'clear'})[] | undefined;
};

/** What a link sees of the hub. Everything is as of the moment it is read. */
export type LinkHost = {
  readonly meta: Meta;
  readonly pending: Mutation[];
  /** The client IDs of the tabs there are. */
  readonly clientIDs: string[];
  /** What any tab wants synced, by hash. */
  readonly queries: Map<string, Query>;
  apply(update: Update): Promise<void>;
  /** Asks for `sync` to be called soon. */
  wake(): void;
};

/** How the hub and the server keep each other up to date. */
export type Link = {
  /**
   * Called when the hub has, or may have, something for the server, and now
   * and then. A link that polls also fetches here. If it throws, the hub
   * calls it again later, waiting longer each time.
   */
  sync(): Promise<void>;
  close(): void;
};
export type MakeLink = (host: LinkHost) => Link;

/** Replicache's way: push what is pending, then pull. */
const pollLink =
  (push: Pusher, pull: Puller, schemaVersion: string): MakeLink =>
  host => ({
    async sync() {
      const {clientGroupID, cookie} = host.meta;
      const common = {profileID: 'prototype', clientGroupID, schemaVersion};
      const mutations = host.pending;
      if (mutations.length > 0) {
        await push({...common, pushVersion: 1, mutations});
      }
      await host.apply(await pull({...common, pullVersion: 1, cookie}));
    },
    close() {},
  });

type TabPort = Port<Down, Up>;

/**
 * The one owner of storage and of the order of things for a database. It
 * runs in a SharedWorker, or in-process where there is only ever one "tab".
 * It decides when to push and pull, and has one tab at a time do it.
 *
 * It never runs a mutator. Its state is the last server snapshot (in storage
 * only), a cookie, and an ordered log of pending mutations. Tabs read the
 * rows they need from it and derive what they show from exactly that, so all
 * of them agree.
 */
export class Hub {
  readonly #storage: Storage;
  readonly #options: HubOptions;
  readonly #tabs: Tabs;
  readonly #link: Link;
  /** Per tab: its client ID and what it wants synced. */
  readonly #clients = new Map<TabPort, {id: string; queries: Map<string, Query>}>();
  #got = new Set<string>();
  /** The tabs that have been sent `init`, and so get every change after it. */
  readonly #ports = new Set<TabPort>();
  #meta!: Meta;
  #log: LogEntry[] = [];
  /** Counts the pulls applied since this hub started. */
  #version = 0;

  /** Everything waits for storage to load, which can itself need a tab. */
  #tail: Promise<unknown>;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #interval: ReturnType<typeof setInterval> | undefined;
  #syncing = false;
  #syncAgain = false;
  #failures = 0;
  #closed = false;
  /** Storage is loaded. Until then there are no pending mutations to count. */
  readonly ready: Promise<void>;

  constructor(storage: Storage, options: HubOptions = {}) {
    this.#storage = storage;
    this.#options = options;
    const tabs = options.tabs ?? new Tabs(options.requestTimeout);
    this.#tabs = tabs;
    const makeLink =
      options.link ??
      pollLink(
        options.pusher ?? (async push => void (await tabs.request({push}))),
        options.puller ??
          (pull => tabs.request({pull}) as Promise<PullResponse>),
        options.schemaVersion ?? '',
      );
    const hub = this;
    this.#link = makeLink({
      get meta() {
        return hub.#meta;
      },
      get pending() {
        return hub.#log.map(e => e.mutation);
      },
      get clientIDs() {
        return [...hub.#clients.values()].map(client => client.id);
      },
      get queries() {
        return new Map(
          [...hub.#clients.values()].flatMap(client => [...client.queries]),
        );
      },
      apply: update => this.#serial(() => this.#applyPull(update)),
      wake: () => this.#schedule(0),
    });
    this.#tail = this.ready = this.#load();
    const {pullInterval = 60_000} = options;
    if (pullInterval !== null) {
      this.#interval = setInterval(() => this.#schedule(0), pullInterval);
    }
  }

  async #load(): Promise<void> {
    const {meta, log} = await this.#storage.load();
    this.#log = log;
    this.#meta = meta ?? {clientGroupID: randomID(), cookie: null};
    if (!meta) {
      await this.#storage.setMeta(this.#meta);
    }
  }

  get pendingCount(): number {
    return this.#log.length;
  }

  connect(port: TabPort): void {
    port.onmessage = ({data}: Message<Up>) => {
      switch (data.type) {
        case 'hello':
          // At once, not in line: loading storage may be waiting for a tab.
          this.#tabs.add(port);
          this.#clients.set(port, {id: data.clientID, queries: new Map()});
          void this.#serial(async () => {
            port.postMessage({
              type: 'init',
              clientGroupID: this.#meta.clientGroupID,
              version: this.#version,
              pending: this.#log.map(e => e.mutation),
              got: [...this.#got],
            });
            this.#ports.add(port);
            this.#schedule(0);
          });
          if (data.lockName !== undefined) {
            void this.#options
              .whenGone?.(data.lockName)
              .then(() => this.#remove(port));
          }
          break;
        case 'mutate':
          this.#tabs.touch(port);
          void this.#serial(async () => {
            // Durable before any tab is told about it, the sender included.
            this.#log.push(await this.#storage.append(data.mutation));
            this.#broadcast({type: 'mutation', mutation: data.mutation});
            this.#schedule(this.#options.pushDelay ?? 10);
          });
          break;
        case 'queries': {
          const queries = this.#clients.get(port)?.queries;
          data.put?.forEach(query => queries?.set(query.hash, query));
          data.del?.forEach(hash => queries?.delete(hash));
          this.#schedule(0);
          break;
        }
        case 'pull':
          this.#schedule(0);
          break;
        case 'read': {
          const {id, key, prefix = ''} = data;
          // In line with pulls, so `version` is the one the rows are from.
          void this.#serial(async () => {
            let entries: Entry[];
            if (key === undefined) {
              entries = await this.#storage.scan(prefix);
            } else {
              const value = await this.#storage.get(key);
              entries = value === undefined ? [] : [[key, value]];
            }
            port.postMessage({type: 'rows', id, version: this.#version, entries});
          });
          break;
        }
        case 'bye':
          this.#remove(port);
          break;
        case 'active':
          this.#tabs.touch(port);
          break;
        case 'response':
          this.#tabs.respond(data);
          break;
      }
    };
  }

  close(): void {
    this.#closed = true;
    clearTimeout(this.#timer);
    clearInterval(this.#interval);
    this.#link.close();
    this.#ports.clear();
  }

  /**
   * Storage writes and broadcasts run one at a time, so the order tabs hear
   * about changes is the order they were committed.
   */
  #serial<R>(fn: () => R | Promise<R>): Promise<R> {
    const run = this.#tail.then(fn);
    this.#tail = run.catch(e => console.error('hub', e));
    return run;
  }

  #remove(port: TabPort): void {
    this.#tabs.remove(port);
    if (this.#clients.delete(port)) {
      // The server may want to know, and what only that tab wanted is off.
      this.#schedule(0);
    }
    void this.#serial(() => this.#ports.delete(port));
  }

  #broadcast(message: Down): void {
    for (const port of this.#ports) {
      port.postMessage(message);
    }
  }

  #schedule(delay: number): void {
    if (this.#closed || this.#timer !== undefined) {
      return;
    }
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      void this.#sync();
    }, delay);
  }

  async #sync(): Promise<void> {
    if (this.#syncing) {
      this.#syncAgain = true;
      return;
    }
    this.#syncing = true;
    try {
      do {
        this.#syncAgain = false;
        // After everything in line, the load of storage included.
        await this.#serial(() => {});
        await this.#link.sync();
      } while (this.#syncAgain && !this.#closed);
      this.#failures = 0;
    } catch {
      const delay = this.#options.retryDelay ?? 1000;
      this.#schedule(delay * 2 ** Math.min(this.#failures++, 6));
    } finally {
      this.#syncing = false;
    }
  }

  async #applyPull(update: Update): Promise<void> {
    const {cookie, lastMutationIDChanges, patch} = update;
    const got = new Set(this.#got);
    for (const op of update.got ?? []) {
      if (op.op === 'clear') {
        got.clear();
      } else if (op.op === 'put') {
        got.add(op.hash);
      } else {
        got.delete(op.hash);
      }
    }
    const gotChanged =
      got.size !== this.#got.size || [...got].some(hash => !this.#got.has(hash));
    const isConfirmed = ({mutation: {clientID, id}}: LogEntry) =>
      id <= (lastMutationIDChanges[clientID] ?? 0);
    const confirmed = this.#log.filter(isConfirmed).map(e => e.seq);
    if (
      this.#closed ||
      (patch.length === 0 &&
        confirmed.length === 0 &&
        !gotChanged &&
        JSON.stringify(cookie) === JSON.stringify(this.#meta.cookie))
    ) {
      return;
    }
    const meta = {...this.#meta, cookie};
    await this.#storage.applyPull(patch, meta, confirmed);
    this.#meta = meta;
    this.#log = this.#log.filter(e => !isConfirmed(e));
    this.#version++;
    this.#got = got;
    this.#broadcast({
      type: 'sync',
      patch,
      lastMutationIDChanges,
      ...(gotChanged ? {got: [...got]} : {}),
    });
  }
}
