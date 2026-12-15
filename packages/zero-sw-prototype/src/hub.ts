import type {TableSchema} from '../../zero-schema/src/table-schema.ts';
import {
  idOf,
  randomID,
  type Down,
  type JSONValue,
  type Message,
  type Mutation,
  type MutationResult,
  type Port,
  type Query,
  type Row,
  type RowPatch,
  type Up,
} from './protocol.ts';
import type {LogEntry, Meta, PatchOp, Storage} from './storage.ts';

export type HubOptions = {
  /** How the hub reaches the server. `zeroLink` is the one there is. */
  link: MakeLink;
  /** Delay before pushing, so a burst of mutations goes out as one message. */
  pushDelay?: number | undefined;
  /** First delay after a failure. Doubles up to 64x. */
  retryDelay?: number | undefined;
  /** Resolves once the tab holding the Web Lock `lockName` is gone. */
  whenGone?: ((lockName: string) => Promise<unknown>) | undefined;
};

/** What the hub has learned from the server, to apply as one step. */
export type Update = {
  cookie: JSONValue;
  lastMutationIDChanges: Record<string, number>;
  patch: RowPatch[];
  /** Changes to the set of queries whose rows the snapshot holds. */
  got: ({op: 'put' | 'del'; hash: string} | {op: 'clear'})[];
  results: MutationResult[];
};

/** What a link sees of the hub. Everything is as of the moment it is read. */
export type LinkHost = {
  readonly meta: Meta;
  readonly pending: Mutation[];
  /** The client IDs of the tabs there are. */
  readonly clientIDs: string[];
  /** What any tab wants synced, by hash. */
  readonly queries: Map<string, Query>;
  /** The token a tab gave last. */
  readonly auth: string | undefined;
  /** Resolves once the update is stored and the tabs have been told. */
  apply(update: Update): Promise<void>;
  /**
   * Asks for `sync` to be called: soon, or if something `failed`, after a
   * delay that grows with every failure in a row.
   */
  wake(failed?: boolean): void;
  /** The server refused `auth`. The tabs are told, and one may have another. */
  needsAuth(message: string): void;
};

/** How the hub and the server keep each other up to date. */
export type Link = {
  /**
   * Called when the hub has, or may have, something for the server. If it
   * throws, the hub calls it again later.
   */
  sync(): Promise<void>;
  close(): void;
};
export type MakeLink = (host: LinkHost) => Link;

type TabPort = Port<Down, Up>;

export const rowKey = (table: string, id: string) => `e/${table}/${id}`;

/**
 * The one owner of a database: of its storage, of the order of mutations and
 * of the connection to zero-cache. It runs in a SharedWorker, or in-process
 * where there is only ever one context.
 *
 * It never runs a mutator or a query, so it needs none of the app's code.
 * Its state is the last server snapshot (in storage only), a cookie, and an
 * ordered log of pending mutations. A tab gets the snapshot once, when it
 * connects, and every change after that in the order it was committed.
 */
export class Hub {
  readonly #storage: Storage;
  readonly #tables: Record<string, TableSchema>;
  readonly #options: HubOptions;
  readonly #link: Link;
  /** Per tab: its client ID and what it wants synced. */
  readonly #clients = new Map<TabPort, {id: string; queries: Map<string, Query>}>();
  #got = new Set<string>();
  /** The tabs that have been sent `init`, and so get every change after it. */
  readonly #ports = new Set<TabPort>();
  #meta!: Meta;
  #log: LogEntry[] = [];
  #auth: string | undefined;
  /** What the server said when it refused `#auth`. */
  #needsAuth: string | undefined;

  /** Storage writes and broadcasts, one at a time, after storage loaded. */
  #tail: Promise<unknown>;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #syncing = false;
  #syncAgain = false;
  #failures = 0;
  #closed = false;
  /** Storage is loaded. Until then there are no pending mutations to count. */
  readonly ready: Promise<void>;

  constructor(
    storage: Storage,
    tables: Record<string, TableSchema>,
    options: HubOptions,
  ) {
    this.#storage = storage;
    this.#tables = tables;
    this.#options = options;
    const hub = this;
    this.#link = options.link({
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
      get auth() {
        return hub.#auth;
      },
      apply: update => this.#serial(() => this.#apply(update)),
      wake: (failed = false) => {
        if (failed) {
          this.#retry();
        } else {
          this.#failures = 0;
          this.#schedule(0);
        }
      },
      needsAuth: message => {
        this.#needsAuth = message;
        this.#broadcast({type: 'needsAuth', message});
      },
    });
    this.#tail = this.ready = this.#load();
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
          this.#clients.set(port, {id: data.clientID, queries: new Map()});
          if (data.auth !== undefined) {
            this.#setAuth(data.auth);
          }
          // In line, so that the rows, what is pending and every change
          // that follows are one consistent history for the tab.
          void this.#serial(async () => {
            for (const table of Object.keys(this.#tables)) {
              const entries = await this.#storage.scan(rowKey(table, ''));
              if (entries.length > 0) {
                const rows = entries.map(entry => entry[1] as Row);
                port.postMessage({type: 'rows', table, rows});
              }
            }
            port.postMessage({
              type: 'init',
              clientGroupID: this.#meta.clientGroupID,
              pending: this.#log.map(e => e.mutation),
              got: [...this.#got],
            });
            if (this.#needsAuth !== undefined) {
              port.postMessage({type: 'needsAuth', message: this.#needsAuth});
            }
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
        case 'auth':
          this.#setAuth(data.auth);
          break;
        case 'bye':
          this.#remove(port);
          break;
      }
    };
  }

  close(): void {
    this.#closed = true;
    clearTimeout(this.#timer);
    this.#link.close();
    this.#ports.clear();
  }

  #setAuth(auth: string | undefined): void {
    if (auth !== this.#auth) {
      this.#auth = auth;
      this.#needsAuth = undefined;
      this.#schedule(0);
    }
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

  #retry(): void {
    const delay = this.#options.retryDelay ?? 1000;
    this.#schedule(delay * 2 ** Math.min(this.#failures++, 6));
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
    } catch {
      this.#retry();
    } finally {
      this.#syncing = false;
    }
  }

  #toStorage(patch: RowPatch[]): PatchOp[] {
    return patch.map(op => {
      if (op.op === 'clear') {
        return op;
      }
      const {primaryKey} = this.#tables[op.table];
      return op.op === 'put'
        ? {
            op: 'put',
            key: rowKey(op.table, idOf(primaryKey, op.row)),
            value: op.row as JSONValue,
          }
        : {op: 'del', key: rowKey(op.table, idOf(primaryKey, op.id))};
    });
  }

  async #apply(update: Update): Promise<void> {
    const {cookie, lastMutationIDChanges, patch, results} = update;
    const got = new Set(this.#got);
    for (const op of update.got) {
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
    if (this.#closed) {
      return;
    }
    const meta = {...this.#meta, cookie};
    await this.#storage.applyPull(this.#toStorage(patch), meta, confirmed);
    this.#meta = meta;
    this.#log = this.#log.filter(e => !isConfirmed(e));
    this.#got = got;
    if (
      patch.length > 0 ||
      confirmed.length > 0 ||
      results.length > 0 ||
      gotChanged
    ) {
      this.#broadcast({
        type: 'sync',
        patch,
        lastMutationIDChanges,
        results,
        ...(gotChanged ? {got: [...got]} : {}),
      });
    }
  }
}
