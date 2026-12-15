import {
  randomID,
  type Down,
  type Entry,
  type Message,
  type Port,
  type PullResponse,
  type Up,
} from './protocol.ts';
import type {LogEntry, Meta, Storage} from './storage.ts';

export type HubOptions = {
  schemaVersion?: string | undefined;
  /** Delay before pushing, so a burst of mutations goes out as one request. */
  pushDelay?: number | undefined;
  pullInterval?: number | null | undefined;
  /** First retry delay after a failed sync. Doubles up to 64x. */
  retryDelay?: number | undefined;
  /** How long a tab gets to answer a push or pull before another is asked. */
  requestTimeout?: number | undefined;
  /** Resolves once the tab holding the Web Lock `lockName` is gone. */
  whenGone?: ((lockName: string) => Promise<unknown>) | undefined;
};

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
  /** Least recently active first. The last one runs pushes and pulls. */
  readonly #ports = new Set<TabPort>();
  readonly #requests = new Map<
    number,
    {port: TabPort; done: (response: Up & {type: 'response'}) => void}
  >();
  #lastRequestID = 0;
  #meta: Meta;
  #log: LogEntry[];
  /** Counts the pulls applied since this hub started. */
  #version = 0;

  #tail: Promise<unknown> = Promise.resolve();
  #timer: ReturnType<typeof setTimeout> | undefined;
  #interval: ReturnType<typeof setInterval> | undefined;
  #syncing = false;
  #syncAgain = false;
  #failures = 0;
  #closed = false;

  static async open(storage: Storage, options: HubOptions): Promise<Hub> {
    let {meta, log} = await storage.load();
    if (!meta) {
      meta = {clientGroupID: randomID(), cookie: null};
      await storage.setMeta(meta);
    }
    return new Hub(storage, options, meta, log);
  }

  private constructor(
    storage: Storage,
    options: HubOptions,
    meta: Meta,
    log: LogEntry[],
  ) {
    this.#storage = storage;
    this.#options = options;
    this.#meta = meta;
    this.#log = log;
    const {pullInterval = 60_000} = options;
    if (pullInterval !== null) {
      this.#interval = setInterval(() => this.#schedule(0), pullInterval);
    }
  }

  get pendingCount(): number {
    return this.#log.length;
  }

  connect(port: TabPort): void {
    port.onmessage = ({data}: Message<Up>) => {
      switch (data.type) {
        case 'hello':
          void this.#serial(async () => {
            port.postMessage({
              type: 'init',
              clientGroupID: this.#meta.clientGroupID,
              version: this.#version,
              pending: this.#log.map(e => e.mutation),
            });
            this.#ports.add(port);
            this.#schedule(0);
          });
          if (data.lockName !== undefined) {
            void this.#options
              .whenGone?.(data.lockName)
              .then(() => this.#serial(() => this.#remove(port)));
          }
          break;
        case 'mutate':
          this.#touch(port);
          void this.#serial(async () => {
            // Durable before any tab is told about it, the sender included.
            this.#log.push(await this.#storage.append(data.mutation));
            this.#broadcast({type: 'mutation', mutation: data.mutation});
            this.#schedule(this.#options.pushDelay ?? 10);
          });
          break;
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
          void this.#serial(() => this.#remove(port));
          break;
        case 'active':
          this.#touch(port);
          break;
        case 'response':
          this.#requests.get(data.id)?.done(data);
          break;
      }
    };
  }

  close(): void {
    this.#closed = true;
    clearTimeout(this.#timer);
    clearInterval(this.#interval);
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

  /** Moves a tab to the end of the line, where the next request goes. */
  #touch(port: TabPort): void {
    if (this.#ports.delete(port)) {
      this.#ports.add(port);
    }
  }

  #remove(port: TabPort): void {
    this.#ports.delete(port);
    for (const [id, request] of this.#requests) {
      if (request.port === port) {
        request.done({type: 'response', id, error: 'tab closed'});
      }
    }
  }

  /** Has the most recently active tab run a push or a pull. */
  async #request(
    what: Pick<Down & {type: 'request'}, 'push' | 'pull'>,
  ): Promise<PullResponse | undefined> {
    const port = [...this.#ports].pop();
    if (!port) {
      throw new Error('no tab');
    }
    const id = ++this.#lastRequestID;
    let timer;
    const response = await new Promise<Up & {type: 'response'}>(done => {
      this.#requests.set(id, {port, done});
      port.postMessage({type: 'request', id, ...what});
      // A tab can be frozen by the browser and never answer.
      timer = setTimeout(
        () => done({type: 'response', id, error: 'timeout'}),
        this.#options.requestTimeout ?? 30_000,
      );
    });
    clearTimeout(timer);
    this.#requests.delete(id);
    if (response.error !== undefined) {
      // Whatever went wrong, try another tab next time, if there is one.
      if (this.#ports.delete(port)) {
        const others = [...this.#ports];
        this.#ports.clear();
        [port, ...others].forEach(p => this.#ports.add(p));
      }
      throw new Error(response.error);
    }
    return response.result;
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
        const {clientGroupID, cookie} = this.#meta;
        const common = {
          profileID: 'prototype',
          clientGroupID,
          schemaVersion: this.#options.schemaVersion ?? '',
        };
        if (this.#log.length > 0) {
          const mutations = this.#log.map(e => e.mutation);
          await this.#request({push: {...common, pushVersion: 1, mutations}});
        }
        const response = await this.#request({
          pull: {...common, pullVersion: 1, cookie},
        });
        if (!response) {
          throw new Error('pull without a response');
        }
        await this.#serial(() => this.#applyPull(response));
      } while (this.#syncAgain && !this.#closed);
      this.#failures = 0;
    } catch {
      const delay = this.#options.retryDelay ?? 1000;
      this.#schedule(delay * 2 ** Math.min(this.#failures++, 6));
    } finally {
      this.#syncing = false;
    }
  }

  async #applyPull(response: PullResponse): Promise<void> {
    const {cookie, lastMutationIDChanges, patch} = response;
    const isConfirmed = ({mutation: {clientID, id}}: LogEntry) =>
      id <= (lastMutationIDChanges[clientID] ?? 0);
    const confirmed = this.#log.filter(isConfirmed).map(e => e.seq);
    if (
      this.#closed ||
      (patch.length === 0 &&
        confirmed.length === 0 &&
        JSON.stringify(cookie) === JSON.stringify(this.#meta.cookie))
    ) {
      return;
    }
    const meta = {...this.#meta, cookie};
    await this.#storage.applyPull(patch, meta, confirmed);
    this.#meta = meta;
    this.#log = this.#log.filter(e => !isConfirmed(e));
    this.#version++;
    this.#broadcast({type: 'sync', patch, lastMutationIDChanges});
  }
}
