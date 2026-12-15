import type {
  Down,
  Entry,
  JSONValue,
  Message,
  PatchOp,
  Port,
  Up,
} from './protocol.ts';
import type {LogEntry, Meta, Storage} from './storage.ts';

export type HubOptions = {
  pushURL: string;
  pullURL: string;
  schemaVersion?: string | undefined;
  fetch?: typeof fetch | undefined;
  /** Delay before pushing, so a burst of mutations goes out as one request. */
  pushDelay?: number | undefined;
  pullInterval?: number | null | undefined;
  /** First retry delay after a failed sync. Doubles up to 64x. */
  retryDelay?: number | undefined;
  /** Resolves once the tab holding the Web Lock `lockName` is gone. */
  whenGone?: ((lockName: string) => Promise<unknown>) | undefined;
};

type PullResponse = {
  cookie: JSONValue;
  lastMutationIDChanges: Record<string, number>;
  patch: PatchOp[];
};

type TabPort = Port<Down, Up>;

/**
 * The one owner of storage and of the server connection for a database. It
 * runs in a SharedWorker, or in-process where there is only ever one "tab".
 *
 * It never runs a mutator. Its state is the last server snapshot (in storage
 * only), a cookie, and an ordered log of pending mutations. Tabs read the
 * rows they need from it and derive what they show from exactly that, so all
 * of them agree.
 */
export class Hub {
  readonly #storage: Storage;
  readonly #options: HubOptions;
  readonly #ports = new Set<TabPort>();
  #meta: Meta;
  #log: LogEntry[];
  #nextSeq: number;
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
      meta = {clientGroupID: crypto.randomUUID(), cookie: null};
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
    this.#nextSeq = (log.at(-1)?.seq ?? 0) + 1;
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
          });
          if (data.lockName !== undefined) {
            void this.#options
              .whenGone?.(data.lockName)
              .then(() => this.#serial(() => this.#ports.delete(port)));
          }
          this.#schedule(0);
          break;
        case 'mutate':
          void this.#serial(async () => {
            const entry = {seq: this.#nextSeq++, mutation: data.mutation};
            // Durable before any tab is told about it, the sender included.
            await this.#storage.append(entry);
            this.#log.push(entry);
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
          void this.#serial(() => this.#ports.delete(port));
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
          await this.#post(this.#options.pushURL, {
            ...common,
            pushVersion: 1,
            mutations,
          });
        }
        const response = (await this.#post(this.#options.pullURL, {
          ...common,
          pullVersion: 1,
          cookie,
        })) as PullResponse;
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

  async #post(url: string, body: unknown): Promise<unknown> {
    const response = await (this.#options.fetch ?? fetch)(url, {
      method: 'POST',
      headers: {'content-type': 'application/json'},
      body: JSON.stringify(body),
    });
    if (!response.ok) {
      throw new Error(`${url}: HTTP ${response.status}`);
    }
    const text = await response.text();
    return text === '' ? undefined : JSON.parse(text);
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
