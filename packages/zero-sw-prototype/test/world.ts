// Tabs, a hub and a mock Zero server in one process, wired with in-memory
// ports and sockets.
import assert from 'node:assert/strict';
import {setTimeout as sleep} from 'node:timers/promises';
import {MemStore} from '../../replicache/src/kv/mem-store.ts';
import {Hub} from '../src/hub.ts';
import {localPorts, type Down, type Up} from '../src/protocol.ts';
import {Storage} from '../src/storage.ts';
import {Tab, type TabOptions} from '../src/tab.ts';
import {zeroLink, type Socket} from '../src/zero-link.ts';
import {mutators, rowsOf, schema, type AppMutators, type AppSchema} from './app.ts';
import {MockZero} from './mock-zero.ts';

export type AppTab = Tab<AppSchema, AppMutators>;

/** Two ends of a socket in memory. Messages arrive later, in order. */
export function socketPair(): [Socket, Socket] {
  let open = true;
  const end = (other: () => Socket): Socket => ({
    binaryType: 'arraybuffer',
    onmessage: null,
    onclose: null,
    onerror: null,
    send(data) {
      setTimeout(() => open && other().onmessage?.({data}));
    },
    close() {
      if (open) {
        open = false;
        setTimeout(() => {
          a.onclose?.();
          b.onclose?.();
        });
      }
    },
  });
  const a: Socket = end(() => b);
  const b: Socket = end(() => a);
  return [a, b];
}

/** Where the hub's sockets go, if not to the mock server. */
export type Server = {
  url: string;
  open: (url: string, protocol: string) => Socket;
  setDown: (down: boolean) => void;
};

export class World {
  readonly backend = new MockZero(schema, mutators, rowsOf);
  readonly storeName = `zero${Math.random()}`;
  readonly tabs = new Set<AppTab>();
  readonly #server: Server;
  storage!: Storage;
  hub!: Hub;

  constructor(server?: Server) {
    this.#server = server ?? {
      url: 'ws://zero.test',
      open: (url, protocol) => {
        const [client, server] = socketPair();
        this.backend.connect(url, protocol, server);
        return client;
      },
      setDown: down => {
        this.backend.down = down;
        if (down) {
          this.backend.dropAll();
        }
      },
    };
    this.openHub();
  }

  openHub() {
    this.storage = new Storage(new MemStore(this.storeName));
    this.hub = new Hub(this.storage, schema.tables, {
      pushDelay: 1,
      retryDelay: 2,
      link: zeroLink({
        server: this.#server.url,
        tables: schema.tables,
        userID: 'u1',
        connectTimeout: 2000,
        open: this.#server.open,
      }),
    });
  }

  openTab(
    options: Partial<TabOptions<AppSchema, AppMutators>> = {},
  ): AppTab {
    const [tabPort, hubPort] = localPorts<Up, Down>();
    this.hub.connect(hubPort);
    const tab: AppTab = new Tab({port: tabPort, schema, mutators, ...options});
    this.tabs.add(tab);
    return tab;
  }

  closeTab(tab: AppTab) {
    tab.close();
    this.tabs.delete(tab);
  }

  killHub() {
    this.tabs.forEach(tab => this.closeTab(tab));
    this.hub.close();
  }

  setDown(down: boolean) {
    this.#server.setDown(down);
  }

  /** Nothing is pending anywhere. */
  async settled() {
    await this.hub.ready;
    await until(
      () =>
        this.hub.pendingCount === 0 &&
        [...this.tabs].every(tab => tab.pendingCount === 0),
    );
  }

  /** Every mutation made so far is stored by the hub. */
  delivered() {
    return until(() => [...this.tabs].every(tab => tab.unackedCount === 0));
  }
}

const PATIENCE = 20_000;

export async function until(condition: () => boolean | Promise<boolean>) {
  for (const start = Date.now(); Date.now() - start < PATIENCE; ) {
    if (await condition()) {
      return;
    }
    await sleep(1);
  }
  assert.fail('timed out');
}

/** Waits until `actual()` equals `expected`, and says how it differs if not. */
export async function eventually(
  actual: () => unknown | Promise<unknown>,
  expected: unknown,
) {
  for (const start = Date.now(); Date.now() - start < PATIENCE; ) {
    try {
      assert.deepEqual(plain(await actual()), expected);
      return;
    } catch {
      await sleep(1);
    }
  }
  assert.deepEqual(plain(await actual()), expected);
}

/** Without the bookkeeping a view keeps on its rows under symbols. */
export const plain = <T>(value: T): T => structuredClone(value);

export function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}
