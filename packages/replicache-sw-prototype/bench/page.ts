// Runs the same scenarios against Replicache, built from source, and against
// the prototype, in one page. `run.ts` drives it. Each function returns
// milliseconds, or named parts in milliseconds.
import {
  ReplicachePerfTest,
  range,
  sampleSize,
  setupPersistedData,
} from '../../replicache/src/bench-util.ts';
import {
  jsonArrayTestData,
  jsonObjectTestData,
} from '../../shared/src/test-data.ts';
import {connect} from '../src/browser.ts';
import {IDBStore} from '../../replicache/src/kv/idb-store.ts';
import {
  httpPuller,
  httpPusher,
  Storage,
  type JSONValue,
  type WriteTx,
} from '../src/mod.ts';

type Times = Record<string, number>;

// Like the upstream benchmarks, mutators get their data out of band, so that
// mutation arguments stay small.
let entries: Record<string, JSONValue> = {};

const mutators = {
  async putMap(tx: {set: WriteTx['set']}) {
    for (const [key, value] of Object.entries(entries)) {
      await tx.set(key, value as never);
    }
  },
};

const value = () => jsonObjectTestData(1024) as unknown as JSONValue;
const now = () => performance.now();
const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

const replicache = (name: string, pullURL?: string) =>
  new ReplicachePerfTest({
    name,
    pullInterval: null,
    pushDelay: 9999,
    logLevel: 'error',
    pullURL,
    mutators,
  });

/** `proxied` is the prototype with its store in the tab, not the worker. */
type System = 'replicache' | 'prototype' | 'proxied';
let proxied = false;

const prototype = (name: string) =>
  connect({
    workerURL: new URL('../src/worker.js', import.meta.url),
    name,
    pullInterval: null,
    mutators,
    pusher: httpPusher('/push'),
    puller: httpPuller('/pull'),
    // The proxied variant keeps the same data in a store that is in the tab.
    kvStore: proxied ? {create: storeName => new IDBStore(storeName)} : 'idb',
  });

type Rep = {
  subscribe<R>(
    body: (tx: {get(key: string): Promise<unknown>}) => Promise<R>,
    onData: (value: R) => void,
  ): () => void;
};

/** Resolves once `key` holds `want`, or any value if `want` is left out. */
function seen(rep: Rep, key: string, want?: unknown): Promise<void> {
  return new Promise(resolve => {
    const cancel = rep.subscribe(
      tx => tx.get(key),
      v => {
        if (want === undefined ? v !== undefined : v === want) {
          queueMicrotask(cancel);
          resolve();
        }
      },
    );
  });
}

async function seedPrototype(name: string, numKeys: number) {
  const storage = new Storage(new IDBStore(`rep:${name}`));
  await storage.load();
  const values = jsonArrayTestData(numKeys, 1024);
  await storage.applyPull(
    values.map((v, i) => ({
      op: 'put' as const,
      key: `key${i}`,
      value: v as unknown as JSONValue,
    })),
    // The bench server answers -1 with its current cookie and no patch.
    {clientGroupID: crypto.randomUUID(), cookie: -1},
    [],
  );
}

const seed = {
  replicache: (name: string, numKeys: number) =>
    setupPersistedData(name, numKeys),
  prototype: seedPrototype,
  proxied: seedPrototype,
};

type Tx = {
  get(key: string): Promise<unknown>;
  scan(options: {prefix: string}): unknown;
};

async function read100(tx: Tx, numKeys: number) {
  let count = 0;
  for (const i of sampleSize(range(numKeys), 100)) {
    count += Object.keys((await tx.get(`key${i}`)) as object).length;
  }
  return count;
}

// Three digits after `key` select 111 of 100,000 keys.
async function scan111(tx: Tx) {
  const prefix = `key${100 + Math.floor(Math.random() * 900)}`;
  let count = 0;
  // An async iterable in Replicache, a promise of an array in the prototype.
  for await (const _ of (await tx.scan({prefix})) as AsyncIterable<unknown>) {
    count++;
  }
  if (count !== 111) {
    throw new Error(`scanned ${count}`);
  }
  return count;
}

/**
 * Opens a client on stored data and reads from it, twice: `first` in a fresh
 * page, `second` while the first is still open (for the prototype, that is
 * with the worker already running).
 */
async function startup(
  system: System,
  name: string,
  numKeys: number,
  what: 'read' | 'scan',
): Promise<Times> {
  const body = (tx: Tx) => (what === 'read' ? read100(tx, numKeys) : scan111(tx));
  const once = async () => {
    const start = now();
    const rep =
      system === 'replicache' ? replicache(name) : await prototype(name);
    await rep.query(tx => body(tx as unknown as Tx));
    return now() - start;
  };
  const first = await once();
  const second = await once();
  return {first, second};
}

async function firstPull(rep: {pull(): unknown; query: Function}) {
  // Replicache's pull() resolves when done. The prototype's only asks the
  // hub, which pulls at hello anyway; give it time.
  await rep.pull();
  await rep.query(() => Promise.resolve());
  await sleep(300);
}

/** A pull that changes one key, with 1,000 pending mutations to replay. */
async function rebase(
  system: System,
  name: string,
  arm: () => Promise<void>,
): Promise<Times> {
  const rep =
    system === 'replicache' ? replicache(name, '/pull') : await prototype(name);
  // Both must hold the server's current cookie before the timed pull.
  await firstPull(rep);
  const begin = now();
  entries = Object.fromEntries(range(1000).map(i => [`key${i}`, value()]));
  await rep.mutate.putMap(undefined as never);
  for (let i = 0; i < 1000; i++) {
    entries = {key: value()};
    await rep.mutate.putMap(undefined as never);
  }
  const mutated = now() - begin;
  // Durable: persisted by Replicache, stored by the prototype's hub.
  if (system === 'replicache') {
    await (rep as ReturnType<typeof replicache>).persist();
  } else {
    while ((rep as Rep).unackedCount > 0) {
      await sleep(1);
    }
  }
  const durable = now() - begin;
  await sleep(500);
  if ('pendingCount' in rep && rep.pendingCount !== 1001) {
    throw new Error(`${rep.pendingCount} pending`);
  }
  await arm();
  const start = now();
  const done = seen(rep as Rep, 'pull-done');
  void rep.pull();
  await done;
  return {
    'the 1,001 mutations': mutated,
    'until they are durable': durable,
    'the pull': now() - start,
  };
}

/**
 * Tab B makes `n` mutations of 10 keys each; tab A, which has `n` pending
 * mutations of its own, gets to see them.
 */
async function crossTab(
  system: System,
  name: string,
  n: number,
): Promise<Times> {
  const open = () =>
    system === 'replicache' ? replicache(name) : prototype(name);
  const a = await open();
  const b = await open();
  const mutate = async (rep: typeof a, marker?: string) => {
    for (let i = 0; i < n; i++) {
      entries = Object.fromEntries(
        sampleSize(range(1000), 10).map(k => [`key${k}`, value()]),
      );
      if (marker !== undefined && i === n - 1) {
        entries.marker = marker;
      }
      await rep.mutate.putMap(undefined as never);
    }
  };
  await a.query(tx => tx.get('key0'));
  await b.query(tx => tx.get('key0'));
  await mutate(a);
  await sleep(300);
  if ('pendingCount' in a && a.pendingCount !== n) {
    throw new Error(`${a.pendingCount} pending`);
  }

  const marker = crypto.randomUUID();
  const done = seen(a as Rep, 'marker', marker);
  const start = now();
  await mutate(b, marker);
  const mutated = now();
  let persisted = mutated;
  let refreshStart = mutated;
  if (system === 'replicache') {
    // What the persist and refresh schedulers would do, without their delays.
    await (b as ReturnType<typeof replicache>).persist();
    persisted = refreshStart = now();
    await (a as ReturnType<typeof replicache>).refresh();
  }
  await done;
  const end = now();
  return {
    total: end - start,
    mutate: mutated - start,
    persist: persisted - mutated,
    deliver: end - refreshStart,
  };
}

/** A pull of `numKeys` new 1 KB values, until visible and until on disk. */
async function pull(
  system: System,
  name: string,
  numKeys: number,
  arm: () => Promise<void>,
): Promise<Times> {
  const rep =
    system === 'replicache' ? replicache(name, '/pull') : await prototype(name);
  await firstPull(rep);
  await arm();
  const start = now();
  const done = seen(rep as Rep, `key${numKeys - 1}`);
  void rep.pull();
  await done;
  const visible = now();
  if (system === 'replicache') {
    await (rep as ReturnType<typeof replicache>).persist();
  }
  // The prototype's hub writes to IndexedDB before it tells any tab.
  return {visible: visible - start, durable: now() - start};
}

const withStore =
  <A extends unknown[], R>(fn: (system: System, ...args: A) => R) =>
  (system: System, ...args: A): R => {
    proxied = system === 'proxied';
    return fn(system, ...args);
  };

Object.assign(window, {
  bench: {
    seed,
    startup: withStore(startup),
    rebase: withStore(rebase),
    crossTab: withStore(crossTab),
    pull: withStore(pull),
  },
});
