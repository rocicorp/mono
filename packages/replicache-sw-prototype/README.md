# Shared worker prototype

A from-scratch prototype of Replicache's client with one SharedWorker per
database that owns IndexedDB and the server connection. It answers "how much
simpler does persist/refresh get?", not "is this shippable?".

```
npm install
npm test               # Node: hub and tabs over MessageChannel, incl. fuzz
npm run test:browser   # Chromium: real SharedWorker, IndexedDB, Web Locks
npm run demo           # http://localhost:8787, open in several tabs
```

## Design

```
tab ── MessagePort ──┐
tab ── MessagePort ──┼── hub (SharedWorker) ── IndexedDB
tab ── MessagePort ──┘        └── push / pull ── server
```

**Hub** (`src/hub.ts`). Its whole state is:

- the last server snapshot, as flat key/value rows (in IndexedDB only),
- the cookie and client group ID,
- an ordered log of pending mutations (`{clientID, id, name, args}`).

It never runs a mutator, so it needs no application code. It appends
mutations to the log, pushes the log, pulls, and applies a pull in one
IndexedDB transaction: patch rows, move cookie, delete confirmed log entries.
Every change is broadcast to all tabs in the order it was committed.

**Tab** (`src/client.ts`). Holds the snapshot in memory plus an overlay with
the writes of all pending mutations: first those the hub has ordered, then its
own that the hub has not acknowledged. Mutators and subscriptions run in the
tab, as today, against memory.

- Local mutation: run it into the overlay, send it to the hub.
- Own mutation acknowledged: nothing to do, it is already where the hub put it.
- Another tab's mutation: run it. If we have unacknowledged ones, it goes
  before them, so rebuild the overlay.
- Pull result: patch the snapshot, drop confirmed mutations, rebuild.

Rebuilding the overlay is the rebase. It is the only place that replays
mutations, and replaces both `persist` and `refresh`.

**Web Locks** do two jobs:

- `rep-db:<name>`, held by the worker for life: one owner per database, even
  if two builds start two different worker scripts.
- `rep-tab:<uuid>`, held by each tab: a MessagePort has no close event, so the
  worker requests the same lock and is granted it when the tab is gone.

Client IDs stay per tab and the push/pull wire format is unchanged (protocol
version 1), so `tx.clientID` and existing backends keep working.

## What it replaces

Line counts are from `packages/replicache/src` at `8cdb860`, non-test / test.

| | Today | Here |
|---|---|---|
| Moving data between tab and disk | `persist`, `refresh`, gather visitors, `LazyStore`, persist/refresh schedulers | overlay rebuild |
| Telling other tabs | `on-persist-channel`, then each tab refreshes from IDB | hub forwards the mutation |
| Knowing who is alive | client map, heartbeats, client GC, client group GC, deleted clients | one lock per tab |
| Dead tabs' mutations | mutation recovery | they are in the log, the hub pushes them |
| Concurrent writers to IDB | handled throughout | none: one writer |
| Storage format | content-addressed DAG of B+tree chunks with ref counts and GC | rows and a log |

- **A. Gone with a single owner** (first five rows): 2,921 / 8,827 lines.
- **B. Gone only if storage also becomes flat** (`dag/store-impl`, `dag/gc`,
  chunks, commit chain, `db/rebase`): 1,534 / 2,575.
- **C. Shrinks by an amount I did not measure** (`mutation-recovery` for other
  databases, IDB database collection, new-client channel, storage-failure
  handling): 1,308 / 1,785 today. Likewise much of the 2,154-line
  `replicache-impl.ts`, which orchestrates all of the above.
- **Unchanged:** subscriptions, the in-memory B+tree, transactions, indexes,
  connection loop, pull/push/patch, kv stores. About 9,000 lines.

The prototype's core is 876 lines (`src/`). That number is not comparable to
the 17,000 of Replicache: see what is missing below. The fair claim is that
group A, about 17% of the source and a much larger share of the tests, has no
counterpart here, and that the replacement for it (`#rebuild`, `#receive`,
the hub's `connect` and `#applyPull`) is around 150 lines.

## What the tests show

- Optimistic result at once; other tab updates with the server down.
- Tabs that mutate concurrently converge on the hub's order.
- Pending mutations of closed tabs survive a worker restart, are replayed
  under their original client ID, and get pushed.
- Server changes rebase pending mutations.
- Subscriptions fire only for keys they read, and not for confirming pulls.
- Ten tabs cause one push and one pull for one mutation.
- Fuzz, 8 seeds x 300 steps of random mutations, tabs opening and closing,
  outages and worker restarts: no mutation lost or applied twice, all tabs and
  storage equal the server, log empty.
- Chromium: the same through a real SharedWorker and IndexedDB, plus the lock
  bookkeeping.

Not shown: any browser other than Chromium, and Chrome on Android in particular.

## Measurements

`bench/build.sh && node bench/run.ts` runs the same scenarios against
Replicache, bundled from `../replicache/src` in production mode with the
upstream benchmarks' `ReplicachePerfTest` settings, and against the prototype.
Headless Chromium, one fresh page per sample, a local HTTP server for pulls,
4 cores. One machine, one run of 5 samples: read the ratios, not the digits.

Median ms (min–max), 5 samples

| Scenario | Part | Replicache | Prototype |
|---|---|---|---|
| startup, read 100 of 100,000 stored | first | 74 (56–99) | 4099 (3949–4167) |
| startup, read 100 of 100,000 stored | second | 40 (37–54) | 4140 (3613–4858) |
| startup, scan 111 of 100,000 stored | first | 36 (35–36) | 3905 (3717–5040) |
| startup, scan 111 of 100,000 stored | second | 20 (18–23) | 3603 (3379–4293) |
| pull that rebases 1,000 pending mutations | total | 52 (47–57) | 10 (7.4–12) |
| tab B makes 10 mutations, tab A (10 pending) sees them | total | 150 (148–185) | 3.1 (2.1–3.3) |
| tab B makes 10 mutations, tab A (10 pending) sees them | mutate | 35 (31–59) | 2.6 (1.9–3.1) |
| tab B makes 10 mutations, tab A (10 pending) sees them | persist | 76 (67–110) | 0.0 (0.0–0.0) |
| tab B makes 10 mutations, tab A (10 pending) sees them | deliver | 42 (40–46) | 0.3 (0.2–1.1) |
| tab B makes 100 mutations, tab A (100 pending) sees them | total | 628 (547–843) | 21 (18–28) |
| tab B makes 100 mutations, tab A (100 pending) sees them | mutate | 72 (64–110) | 21 (17–28) |
| tab B makes 100 mutations, tab A (100 pending) sees them | persist | 429 (360–536) | 0.0 (0.0–0.0) |
| tab B makes 100 mutations, tab A (100 pending) sees them | deliver | 123 (114–198) | 0.3 (0.1–0.4) |
| pull 1000 new 1 KB values | visible | 44 (38–47) | 103 (95–108) |
| pull 1000 new 1 KB values | durable | 91 (71–101) | 103 (95–108) |
| pull 10000 new 1 KB values | visible | 283 (281–350) | 961 (877–1089) |
| pull 10000 new 1 KB values | durable | 551 (494–682) | 961 (877–1089) |

- **Startup is 50 to 180 times slower.** The hub reads all 100,000 rows and
  clones them to the tab. A second tab pays the same, since the hub keeps no
  copy in memory. Replicache loads only the chunks it touches. This settles
  cost 1 below: the whole-snapshot-per-tab variant is not usable at this
  size, and lazy loading has to stay.
- **Applying a pull is 1.1 to 1.7 times slower until durable**, and 2 to 3
  times slower until visible. One IndexedDB row per key costs more than a few
  B+tree chunks, and the patch is cloned to every tab.
- **Cross-tab delivery is 30 to 50 times faster**, because nothing is
  persisted or refreshed. Replicache's `mutate` column is slower mostly
  because it writes a B+tree where the prototype writes a `Map`; that part is
  not the architecture. The `persist` and `deliver` columns are.
- **The rebase is 5 times faster**, for the same `Map` reason. It shows
  replaying into an overlay is not a new cost, nothing more.

The upstream numbers for persist and refresh have no counterpart, and
populate, scan, subscriptions and indexes were not measured, since they run
in the tab on a data structure the prototype does not have.

## Costs and open questions

1. **Memory and startup.** Each tab gets the whole snapshot by structured
   clone at connect. Today tabs load B+tree chunks lazily with a bounded
   cache. Keeping lazy loading means tabs fetch chunks from the worker, which
   keeps the chunked format and gives back most of group B.
2. **User closures.** `puller`, `pusher` and `getAuth` are functions in the
   tab. A worker cannot call them. Options: URLs only, RPC to some tab, or the
   app supplies the worker module. Each is an API change.
3. **The fallback decides the outcome.** Where SharedWorker is missing (React
   Native and the sqlite stores, possibly some WebViews) the hub can run in
   process, which is what the Node tests do. That only works where there is
   a single "tab". If any multi-tab environment without SharedWorker must be
   supported, the current design has to stay alongside, and nothing got
   simpler.
4. **Version skew.** Two builds with different worker URLs make two workers.
   Here the second waits on the lock forever. It needs an `onUpdateNeeded`
   equivalent, and a rule for what happens if old tabs never reload.
5. **Zero.** zero-client opens a connection per client with per-client
   queries. One connection in a worker is a protocol redesign, not evaluated.
6. **Deployment.** A separate worker script: bundler support, CSP
   `worker-src`, harder debugging.
7. **Durability window.** A mutation is lost if the tab dies before its
   message reaches the worker. That is shorter than today's persist delay,
   but the worker is also one process whose death stops everything.
8. **Not built:** indexes, scan options, `experimentalWatch`, auth, error
   responses (`ClientStateNotFound`, `VersionNotSupported`), storage failure
   (a failed log append is never acknowledged), recovery of other databases'
   mutations, collection of old databases. Scans are O(n).
