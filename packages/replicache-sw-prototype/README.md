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

**Tab** (`src/client.ts`). Reads rows of the snapshot from the hub when a
transaction needs them, by key or by key prefix, and keeps what it has read.
On top is an overlay with the writes of all pending mutations: first those
the hub has ordered, then its own that the hub has not acknowledged. Mutators
and subscriptions run in the tab, as today.

- Local mutation: run it into the overlay, send it to the hub.
- Own mutation acknowledged: nothing to do, it is already where the hub put it.
- Another tab's mutation: run it. If we have unacknowledged ones, it goes
  before them, so rebuild the overlay.
- Pull result: update the rows this tab knows, drop the rest of the patch,
  drop confirmed mutations, rebuild.

Rebuilding the overlay is the rebase. It is the only place that replays
mutations, and replaces both `persist` and `refresh`.

There are no immutable snapshots to read from, so isolation works
differently. Every answer to a read carries the snapshot version it came
from. If that is newer than the version the transaction started on, the
transaction is thrown away and run again once the tab has caught up. Queries
and mutators must already tolerate being re-run.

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
- **B. Gone because storage is flat** (`dag/store-impl`, `dag/gc`, chunks,
  commit chain, `db/rebase`): 1,534 / 2,575. Lazy loading does not bring
  these back: tabs read rows through IndexedDB's own key order instead of
  through B+tree chunks stored in it.
- **C. Shrinks by an amount I did not measure** (`mutation-recovery` for other
  databases, IDB database collection, new-client channel, storage-failure
  handling): 1,308 / 1,785 today. Likewise much of the 2,154-line
  `replicache-impl.ts`, which orchestrates all of the above.
- **Unchanged:** subscriptions, the in-memory B+tree, transactions,
  connection loop, pull/push/patch, kv stores. Indexes are not unchanged, see
  below.

The prototype's core is 1,124 lines (`src/`). That number is not comparable
to the 17,000 of Replicache: see what is missing below. The fair claim is
that groups A and B, about a quarter of the source and a larger share of the
tests, have no counterpart here, and that what replaces them (`#drain`,
`#catchUp`, `Base`, the retry, and the hub's `connect` and `#applyPull`) is
around 350 lines.

## What the tests show

- Optimistic result at once; other tab updates with the server down.
- Tabs that mutate concurrently converge on the hub's order.
- Pending mutations of closed tabs survive a worker restart, are replayed
  under their original client ID, and get pushed.
- Server changes rebase pending mutations.
- Subscriptions fire only for keys they read, and not for confirming pulls.
- A tab reads only the rows it asks for, and a pull updates them without
  reading again.
- A transaction whose reads straddle a pull sees one snapshot, not two.
- A key written but never read still notifies when the server disagrees.
- Ten tabs cause one push and one pull for one mutation.
- Fuzz, 8 seeds x 300 steps of random mutations, tabs opening and closing,
  outages and worker restarts: no mutation lost or applied twice, all tabs,
  their subscriptions' last values and storage equal the server, log empty.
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
| startup, read 100 of 100,000 stored | first | 68 (66–93) | 47 (39–48) |
| startup, read 100 of 100,000 stored | second | 50 (47–58) | 33 (29–35) |
| startup, scan 111 of 100,000 stored | first | 29 (26–33) | 16 (13–16) |
| startup, scan 111 of 100,000 stored | second | 16 (16–18) | 5.0 (4.9–5.8) |
| pull that rebases 1,000 pending mutations | total | 58 (55–62) | 8.3 (7.2–9.1) |
| tab B makes 10 mutations, tab A (10 pending) sees them | total | 132 (103–142) | 3.2 (2.4–4.0) |
| tab B makes 10 mutations, tab A (10 pending) sees them | mutate | 28 (26–35) | 2.3 (2.1–3.5) |
| tab B makes 10 mutations, tab A (10 pending) sees them | persist | 61 (49–66) | 0.0 (0.0–0.0) |
| tab B makes 10 mutations, tab A (10 pending) sees them | deliver | 39 (28–46) | 0.4 (0.3–1.0) |
| tab B makes 100 mutations, tab A (100 pending) sees them | total | 709 (616–899) | 23 (17–26) |
| tab B makes 100 mutations, tab A (100 pending) sees them | mutate | 112 (91–164) | 22 (16–25) |
| tab B makes 100 mutations, tab A (100 pending) sees them | persist | 462 (376–528) | 0.0 (0.0–0.0) |
| tab B makes 100 mutations, tab A (100 pending) sees them | deliver | 149 (119–207) | 0.5 (0.4–0.8) |
| pull 1000 new 1 KB values | visible | 41 (41–48) | 102 (93–124) |
| pull 1000 new 1 KB values | durable | 81 (77–90) | 102 (93–124) |
| pull 10000 new 1 KB values | visible | 287 (282–316) | 1047 (984–1129) |
| pull 10000 new 1 KB values | durable | 527 (509–573) | 1047 (984–1129) |

- **Startup is somewhat faster**, 1.4 to 3 times. An earlier version of this
  prototype sent the whole snapshot to each tab and took 4 seconds here.
  Reading 100 keys is 100 round trips to the worker, which is where most of
  the 47 ms goes; batching would help.
- **Applying a pull is 1.3 to 2 times slower until durable**, and 2.5 to 3.6
  times slower until visible. One IndexedDB row per key costs more than a few
  B+tree chunks, and the whole patch is still cloned to every tab, which then
  drops what it does not know.
- **Cross-tab delivery is 30 to 40 times faster**, because nothing is
  persisted or refreshed. Replicache's `mutate` column is slower mostly
  because it writes a B+tree where the prototype writes a `Map`; that part is
  not the architecture. The `persist` and `deliver` columns are.
- **The rebase is 7 times faster**, for the same `Map` reason. It shows
  replaying into an overlay is not a new cost, nothing more.

The upstream numbers for persist and refresh have no counterpart, and
populate, scan of loaded data, subscriptions and indexes were not measured,
since they run in the tab on a data structure the prototype does not have.

## Costs and open questions

1. **What lazy rows cost.** Scans are known by key prefix only, so
   `scan({start, limit})` would need range bookkeeping. Index scans need the
   hub to maintain the index, which moves indexes into the worker. The tab
   never forgets a row, and forgetting safely needs thought, because "no
   subscription read this" is what lets a tab drop parts of a patch. A
   long-running transaction is re-run if a pull lands under it.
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
   mutations, collection of old databases. Scans walk every row the tab
   knows.
