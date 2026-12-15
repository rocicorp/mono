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
tab ── MessagePort ──┼── hub (SharedWorker) ── kv Store (IndexedDB, ...)
tab ── MessagePort ──┘
 └── pusher / puller ── server      (the one tab the hub picked)
```

**Hub** (`src/hub.ts`). Its whole state is:

- the last server snapshot (in storage only), as pages of neighboring rows
  plus a directory of page boundaries,
- the cookie and client group ID,
- an ordered log of pending mutations (`{clientID, id, name, args}`).

It never runs a mutator and never calls the server, so it needs no
application code. It appends mutations to the log, decides when to push and
pull, and applies a pull in one storage transaction: rewrite the touched
pages, move cookie, delete confirmed log entries. Every change is broadcast
to all tabs in the order it was committed.

**Storage** (`src/storage.ts`) goes through Replicache's own `Store`
interface, so whatever is passed as `kvStore` today works: the worker uses
Replicache's `IDBStore`, the tests its `MemStore`.

**Network.** `pusher` and `puller` stay functions the app gives to the tab,
as today (`httpPusher` and `httpPuller` are what `pushURL` and `pullURL`
mean). The hub asks the most recently active tab to call them and waits for
the answer. If that tab closes, or does not answer in time because the
browser froze it, the next request goes to another tab. There is no leader
election: the SharedWorker is the one coordinator by construction, and
picking a tab is its decision alone.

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

**Web Locks** do two jobs, in the SharedWorker setup only:

- `rep-db:<name>`, held by the worker for life: one owner per database, even
  if two builds start two different worker scripts.
- `rep-tab:<uuid>`, held by each tab: a MessagePort has no close event, so the
  worker requests the same lock and is granted it when the tab is gone.

**Without a SharedWorker** (`connectLocal` in `src/local.ts`) the same hub
runs in the same JavaScript context as its clients, connected by ports that
are a queue and a microtask: no MessageChannel, no copying, no locks. This
is the setup for React Native, with a sqlite `Store`.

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
| Storage format | content-addressed DAG of B+tree chunks with ref counts and GC | pages overwritten in place, a directory, a log |

- **A. Gone with a single owner** (first five rows): 2,921 / 8,827 lines.
- **B. Gone because nothing on disk is shared or versioned** (`dag/store-impl`,
  `dag/gc`, chunks, commit chain, `db/rebase`): 1,534 / 2,575. In their place
  is a paging layer of about 100 lines (`Storage` in `src/storage.ts`). Rows
  had to be grouped, see Measurements, but with one owner and no old
  versions the groups need no hashes, ref counts or garbage collection.
- **C. Shrinks by an amount I did not measure** (`mutation-recovery` for other
  databases, IDB database collection, new-client channel, storage-failure
  handling): 1,308 / 1,785 today. Likewise much of the 2,154-line
  `replicache-impl.ts`, which orchestrates all of the above.
- **Unchanged:** subscriptions, the in-memory B+tree, transactions,
  connection loop, pull/push/patch, kv stores. Indexes are not unchanged, see
  below.

The prototype's core is 1,384 lines (`src/`). That number is not comparable
to the 17,000 of Replicache: see what is missing below. The fair claim is
that groups A and B, about a quarter of the source and a larger share of the
tests, have no counterpart here, and that what replaces them (`#drain`,
`#catchUp`, `Base`, the retry, `Storage`, and the hub's `connect`,
`#request` and `#applyPull`) is around 500 lines.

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
- Paged storage equals a plain map under random puts, deletes, clears and
  reloads, with pages small enough to split constantly, and leaves no page
  behind that the directory does not name.
- Pushes and pulls run in the tab last used. When it closes mid-request, or
  never answers, another tab finishes the job.
- Two clients share an in-process hub with `MessageChannel`, `SharedWorker`,
  `structuredClone`, IndexedDB, `crypto`, `fetch`, `navigator` and
  `Promise.withResolvers` all removed from the environment.
- Fuzz, 8 seeds x 300 steps of random mutations, tabs opening and closing,
  outages and worker restarts: no mutation lost or applied twice, all tabs,
  their subscriptions' last values and storage equal the server, log empty.
- Chromium: the same through a real SharedWorker and IndexedDB, plus the lock
  bookkeeping.

Not shown: any browser other than Chromium, Chrome on Android in particular,
and anything on an actual React Native runtime or sqlite store.

## Measurements

`bench/build.sh && node bench/run.ts` runs the same scenarios against
Replicache, bundled from `../replicache/src` in production mode with the
upstream benchmarks' `ReplicachePerfTest` settings, and against the prototype.
Headless Chromium, one fresh page per sample, a local HTTP server for pulls,
4 cores. One machine, one run of 5 samples, and Replicache's own numbers
moved by 20% between runs: read the ratios, not the digits.

Median ms (min–max), 5 samples

| Scenario | Part | Replicache | Prototype |
|---|---|---|---|
| startup, read 100 of 100,000 stored | first | 73 (64–96) | 74 (73–96) |
| startup, read 100 of 100,000 stored | second | 54 (46–63) | 48 (38–60) |
| startup, scan 111 of 100,000 stored | first | 34 (32–39) | 18 (15–20) |
| startup, scan 111 of 100,000 stored | second | 20 (16–23) | 3.0 (2.6–4.4) |
| pull that rebases 1,000 pending mutations | total | 50 (45–53) | 13 (11–15) |
| tab B makes 10 mutations, tab A (10 pending) sees them | total | 133 (121–182) | 3.3 (2.4–4.5) |
| tab B makes 10 mutations, tab A (10 pending) sees them | mutate | 32 (26–59) | 2.4 (2.1–3.7) |
| tab B makes 10 mutations, tab A (10 pending) sees them | persist | 66 (58–84) | 0.0 (0.0–0.0) |
| tab B makes 10 mutations, tab A (10 pending) sees them | deliver | 37 (33–44) | 0.8 (0.3–0.9) |
| tab B makes 100 mutations, tab A (100 pending) sees them | total | 681 (665–790) | 22 (18–24) |
| tab B makes 100 mutations, tab A (100 pending) sees them | mutate | 86 (77–107) | 22 (17–23) |
| tab B makes 100 mutations, tab A (100 pending) sees them | persist | 459 (446–551) | 0.0 (0.0–0.0) |
| tab B makes 100 mutations, tab A (100 pending) sees them | deliver | 146 (129–155) | 0.5 (0.3–0.5) |
| pull 1000 new 1 KB values | visible | 45 (40–48) | 57 (53–65) |
| pull 1000 new 1 KB values | durable | 86 (78–95) | 57 (53–65) |
| pull 10000 new 1 KB values | visible | 275 (267–284) | 432 (399–469) |
| pull 10000 new 1 KB values | durable | 529 (503–531) | 432 (399–469) |

- **Startup is level for point reads and faster for scans**, 2 to 7 times.
  A point read costs about 0.5 ms: the round trip to the worker and one
  store read. Replicache also pays one store read per leaf it has not
  loaded, so scattered point reads can match it at best. Page size hardly
  matters (45 to 60 ms per 100 reads with 2 to 32 rows per page).
- **A pull is on disk sooner, 1.2 to 1.5 times, and visible later, 1.3 to
  1.6 times**, because the hub writes before it tells the tabs. The time is
  mostly the store write, and that follows the number of writes, not the
  bytes: 10,000 one-row IndexedDB puts took 670 ms, the same rows in 100 puts
  33 ms. That is why rows are stored in pages. Passing the response from the
  tab to the hub and the patch back to the tabs is a few percent.
- **Cross-tab delivery is 30 to 40 times faster**, because nothing is
  persisted or refreshed. Replicache's `mutate` column is slower mostly
  because it writes a B+tree where the prototype writes a `Map`; that part is
  not the architecture. The `persist` and `deliver` columns are.
- **The rebase is 4 times faster**, for the same `Map` reason. It shows
  replaying into an overlay is not a new cost, nothing more.

Earlier versions, for the record: sending the whole snapshot to each tab
made startup take 4 seconds here, and one IndexedDB row per key made pulls
twice as slow as Replicache.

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
2. **A custom store in a browser with several tabs.** `pusher` and `puller`
   are solved by asking a tab. A custom `kvStore` object also lives in a tab,
   where the worker cannot use it. Either the hub asks a tab for every store
   operation too (an extra hop per read, and a frozen tab stalls everyone),
   or the whole hub runs in a leader tab (election, failover, resending), or
   a custom store has to be a module the worker can import. Not built.
3. **Several tabs without SharedWorker.** `connectLocal` covers one context.
   Tabs in a browser without SharedWorker would each get their own hub on
   the same store, which is wrong. That needs the leader tab from point 2,
   or the current design kept alongside, in which case little got simpler.
   `getAuth` is not built, but would run in the tab next to the puller.
4. **Version skew.** Two builds with different worker URLs make two workers.
   Here the second waits on the lock forever. It needs an `onUpdateNeeded`
   equivalent, and a rule for what happens if old tabs never reload.
5. **Zero.** zero-client opens a connection per client with per-client
   queries. One connection in a worker is a protocol redesign, not evaluated.
6. **Deployment.** A separate worker script: bundler support, CSP
   `worker-src`, harder debugging.
7. **The tab that talks to the server** is on the main thread and can be
   throttled in the background. The hub prefers the tab last used and moves
   on after a timeout, 30 seconds by default. I did not measure how browsers
   treat a background tab holding a Web Lock.
8. **Durability window.** A mutation is lost if the tab dies before its
   message reaches the worker. That is shorter than today's persist delay,
   but the worker is also one process whose death stops everything.
9. **Not built:** indexes, scan options, `experimentalWatch`, auth, error
   responses (`ClientStateNotFound`, `VersionNotSupported`), storage failure
   (a failed log append is never acknowledged), recovery of other databases'
   mutations, collection of old databases. Scans walk every row the tab
   knows.
