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
tab ── MessagePort ──┼── hub (SharedWorker) ── kv Store (IndexedDB, memory, a module)
tab ── MessagePort ──┘
 ├── pusher / puller ── server      (the one tab the hub picked)
 └── kv Store, if it is an object the app gave the tabs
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
interface. Where the store is depends on what `kvStore` is:

| `kvStore` | Where the store is |
|---|---|
| `'idb'` (default), `'mem'` | In the worker: Replicache's `IDBStore` or `MemStore`. |
| a `URL` (new) | In the worker, which imports the module and calls its `create(name)`. |
| `{create}` (what is passed today) | In the tabs. The hub uses a `ProxyStore` (`src/proxy-store.ts`), which sends each transaction as a whole to one tab, and that tab runs it on the real store. |

The hub picks the tab for a proxied store the same way as for the network
(`src/tabs.ts`, below), and fails over the same way. Failing over a write
means sending it again to another tab while the first may still apply it
later, after newer writes. So every write carries a sequence number, the tab
stores the highest one applied in the same transaction (under the key
`fence`), and refuses anything not newer. Gets issued in the same turn of
the event loop travel as one request.

In one context (`connectLocal`, React Native) there is no worker and the hub
uses the store object directly.

**Network.** With `pushURL` and `pullURL` the hub calls the server itself,
from the worker, and no tab is involved. `pusher` and `puller` functions
stay with the tab the app gave them to, as today, and only then does the hub
ask the most recently active tab to call them and wait for the answer. If that tab closes, or does not answer in time because the
browser froze it, the next request goes to another tab. There is no leader
election: the SharedWorker is the one coordinator by construction, and
picking a tab is its decision alone.

**A socket instead** (`src/zero-link.ts`). Pushing and pulling is one way to
keep the hub and the server up to date; the hub only knows a `Link`. The
other one built is Zero's way: one WebSocket for the client group, held by
the hub. The hub is one more client to the server, with an ID of its own. It
asks for the union of the queries the tabs want (`rep.desire(query)`), sends
the mutations of all tabs, each under the ID of the tab that made it, and
applies each poke once for all of them. After a reconnect it sends what is
pending again. It tells the server about tabs that are gone once nothing of
theirs is pending. Message shapes are zero-protocol's own types.

**Tab** (`src/client.ts`). Reads rows of the snapshot from the hub when a
transaction needs them, by key or by key prefix, and keeps what it has read.
On top is an overlay with the writes of all pending mutations: first those
the hub has ordered, then its own that the hub has not acknowledged. Mutators
and subscriptions run in the tab, as today.

Rows are forgotten again, least recently read first, once they exceed
`cacheLimit` bytes (100 MB by default, the limit of Replicache's memory
cache). A forgotten row is as if never read: the next read asks the hub, and
a change to it is dropped. That is safe for everything but subscriptions,
which must hear of changes, so the rows and scans that live subscriptions
read are exempt and do not count as forgettable. The hub keeps no rows in
memory, only the directory of pages and the pending mutations.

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
is the setup for React Native, with a sqlite `Store`. The hub is next to the
app's functions there, so it calls `pusher` and `puller` itself, or with
`zero` holds the WebSocket.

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

The prototype's core is 2433 lines (`src/`). That number is not comparable
to the 17,000 of Replicache: see what is missing below. The fair claim is
that groups A and B, about a quarter of the source and a larger share of the
tests, have no counterpart here, and that what replaces them (`#drain`,
`#catchUp`, `Base`, the retry, `Storage`, `Tabs`, and the hub's `connect`
and `#applyPull`) is around 500 lines. Keeping `kvStore` objects working
added about 270 of them (`ProxyStore`, the tab's side of it, the
options), and brings back a piece of what group A removed: something in a
tab that other tabs depend on, with failover.

## What the tests show

- Optimistic result at once; other tab updates with the server down.
- Tabs that mutate concurrently converge on the hub's order.
- Pending mutations of closed tabs survive a worker restart, are replayed
  under their original client ID, and get pushed.
- Server changes rebase pending mutations.
- Subscriptions fire only for keys they read, and not for confirming pulls.
- A tab reads only the rows it asks for, and a pull updates them without
  reading again.
- With a memory limit, a tab that reads 500 rows never holds more than the
  limit, reads forgotten rows again from the hub, and sees server changes to
  them. With a limit of zero, subscriptions still get changed and new rows
  of what they read without asking the hub. Four injected bugs (nothing
  exempt, a subscribed scan no longer complete after its surroundings are
  forgotten, a scan still counted complete after losing a row, no forgetting)
  each fail these tests. Half the fuzz seeds run with a 50-byte limit, but
  the fuzz did not catch the first of those bugs: its changes all come from
  local mutations, which notify by another route.
- A transaction whose reads straddle a pull sees one snapshot, not two.
- A key written but never read still notifies when the server disagrees.
- Paged storage equals a plain map under random puts, deletes, clears and
  reloads, with pages small enough to split constantly, and leaves no page
  behind that the directory does not name.
- Given `pusher` and `puller` functions, pushes and pulls run in the tab last
  used. When it closes mid-request, or never answers, another tab finishes
  the job. Given the means itself, the hub asks no tab, and a tab that never
  answers does not matter. In Chromium the `Referer` of every request shows
  which made it: the worker script with URLs, the page with functions.
- Every scenario above and the fuzz run twice: with the store next to the
  hub, and with the hub reaching a store in the tabs through `ProxyStore`.
- With the store in the tabs: the tab holding the write closes mid-write and
  another finishes it; a tab that applies a write late, after the hub gave
  up on it and moved on, is refused. Removing the sequence check makes that
  test fail, as does removing the retry on another tab.
- Two clients share an in-process hub with `MessageChannel`, `SharedWorker`,
  `structuredClone`, IndexedDB, `crypto`, `fetch`, `navigator` and
  `Promise.withResolvers` all removed from the environment.
  The same setup syncs two clients over one WebSocket to the mock Zero
  server, with `WebSocket` the only global it needs.
- With the socket link against real zero-cache and Postgres
  (`zero-cache/`, not part of `npm test`): the same six scenarios and 3 fuzz
  seeds pass. What it took: the `Sec-WebSocket-Protocol` header and `ts`
  parameter zero-cache requires, the client schema, binary poke chunks,
  pings, treating a socket error as a close, and a TTL of zero on queries,
  without which rows of a query nobody wants stay five minutes.
- With the socket link against a mock Zero server (`demo/zero-backend.ts`):
  two tabs make one connection; the server sees one client wanting the union
  of their queries; rows nobody asked for do not arrive, and rows only a
  closed tab wanted are removed; mutations arrive under each tab's own ID;
  a dropped socket loses and doubles nothing; a new hub pushes what closed
  tabs left behind and then reports them gone. 6 fuzz seeds with drops and
  hub restarts. Three injected bugs each fail these tests. In Chromium, two
  tabs share one real WebSocket held by the worker, it outlives the tab that
  started the worker, and mutations made while the server is away survive
  every tab closing.
- Fuzz, 8 seeds x 300 steps of random mutations, tabs opening and closing,
  outages and worker restarts: no mutation lost or applied twice, all tabs,
  their subscriptions' last values and storage equal the server, log empty.
- Chromium: the same through a real SharedWorker and IndexedDB, plus the lock
  bookkeeping. Then each kind of store: an object in the tabs (data ends up
  in the tabs' database and survives the tab that was serving it closing, and
  every tab closing with mutations pending), a module loaded by URL in the
  worker, and `'mem'` (shared by the tabs, gone with the worker).

Not shown: any browser other than Chromium, Chrome on Android in particular,
and anything on an actual React Native runtime or sqlite store.

## Measurements

`bench/build.sh && node bench/run.ts` runs the same scenarios against
Replicache, bundled from `../replicache/src` in production mode with the
upstream benchmarks' `ReplicachePerfTest` settings, and against the prototype
with its store in the worker and with the same IndexedDB store in the tab.
Headless Chromium, one fresh page per sample, a local HTTP server for pulls,
4 cores. One machine, one run of 5 samples, and Replicache's own numbers
moved by 20% between runs: read the ratios, not the digits.

Median ms (min–max), 5 samples

| Scenario | Part | Replicache | Prototype | Prototype, store in tab |
|---|---|---|---|---|
| startup, read 100 of 100,000 stored | first | 58 (51–71) | 60 (56–65) | 80 (69–83) |
| startup, read 100 of 100,000 stored | second | 43 (35–48) | 35 (34–59) | 53 (48–62) |
| startup, scan 111 of 100,000 stored | first | 28 (27–36) | 14 (13–17) | 22 (20–27) |
| startup, scan 111 of 100,000 stored | second | 17 (17–19) | 2.5 (2.2–3.2) | 4.5 (3.9–5.8) |
| pull that rebases 1,000 pending mutations | the 1,001 mutations | 150 (137–213) | 35 (33–41) | 48 (37–55) |
| pull that rebases 1,000 pending mutations | until they are durable | 670 (593–770) | 438 (408–531) | 874 (767–925) |
| pull that rebases 1,000 pending mutations | the pull | 55 (52–58) | 13 (9.2–15) | 13 (11–16) |
| tab B makes 10 mutations, tab A (10 pending) sees them | total | 128 (121–153) | 3.3 (2.4–4.2) | 5.1 (4.4–5.7) |
| tab B makes 10 mutations, tab A (10 pending) sees them | mutate | 35 (25–36) | 2.5 (2.0–3.6) | 2.7 (2.3–3.2) |
| tab B makes 10 mutations, tab A (10 pending) sees them | persist | 63 (57–77) | 0.0 (0.0–0.0) | 0.0 (0.0–0.0) |
| tab B makes 10 mutations, tab A (10 pending) sees them | deliver | 39 (34–44) | 0.6 (0.4–1.4) | 2.4 (2.1–3.1) |
| tab B makes 100 mutations, tab A (100 pending) sees them | total | 772 (711–815) | 20 (15–24) | 20 (18–27) |
| tab B makes 100 mutations, tab A (100 pending) sees them | mutate | 87 (77–106) | 19 (15–23) | 17 (16–24) |
| tab B makes 100 mutations, tab A (100 pending) sees them | persist | 516 (502–564) | 0.0 (0.0–0.0) | 0.0 (0.0–0.0) |
| tab B makes 100 mutations, tab A (100 pending) sees them | deliver | 152 (133–159) | 0.5 (0.4–0.6) | 2.4 (2.2–3.2) |
| pull 1000 new 1 KB values | visible | 44 (39–48) | 62 (54–64) | 68 (61–70) |
| pull 1000 new 1 KB values | durable | 83 (78–95) | 62 (54–64) | 68 (61–70) |
| pull 10000 new 1 KB values | visible | 289 (256–312) | 429 (403–474) | 473 (462–518) |
| pull 10000 new 1 KB values | durable | 558 (550–609) | 429 (403–474) | 473 (462–518) |

- **Startup is level for point reads and faster for scans**, 2 to 7 times.
  A point read costs about 0.5 ms: the round trip to the worker and one
  store read. Replicache also pays one store read per leaf it has not
  loaded, so scattered point reads can match it at best. Page size hardly
  matters (45 to 60 ms per 100 reads with 2 to 32 rows per page).
- **A pull is on disk sooner, 1.3 times, and visible later, 1.4 to 1.5
  times**, because the hub writes before it tells the tabs. The time is
  mostly the store write, and that follows the number of writes, not the
  bytes: 10,000 one-row IndexedDB puts took 670 ms, the same rows in 100 puts
  33 ms. That is why rows are stored in pages. Passing the response from the
  tab to the hub and the patch back to the tabs is a few percent.
- **Cross-tab delivery is about 40 times faster**, because nothing is
  persisted or refreshed. Replicache's `mutate` column is slower mostly
  because it writes a B+tree where the prototype writes a `Map`; that part is
  not the architecture. The `persist` and `deliver` columns are.
- **The rebase is 4 times faster**, for the same `Map` reason. It shows
  replaying into an overlay is not a new cost, nothing more.
- **A store in the tab costs a hop per transaction.** Point-read startup is
  20 ms per 100 reads slower, which makes it 1.2 to 1.4 times slower than
  Replicache. 1,001 mutations made one after the other are all durable after
  874 ms, against 438 ms with the store in the worker and 670 ms for
  Replicache including its persist. Since the hub tells other tabs only once
  a mutation is durable, cross-tab delivery waits for that too (2.4 ms
  against 0.5 ms). Pulls are within 10%, being one
  transaction. All of it with an idle main thread, which is the best case:
  the store now competes with the app for the tab's thread.

The table is from before the worker made the requests itself. A run after
that change was noisier (Replicache's own numbers were 15 to 25% higher) and
showed the same ratios: a 10,000-row pull visible after 465 ms against 332.
Relative URLs are resolved against the page before they are sent to the
worker. Whether cookies and other credentials reach a server the same way
from a SharedWorker as from a page was not tested, and `auth` and `getAuth`
are not built.

Earlier versions, for the record: sending the whole snapshot to each tab
made startup take 4 seconds here, and one IndexedDB row per key made pulls
twice as slow as Replicache.

The upstream numbers for persist and refresh have no counterpart, and
populate, scan of loaded data, subscriptions and indexes were not measured,
since they run in the tab on a data structure the prototype does not have.

## Costs and open questions

1. **What lazy rows cost.** Scans are known by key prefix only, so
   `scan({start, limit})` would need range bookkeeping. Index scans need the
   hub to maintain the index, which moves indexes into the worker. A
   long-running transaction is re-run if a pull lands under it. What
   subscriptions read is never forgotten (see Tab), so a subscription that
   scans everything keeps everything in memory, as it does today. The limit
   counts bytes of values with Replicache's `getSizeOfValue`, not real heap,
   and I did not measure memory on Hermes.
2. **A store object in the tabs** works, at a price beyond the hop measured
   above. If the tab being asked is frozen, every tab's reads and writes
   stall until the timeout (30 seconds by default; a new or mutating tab
   becomes the one asked, a tab that only reads does not). The store gets a
   reserved key, `fence`. Each tab opens the store, as today. If the last
   tab closes with a write in flight, that mutation is lost; whether a
   worker's own in-flight write survives the same moment was not measured
   either. A store module by URL avoids all of this but has to be built as its
   own entry point that the worker can import, and its URL is part of the
   worker's identity, so see point 4. `'mem'` changes meaning: one store for
   all tabs for as long as any is open, not one per tab.
3. **Several tabs without SharedWorker.** `connectLocal` covers one context.
   Tabs in a browser without SharedWorker would each get their own hub on
   the same store, which is wrong. That needs a hub in a leader tab (election, failover, resending),
   or the current design kept alongside, in which case little got simpler.
   `getAuth` is not built, but would run in the tab next to the puller.
4. **Version skew.** Two builds with different worker URLs make two workers.
   Here the second waits on the lock forever. It needs an `onUpdateNeeded`
   equivalent, and a rule for what happens if old tabs never reload.
5. **Zero.** The socket link runs against real zero-cache (see
   `zero-cache/`), at the current protocol version. zero-cache accepts
   mutations under client IDs that never connected and confirms them. Not
   built: auth, mutation results (zero-cache sends them; the link drops
   them and never acknowledges them), row keys for compound primary keys
   as zero-client hashes them, client-to-server name mapping, and
   everything on the tab's side of Zero, where queries run over rows held
   in memory in full, so neither lazy rows nor forgetting apply there.
6. **Deployment.** A separate worker script: CSP `worker-src`, harder
   debugging, and bundlers. With Vite (`vite/`): the package builds the way
   Zero's does once the worker's file name is rewritten, and an app built
   with Vite picks the worker up from `node_modules`. A store module loaded
   by URL does not survive `vite build`; an app that brings a store writes
   its own worker script instead (`runWorker`, `createWorker`).
7. **The tab that talks to the server**, when `pusher` or `puller` are
   functions, is on the main thread and can be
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
