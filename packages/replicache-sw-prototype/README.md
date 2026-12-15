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

Not shown: any performance claim, any browser other than Chromium, and Chrome
on Android in particular.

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
