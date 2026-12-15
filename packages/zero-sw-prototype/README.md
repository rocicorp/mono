# Zero on a shared worker: prototype

One hub per database owns storage, the order of mutations and the single
WebSocket to zero-cache. It runs in a SharedWorker, or in-process where
there are no workers. Tabs run ZQL and custom mutators over rows they get
from the hub, and hold them in ZQL `MemorySource`s and nowhere else.
Replicache is not involved, apart from the key-value `Store` interface that
Zero's `kvStore` option takes.

It answers "what does Zero's client look like without persist and refresh?",
not "is this shippable?". The design, what was tested, the costs and what is
not built are in the design doc:
https://claude.ai/artifact/A9LigT38PKopySsUAHa43U

It is a fork of `arv/replicache-shared-worker-prototype`, which asks the
same question for Replicache and has the benchmarks against it.

```
npm install            # also links node_modules for the sibling packages
npm test               # Node: tabs, hub and link, with a mock Zero server
npm run test:browser   # Chromium: real SharedWorker, IndexedDB, Web Locks
npm run check          # tsc
```

`npm install` here is for a checkout where the monorepo's own `pnpm install`
was not run. Its postinstall puts a `node_modules` link in `packages/`, so
that the sources this imports from `../zql`, `../zero-schema`,
`../zero-protocol`, `../shared` and `../replicache/src/kv` find their
dependencies.

`zero-cache/` runs the same scenarios against the real zero-cache with
Postgres. See its README.

## Where things are

| File | What |
|---|---|
| `src/hub.ts` | The hub: log of mutations, applying pokes, telling tabs. |
| `src/zero-link.ts` | The hub's WebSocket to zero-cache. |
| `src/storage.ts` | The snapshot in pages, the cookie and the log, on a kv `Store`. |
| `src/tab.ts` | A tab: views, mutators, rebase. |
| `src/sources.ts` | Forkable `MemorySource`s per table, and running a mutator on a fork. |
| `src/protocol.ts` | The messages between tab and hub. |
| `src/browser.ts`, `src/worker.ts` | The SharedWorker setup. |
| `src/local.ts` | The in-process setup, for React Native. |
| `test/app.ts` | The app all tests use: schema, mutators, named queries. |
| `test/mock-zero.ts` | Stands in for zero-cache and the app's server. |
