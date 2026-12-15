# The socket link against real zero-cache

`zero-cache.test.ts` runs the scenarios of `../test/zero.test.ts` with the
hub's socket link (`../src/zero-link.ts`) talking to zero-cache from the
published `@rocicorp/zero` package, at the current protocol version, with
Postgres behind it. `app.ts` is the app's side: a schema, and the `/query`
and `/mutate` endpoints zero-cache calls, built with Zero's own server
helpers.

It is not part of `npm test`. To run it:

```sh
cd zero-cache && npm install     # @rocicorp/zero, about 290 MB
# A Postgres 16 with wal_level=logical. ZC_PG defaults to this one.
ZC_PG=postgres://postgres@127.0.0.1:5433 npm test
```

Each run creates its own database and starts its own zero-cache.

`ipv4.mjs` is preloaded into zero-cache because it listens on `::`, which
fails where the kernel has no IPv6.
