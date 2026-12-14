import {assert} from '../../shared/src/asserts.ts';

/**
 * The current `PROTOCOL_VERSION` of the code.
 *
 * The `PROTOCOL_VERSION` encompasses both the wire-protocol of the `/sync/...`
 * connection between the browser and `zero-cache`, as well as the format of
 * the `AST` objects stored in the CVR. The client's local database has its
 * own version, `STORAGE_VERSION` in zero-client. A bump that changes what the
 * client stores (as version 23 did by adding mutation results) must bump that
 * too.
 *
 * A change in the `AST` schema (e.g. new functionality added) must be
 * accompanied by an increment of the `PROTOCOL_VERSION` and a new major
 * release. The server (`zero-cache`) must be deployed before clients start
 * running the new code.
 */
// History:
// -- Version 5 adds support for `pokeEnd.cookie`. (0.14)
// -- Version 6 makes `pokeStart.cookie` optional. (0.16)
// -- Version 7 introduces the initConnection.clientSchema field. (0.17)
// -- Version 8 drops support for Version 5 (0.18).
// -- Version 11 adds inspect queries. (0.18)
// -- Version 12 adds 'timestamp' and 'date' types to the ClientSchema ValueType. (not shipped, reversed by version 14)
// -- Version 14 removes 'timestamp' and 'date' types from the ClientSchema ValueType. (0.18)
// -- Version 15 adds a `userPushParams` field to `initConnection` (0.19)
// -- Version 16 adds a new error type (alreadyProcessed) to mutation responses (0.19)
// -- Version 17 deprecates `AST` in downstream query puts. It was never used anyway. (0.21)
// -- Version 18 adds `name` and `args` to the `queries-patch` protocol (0.21)
// -- Version 19 adds `activeClients` to the `initConnection` protocol (0.22)
// -- Version 20 changes inspector down message (0.22)
// -- Version 21 removes `AST` in downstream query puts which was deprecated in Version 17, removes support for versions < 18 (0.22)
// -- Version 22 adds an optional 'userQueryParams' field to `initConnection` (0.22)
// -- Version 23 add `mutationResults` to poke (0.22)
// -- Version 24 adds `ackMutationResults` to upstream (0.22).
// -- version 25 modifies `mutationsResults` to include `del` patches (0.22)
// -- version 26 adds inspect/metrics and adds metrics to inspect/query (0.23)
// -- version 27 adds inspect/version (0.23)
// -- version 28 adds more inspect/metrics (0.23)
// -- version 29 adds error responses for custom queries (0.23)
// -- version 30 adds an optional primaryKey to the ClientSchema (0.24)
// -- version 31 adds admin password authentication to inspector RPC calls (0.24)
// -- version 32 adds analyze-query to the inspector RPC calls (0.24)
// -- version 33 adds `flip` to CorrelatedSubquery (0.25)
// -- version 34 moves `flip` from CorrelatedSubquery to CorrelatedSubqueryCondition (0.25)
// -- version 35 adds `readRows`, `readRowCountsByQuery` and `readRowCount` to analyze-query result (0.25)
// -- version 36 changes inspector analyze-query and adds error response to RPC (0.25)
// -- version 37 adds `elapsed` to AnalyzeQueryResult (0.25)
// -- version 38 adds structured push/transform error responses (0.25)
// -- version 39 removes per-transform error types and adds `message` to app error (0.25)
// -- version 40 adds `dbRowScansByQuery` to AnalyzeQueryResult (0.25)
// -- version 41 makes ClientSchema.primaryKey required (0.25)
// -- version 42 adds planner events to AnalyzeQueryResult (0.25)
// -- version 43 renames `plans` to `sqlitePlans`, `plannerEvents` to `joinPlans`, and `plannerDebug` option to `joinPlans` (0.25)
// -- version 44 adds profileID to connection URL (0.25)
// -- version 45 adds userPushHeaders and userQueryHeaders to initConnection (0.25)
// -- version 46 adds scalarSubquery condition type to AST
// -- version 47 adds optional auth token to push body
// -- version 48 adds updateAuth
// -- version 49 adds `scalar` to CorrelatedSubqueryCondition, removes scalarSubquery
// -- version 50 adds OTEL headers to push and query messages
// -- version 51 changes inspector metrics fields
// -- version 52 replaces JSON pokePart messages with binary poke chunks for
//    clients using protocol version 52 or newer. Older clients retain pokePart.
// -- version 53 adds 'filter' node type to AnalyzeQueryResult
// -- version 54 adds `aggregate` {fn,field} (count/sum/avg/min/max) to
//    CorrelatedSubquery and, top-level, to AST
// -- version 55 adds the `json` (JsonPathReference) condition value for JSON path filters
// -- version 56 adds an optional JSON `path` to `aggregate`
// -- version 57 adds `groupBy` to AST (alone, a SELECT DISTINCT of its columns;
//    with an `aggregate`, that aggregate per group) and `distinct` to a
//    `count` aggregate
// -- (no bump) adds an optional `id` to ping and pong, which zero-cache
//    echoes. Clients don't send it yet: matching pongs to pings needs every
//    server a client can reach to echo it. With the next bump, make the `id`
//    mandatory for clients at that version: they always send it and accept
//    only the pong that echoes it. Every zero-cache that accepts protocol 57
//    parses client messages in strip mode, and clients since 0.22 parse server
//    messages in passthrough mode, so both sides ignore it.
export const PROTOCOL_VERSION = 57;

/**
 * The minimum server-supported sync protocol version (i.e. the version
 * declared in the "/sync/v{#}/connect" URL).
 *
 * CloudZero can serve applications running old client releases indefinitely.
 * Consequently, this value must never be increased: `zero-cache` must continue
 * to support every sync protocol from this version through `PROTOCOL_VERSION`.
 * A wire change that an old client cannot ignore must branch on the client's
 * protocol version and retain the old behavior. Keep each compatibility fork
 * isolated at the boundary that owns the changed behavior and test both sides
 * of its version cutoff.
 *
 * Client connections from protocol versions before this historical floor are
 * closed with a `VersionNotSupported` error.
 */
export const MIN_SERVER_SUPPORTED_SYNC_PROTOCOL = 30;

assert(
  MIN_SERVER_SUPPORTED_SYNC_PROTOCOL < PROTOCOL_VERSION,
  'MIN_SERVER_SUPPORTED_SYNC_PROTOCOL must be less than PROTOCOL_VERSION',
);
