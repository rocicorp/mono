/**
 * These types represent the _compiled_ config whereas `define-config` types represent the _source_ config.
 */

import {createHash, timingSafeEqual} from 'node:crypto';
import type {LogContext} from '@rocicorp/logger';
import {logOptions} from '../../../otel/src/log-options.ts';
import {
  flagToEnv,
  parseOptions,
  type Config,
  type ParseOptions,
} from '../../../shared/src/options.ts';
import * as v from '../../../shared/src/valita.ts';
// @circular-dep-ignore - importing package.json for version info only
import packageJson from '../../../zero/package.json' with {type: 'json'};
import {runtimeDebugFlags} from '../../../zql/src/builder/debug-delegate.ts';
import {configureDbTls} from '../db/tls/settings.ts';
import {singleProcessMode} from '../types/processes.ts';
import {
  ALLOWED_APP_ID_CHARACTERS,
  INVALID_APP_ID_MESSAGE,
} from '../types/shards.ts';
import {DEFAULT_PREFERRED_PREFIXES} from './network.ts';
import {
  assertNormalized,
  isDevelopmentMode,
  type NormalizedZeroConfig,
} from './normalize.ts';
export type {LogConfig} from '../../../otel/src/log-options.ts';

export const ZERO_ENV_VAR_PREFIX = 'ZERO_';
const COOKIE_NAME = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const COOKIE_PATH = /^[\x20-\x3A\x3C-\x7E]+$/;
const COOKIE_DOMAIN = /^\.?[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?$/;

export const appOptions = {
  id: {
    type: v
      .string()
      .optional(() => 'zero')
      .assert(id => ALLOWED_APP_ID_CHARACTERS.test(id), INVALID_APP_ID_MESSAGE),
    desc: [
      'Unique identifier for the app.',
      '',
      'Multiple zero-cache apps can run on a single upstream database, each of which',
      'is isolated from the others, with its own permissions, sharding (future feature),',
      'and change/cvr databases.',
      '',
      'The metadata of an app is stored in an upstream schema with the same name,',
      'e.g. "zero", and the metadata for each app shard, e.g. client and mutation',
      'ids, is stored in the "\\{app-id\\}_\\{#\\}" schema. (Currently there is only a single',
      '"0" shard, but this will change with sharding).',
      '',
      'The CVR and Change data are managed in schemas named "\\{app-id\\}_\\{shard-num\\}/cvr"',
      'and "\\{app-id\\}_\\{shard-num\\}/cdc", respectively, allowing multiple apps and shards',
      'to share the same database instance (e.g. a Postgres "cluster") for CVR and Change management.',
      '',
      'Due to constraints on replication slot names, an App ID may only consist of',
      'lower-case letters, numbers, and the underscore character.',
      '',
      'Note that this option is used by both {bold zero-cache} and {bold zero-deploy-permissions}.',
    ],
  },

  publications: {
    type: v.array(v.string()).optional(() => []),
    desc: [
      `Postgres {bold PUBLICATION}s that define the tables and columns to`,
      `replicate. Publication names may not begin with an underscore,`,
      `as zero reserves that prefix for internal use.`,
      ``,
      `If unspecified, zero-cache will create and use an internal publication that`,
      `publishes all tables in the {bold public} schema, i.e.:`,
      ``,
      `CREATE PUBLICATION _\\{app-id\\}_public_0 FOR TABLES IN SCHEMA public;`,
      ``,
      `Note that changing the set of publications will result in resyncing the replica,`,
      `which may involve downtime (replication lag) while the new replica is initializing.`,
      `To change the set of publications without disrupting an existing app, a new app`,
      `should be created.`,
    ],
  },
};

export const shardOptions = {
  id: {
    type: v
      .string()
      .assert(() => {
        throw new Error(
          `ZERO_SHARD_ID is no longer an option. Please use ZERO_APP_ID instead.`,
          // TODO: Link to release / migration notes?
        );
      })
      .optional(),
    hidden: true,
  },

  num: {
    type: v.number().optional(() => 0),
    desc: [
      `The shard number (from 0 to NUM_SHARDS) of the App. zero will eventually`,
      `support data sharding as a first-class primitive; until then, deploying`,
      `multiple shard-nums creates functionally identical shards. Until sharding is`,
      `actually meaningful, this flag is hidden but available for testing.`,
    ],
    hidden: true,
  },
};

const replicaOptions = {
  file: {
    type: v.string().optional(() => 'zero.db'),
    desc: [
      `File path to the SQLite replica that zero-cache maintains.`,
      `This can be lost, but if it is, zero-cache will have to re-replicate next`,
      `time it starts up.`,
    ],
  },

  vacuumIntervalHours: {
    type: v.number().optional(),
    desc: [
      `Performs a VACUUM at server startup if the specified number of hours has elapsed`,
      `since the last VACUUM (or initial-sync). The VACUUM operation is heavyweight`,
      `and requires double the size of the db in disk space. If unspecified, VACUUM`,
      `operations are not performed.`,
    ],
  },
};

export type ReplicaOptions = Config<typeof replicaOptions>;

const perUserMutationLimit = {
  max: {
    type: v.number().optional(),
    desc: [
      `The maximum mutations per user within the specified {bold windowMs}.`,
      `If unset, no rate limiting is enforced.`,
    ],
  },
  windowMs: {
    type: v.number().optional(() => 60_000),
    desc: [
      `The sliding window over which the {bold perUserMutationLimitMax} is enforced.`,
    ],
  },
};

const authOptions = {
  jwk: {
    type: v.string().optional(),
    desc: [
      `A public key in JWK format used to verify JWTs. Only one of {bold jwk}, {bold jwksUrl} and {bold secret} may be set.`,
    ],
    deprecated: [
      `Use cookie-based authentication or an auth token instead - see https://zero.rocicorp.dev/docs/auth.`,
    ],
  },
  jwksUrl: {
    type: v.string().optional(),
    desc: [
      `A URL that returns a JWK set used to verify JWTs. Only one of {bold jwk}, {bold jwksUrl} and {bold secret} may be set.`,
    ],
    deprecated: [
      `Use cookie-based authentication or an auth token instead - see https://zero.rocicorp.dev/docs/auth.`,
    ],
  },
  secret: {
    type: v.string().optional(),
    desc: [
      `A symmetric key used to verify JWTs. Only one of {bold jwk}, {bold jwksUrl} and {bold secret} may be set.`,
    ],
    deprecated: [
      `Use cookie-based authentication or an auth token instead - see https://zero.rocicorp.dev/docs/auth.`,
    ],
  },
  issuer: {
    type: v.string().optional(),
    desc: [
      `Expected issuer ({bold iss} claim) for JWT validation.`,
      `If set, tokens with a different or missing issuer will be rejected.`,
    ],
    deprecated: [
      `Use cookie-based authentication or an auth token instead - see https://zero.rocicorp.dev/docs/auth.`,
    ],
  },
  audience: {
    type: v.string().optional(),
    desc: [
      `Expected audience ({bold aud} claim) for JWT validation.`,
      `If set, tokens with a different or missing audience will be rejected.`,
    ],
    deprecated: [
      `Use cookie-based authentication or an auth token instead - see https://zero.rocicorp.dev/docs/auth.`,
    ],
  },
  revalidateIntervalSeconds: {
    type: v.number().optional(() => 300),
    desc: [
      `The interval in seconds between periodic /query auth revalidation for validated connections.`,
      `If unset, periodic auth revalidation is disabled.`,
    ],
  },
  retransformIntervalSeconds: {
    type: v.number().optional(() => 300),
    desc: [
      `The interval in seconds between periodic shared /query retransform work for a client group.`,
      `If unset, periodic shared retransform is disabled.`,
    ],
  },
  requireServerUserID: {
    type: v.boolean().optional(() => false),
    desc: [
      `Refuse a connection that claims a userID when the API server's answer to`,
      `/query or /mutate does not include a userID, unless a legacy JWT verified`,
      `it. Without this, zero-cache trusts the userID the client claims and logs`,
      `a warning. Turn it on once your API server returns the userID ({bold null}`,
      `for logged-out callers).`,
    ],
  },
};

const makeDeprecationMessage = (flag: string) =>
  `Use {bold ${flagToEnv(ZERO_ENV_VAR_PREFIX, flag)}} (or {bold --${flag}}) instead.`;

const makeMutatorQueryOptions = (
  replacement: 'mutate' | 'query' | undefined,
  suffix: string,
) => ({
  url: {
    type: v.array(v.string()).optional(), // optional until we remove CRUD mutations
    desc: [
      `The URL of the API server to which zero-cache will ${suffix}.`,
      ``,
      `{bold IMPORTANT:} URLs are matched using {bold URLPattern}, a standard Web API.`,
      ``,
      `{bold Pattern Syntax:}`,
      `  URLPattern uses a simple and intuitive syntax similar to Express routes.`,
      `  Wildcards and named parameters make it easy to match multiple URLs.`,
      ``,
      `{bold Basic Examples:}`,
      `  Exact URL match:`,
      `    "https://api.example.com/mutate"`,
      `  `,
      `  Any subdomain using wildcard:`,
      `    "https://*.example.com/mutate"`,
      `  `,
      `  Multiple subdomain levels:`,
      `    "https://*.*.example.com/mutate"`,
      `  `,
      `  Any path under a domain:`,
      `    "https://api.example.com/*"`,
      `  `,
      `  Named path parameters:`,
      `    "https://api.example.com/:version/mutate"`,
      `    ↳ Matches "https://api.example.com/v1/mutate", "https://api.example.com/v2/mutate", etc.`,
      ``,
      `{bold Advanced Patterns:}`,
      `  Optional path segments:`,
      `    "https://api.example.com/:path?"`,
      `  `,
      `  Regex in segments (for specific patterns):`,
      `    "https://api.example.com/:version(v\\\\d+)/mutate"`,
      `    ↳ Matches only "v" followed by digits`,
      ``,
      `{bold Multiple patterns:}`,
      `  ["https://api1.example.com/mutate", "https://api2.example.com/mutate"]`,
      ``,
      `{bold Note:} Query parameters and URL fragments (#) are automatically ignored during matching.`,
      ``,
      `For full URLPattern syntax, see: https://developer.mozilla.org/en-US/docs/Web/API/URLPattern`,
    ],
    ...(replacement
      ? {deprecated: [makeDeprecationMessage(`${replacement}-url`)]}
      : {}),
  },
  apiKey: {
    type: v.string().optional(),
    desc: [
      `An optional secret used to authorize zero-cache to call the API server handling writes.`,
    ],
    ...(replacement
      ? {deprecated: [makeDeprecationMessage(`${replacement}-api-key`)]}
      : {}),
  },
  forwardCookies: {
    type: v.boolean().optional(() => false),
    desc: [
      `If true, zero-cache will forward cookies from the request.`,
      `This is useful for passing authentication cookies to the API server.`,
      `If false, cookies are not forwarded.`,
    ],
    ...(replacement
      ? {deprecated: [makeDeprecationMessage(`${replacement}-forward-cookies`)]}
      : {}),
  },
  allowedClientHeaders: {
    type: v.array(v.string()).optional(),
    desc: [
      `A list of header names that clients are allowed to set via custom headers.`,
      `If specified, only headers in this list will be forwarded to the ${suffix === 'push mutations' ? 'push' : 'query'} URL.`,
      `Header names are case-insensitive.`,
      `If not specified, no client-provided headers are forwarded.`,
      `Example: ZERO_${replacement ? replacement.toUpperCase() : suffix === 'push mutations' ? 'MUTATE' : 'QUERY'}_ALLOWED_CLIENT_HEADERS=x-request-id,x-correlation-id`,
    ],
    ...(replacement
      ? {
          deprecated: [
            makeDeprecationMessage(`${replacement}-allowed-client-headers`),
          ],
        }
      : {}),
  },
  allowedRequestHeaders: {
    type: v.array(v.string()).optional(),
    desc: [
      `A list of header names to forward from the incoming HTTP request to the ${suffix === 'push mutations' ? 'push' : 'query'} URL.`,
      `Unlike {bold allowed-client-headers} (which forwards headers set by the client), these are taken`,
      `from the HTTP request that established the connection (e.g. headers injected by a proxy or load balancer).`,
      `If a listed header is present on the request, its value is forwarded upstream under the same header name.`,
      `Header names are case-insensitive.`,
      `If not specified, no request headers are forwarded.`,
      `Example: ZERO_${replacement ? replacement.toUpperCase() : suffix === 'push mutations' ? 'MUTATE' : 'QUERY'}_ALLOWED_REQUEST_HEADERS=x-forwarded-for,cf-ray`,
    ],
    ...(replacement
      ? {
          deprecated: [
            makeDeprecationMessage(`${replacement}-allowed-request-headers`),
          ],
        }
      : {}),
  },
});

const mutateOptions = makeMutatorQueryOptions(undefined, 'push mutations');
const pushOptions = makeMutatorQueryOptions('mutate', 'push mutations');
const queryOptions = makeMutatorQueryOptions(undefined, 'send synced queries');
const getQueriesOptions = makeMutatorQueryOptions(
  'query',
  'send synced queries',
);

export type AuthConfig = Config<typeof authOptions>;

/** @deprecated used only by legacy JWT verification helpers */
export type LegacyJWTAuthConfig = Pick<
  AuthConfig,
  'jwk' | 'jwksUrl' | 'secret' | 'issuer' | 'audience'
>;

// Note: --help will list flags in the order in which they are defined here,
// so order the fields such that the important (e.g. required) ones are first.
// (Exported for testing)
export const zeroOptions = {
  upstream: {
    db: {
      type: v.string(),
      desc: [
        `The "upstream" authoritative postgres database.`,
        `In the future we will support other types of upstream besides PG.`,
      ],
    },

    type: {
      type: v.literalUnion('pg', 'custom').optional(() => 'pg'),
      desc: [
        `The meaning of the {bold upstream-db} depends on the upstream type:`,
        `* {bold pg}: The connection database string, e.g. "postgres://..."`,
        `* {bold custom}: The base URI of the change source "endpoint, e.g.`,
        `          "https://my-change-source.dev/changes/v0/stream?apiKey=..."`,
      ],
      hidden: true, // TODO: Unhide when ready to officially support.
    },

    maxConns: {
      type: v.number().optional(() => 20),
      desc: [
        `The maximum number of connections to open to the upstream database`,
        `for committing mutations. This is divided evenly amongst sync workers.`,
        `In addition to this number, zero-cache uses one connection for the`,
        `replication stream.`,
        ``,
        `Note that this number must allow for at least one connection per`,
        `sync worker, or zero-cache will fail to start. See {bold num-sync-workers}`,
      ],
    },

    maxConnsPerWorker: {
      type: v.number().optional(),
      hidden: true, // Passed from main thread to sync workers
    },

    tlsCa: {
      type: v.string().optional(),
      desc: [
        `CA certificates to trust for the upstream database, as the path to a PEM file or as`,
        `the PEM itself, in addition to Node's default CAs and the CAs of the hosted`,
        `providers that zero-cache knows. Set it to the root CA of a database whose`,
        `certificate is issued by a private CA (e.g. Crunchy Bridge, Cloud SQL or a`,
        `self-hosted CA). When set, connections verify the certificate and hostname,`,
        `unless the URL says {bold sslmode=no-verify} or {bold sslmode=disable}.`,
      ],
    },

    tlsServername: {
      type: v.string().optional(),
      desc: [
        `The hostname that the certificate of the upstream database must match, and that is`,
        `sent as the TLS server name (SNI). Set it to the database's own hostname when`,
        `the URL points at a proxy that passes TLS through. When set, connections verify`,
        `the certificate and hostname, unless the URL says {bold sslmode=no-verify} or`,
        `{bold sslmode=disable}.`,
      ],
    },

    pgReplicationSlotFailover: {
      type: v.boolean().optional(),
      desc: [
        `For upstream Postgres versions 17+, creates replication slots with the`,
        `{bold failover} parameter set to {bold true} to enable slot synchronization`,
        `and failover. Note that additional Postgres-level configuration is necessary`,
        `when enabling this option. For details, see:`,
        ``,
        `https://www.postgresql.org/docs/current/logicaldecoding-explanation.html#LOGICALDECODING-REPLICATION-SLOTS-SYNCHRONIZATION`,
        ``,
        `(Note that this option has no effect for Postgres versions before 17.)`,
      ],
    },

    pgReplicationSlotPerReplica: {
      type: v.boolean().optional(() => true),
      desc: [
        `Creates a dedicated replication slot for each replication-manager, rather than`,
        `having a new replication-manager take over the slot of the one it replaces.`,
        ``,
        `A new replication-manager restores its replica from the backup, creates its own slot`,
        `and starts replicating from the head of the change-db's change log while the previous`,
        `replication-manager continues to serve. Once it has caught up to that head, it takes`,
        `over the change log. The replica's backup and the change-db remain compatible with`,
        `the default (shared slot) mode, so disabling this option does not trigger a resync.`,
        ``,
        `This is a rollback-safe intermediate step towards an upcoming high-availability mode,`,
        `in which multiple replication-managers run concurrently with their own slots, each`,
        `maintaining a local change log instead of the global change log in the change-db.`,
        `Running with this option first validates the per-replica slot setup, and rolling back`,
        `from high-availability mode to this configuration re-initializes the change-db's change`,
        `log from the replica rather than requiring a resync.`,
        ``,
        `Requires litestream v5 backups (on by default as of v1.11). Each slot retains upstream WAL`,
        `until it is consumed or dropped. Slots of replication-managers that are no longer running`,
        `are dropped automatically.`,
      ],
    },

    pgHighAvailabilityReplication: {
      type: v.boolean().optional(() => true),
      desc: [
        `Runs replication-managers in high-availability mode, allowing multiple tasks to`,
        `run concurrently, each using their own replication slot and maintaining a local`,
        `change-log in sqlite.`,
        ``,
        `In this configuration, the PG change-streamer db is not used or maintained.`,
        `To roll back to a legacy singleton-mode task after running in high-availability mode,`,
        `set this option to false along with {bold ZERO_UPSTREAM_PG_REPLICATION_SLOT_PER_REPLICA=true},`,
        `which re-initializes the PG change-streamer db from the latest backup. Otherwise, a`,
        `resync will be triggered to initialize the change-streamer db.`,
        ``,
        `Note that this option depends on, and automatically enables, the following options:`,
        ` * {bold ZERO_UPSTREAM_PG_REPLICATION_SLOT_PER_REPLICA}`,
        ` * {bold ZERO_LITESTREAM_RESTORE_USING_V5}`,
        ` * {bold ZERO_LITESTREAM_BACKUP_USING_V5}`,
        ``,
        `In a future release, high-availability mode will be the only implementation,`,
        `and the option to disable it will be removed.`,
      ],
    },

    pgResumeOrphanedSlotGracePeriodMs: {
      type: v.number().optional(() => 20_000),
      desc: [
        `The grace period to wait before taking over an inactive replication slot, "resuming"`,
        `the replica. With high availability replication, a new replica is generally "forked"`,
        `from a running, active replica. Resumption happens as a last resort when no there are no`,
        `active replicas, as it carries the risk of stealing the slot from a task that is attempting`,
        `to reconnect to its slot.`,
        ``,
        `In local development, where it is often expected for slots to be inactive, it is reasonable to set`,
        `this to value to 0.`,
      ],
      hidden: true,
    },

    pgReplicationEpoch: {
      type: v.string().optional(() => '0'),
      desc: [
        `Replication managers with the same epoch converge on a single generation`,
        `(i.e. the result of an initial-sync): if several start at the same time, one`,
        `performs the initial-sync while the others wait for it.`,
        ``,
        `Changing the epoch reliably forces a resync: a replication manager ignores`,
        `replicas from any other epoch. The epoch is an opaque label compared as an`,
        `exact string (e.g. a date or a deploy ID), so "1" and "01" are different epochs.`,
        ``,
        `Changing {bold ZERO_LITESTREAM_BACKUP_URL} generally forces a resync as well, but with`,
        `high-availability replication managers, a new replication manager may wait for`,
        `an old one that is still performing initial sync. Changing the replication epoch`,
        `is recommended instead.`,
      ],
    },

    // Temporary rollout gate. This defaults off for the compatibility
    // deployment; enable it after all replication managers can consume
    // partial-index schema snapshots.
    pgPartialIndexTriggers: {
      type: v.boolean().optional(() => false),
      hidden: true,
    },

    pgStreamInboundTimeoutMs: {
      type: v.number().optional(),
      desc: [
        `The time (in milliseconds) without any inbound message from the upstream`,
        `wal sender after which the replication stream is considered unresponsive`,
        `and torn down to force a reconnect.`,
        ``,
        `Defaults to 2x the server's {bold wal_sender_timeout}. That suits idle`,
        `streams, but a busy wal sender can be legitimately silent for longer —`,
        `e.g. while decoding through WAL from unpublished tables, or assembling a`,
        `large transaction that is only sent at commit. If the server's`,
        `{bold wal_sender_timeout} is aggressive (some managed environments`,
        `default it as low as 5 seconds), the resulting teardown aborts and`,
        `replays the in-flight transaction, which can prevent replication from`,
        `ever catching up on a large backlog. Set this option to widen the`,
        `client-side threshold without changing the server setting.`,
        ``,
        `(This option has no effect when {bold wal_sender_timeout} is 0, which`,
        `disables inbound liveness detection entirely.)`,
      ],
    },
  },

  /** @deprecated */
  push: pushOptions,
  mutate: mutateOptions,
  /** @deprecated */
  getQueries: getQueriesOptions,
  query: queryOptions,

  enableCrudMutations: {
    type: v.boolean().optional(() => true),
    desc: [
      `Enables support for legacy CRUD mutations. When this is {bold false}, no connections`,
      `are made from view-syncers to the upstream db, and push messages with CRUD mutations`,
      `result in an InvalidPush response.`,
    ],
  },

  allowLegacyQueries: {
    type: v.boolean().optional(() => false),
    desc: [
      `Allows clients to send legacy query ASTs directly to zero-cache.`,
      `Keep this disabled when using custom queries so that zero-cache rejects`,
      `client-supplied ASTs without parsing them.`,
    ],
  },

  cvr: {
    db: {
      type: v.string().optional(),
      desc: [
        `The Postgres database used to store CVRs. CVRs (client view records) keep track`,
        `of the data synced to clients in order to determine the diff to send on reconnect.`,
        `If unspecified, the {bold upstream-db} will be used.`,
      ],
    },

    maxConns: {
      type: v.number().optional(() => 30),
      desc: [
        `The maximum number of connections to open to the CVR database.`,
        `This is divided evenly amongst sync workers.`,
        ``,
        `Note that this number must allow for at least one connection per`,
        `sync worker, or zero-cache will fail to start. See {bold num-sync-workers}`,
      ],
    },

    maxConnsPerWorker: {
      type: v.number().optional(),
      hidden: true, // Passed from main thread to sync workers
    },

    tlsCa: {
      type: v.string().optional(),
      desc: [
        `CA certificates to trust for the CVR database, as the path to a PEM file or as`,
        `the PEM itself, in addition to Node's default CAs and the CAs of the hosted`,
        `providers that zero-cache knows. Set it to the root CA of a database whose`,
        `certificate is issued by a private CA (e.g. Crunchy Bridge, Cloud SQL or a`,
        `self-hosted CA). When set, connections verify the certificate and hostname,`,
        `unless the URL says {bold sslmode=no-verify} or {bold sslmode=disable}.`,
      ],
    },

    tlsServername: {
      type: v.string().optional(),
      desc: [
        `The hostname that the certificate of the CVR database must match, and that is`,
        `sent as the TLS server name (SNI). Set it to the database's own hostname when`,
        `the URL points at a proxy that passes TLS through. When set, connections verify`,
        `the certificate and hostname, unless the URL says {bold sslmode=no-verify} or`,
        `{bold sslmode=disable}.`,
      ],
    },

    garbageCollectionInactivityThresholdHours: {
      type: v.number().optional(() => 24 * 7),
      desc: [
        `The duration after which an inactive CVR is eligible for garbage collection.`,
        `Purging a CVR forces the next connection from that client group to`,
        `re-sync from scratch, so this should comfortably exceed how long a`,
        `typical user goes between sessions.`,
        `Note that garbage collection is an incremental, periodic process which does not`,
        `necessarily purge all eligible CVRs immediately.`,
      ],
    },

    garbageCollectionInitialIntervalSeconds: {
      type: v.number().optional(() => 60),
      desc: [
        `The initial interval at which to check and garbage collect inactive CVRs.`,
        `This interval is increased exponentially (up to 16 minutes) when there is`,
        `nothing to purge.`,
      ],
    },

    garbageCollectionInitialBatchSize: {
      type: v.number().optional(() => 25),
      desc: [
        `The initial number of CVRs to purge per garbage collection interval.`,
        `This number is increased linearly if the rate of new CVRs exceeds the rate of`,
        `purged CVRs, in order to reach a steady state.`,
        ``,
        `Setting this to 0 effectively disables CVR garbage collection.`,
      ],
    },
  },

  queryHydrationStats: {
    type: v.boolean().optional(),
    desc: [
      `Track and log the number of rows considered by query hydrations which`,
      `take longer than {bold log-slow-hydrate-threshold} milliseconds.`,
      `This is useful for debugging and performance tuning.`,
    ],
  },

  sqliteCorruptionChecks: {
    type: v.boolean().optional(() => false),
    desc: [
      `Run SQLite quick_check and integrity_check when corruption is detected.`,
      `These checks scan the replica and can take a long time on large databases.`,
    ],
    hidden: true,
  },

  snapshotRowCacheSize: {
    type: v.number().optional(() => 50_000),
    desc: [
      `The maximum number of entries in the per-worker cache of replica rows`,
      `read while advancing IVM pipelines. Every client group on a sync worker`,
      `reads the new and previous value of each replicated row change; the`,
      `cache lets the client groups on a worker share those reads. A replicated`,
      `transaction of N rows produces up to 2N entries.`,
      ``,
      `Setting this to 0 disables the cache.`,
    ],
    hidden: true,
  },

  enableQueryPlanner: {
    type: v.boolean().optional(() => true),
    desc: [
      `Enable the query planner for optimizing ZQL queries.`,
      ``,
      `The query planner analyzes and optimizes query execution by determining`,
      `the most efficient join strategies.`,
      ``,
      `You can disable the planner if it is picking bad strategies.`,
    ],
  },

  enableCorrelatedPredicatePushdown: {
    type: v.boolean().optional(() => true),
    desc: [
      `Copy a query's equality conditions on a relationship's join columns`,
      `into the related subquery. This reduces the rows that are read when a`,
      `change is pushed through the query.`,
      ``,
      `This is a kill switch. It will be removed.`,
    ],
    hidden: true,
  },

  enablePlannerAwarePushdown: {
    type: v.boolean().optional(() => true),
    desc: [
      `Copy the conditions of correlated predicate pushdown before the query`,
      `planner runs instead of after, so that the planner can use them. This`,
      `can change the plans that the planner picks.`,
      ``,
      `Has no effect when correlated predicate pushdown is off.`,
    ],
    hidden: true,
  },

  enableQueryCovering: {
    type: v.boolean().optional(() => true),
    desc: [
      `Enable shadow-mode query covering detection during query hydration.`,
      ``,
      `When enabled, view-syncers compare newly hydrated queries against running`,
      `queries with the same root table and log aggregate coverage stats.`,
      ``,
      `You can disable this if covering detection adds too much CPU overhead.`,
    ],
  },

  hydrationClone: {
    type: v.literalUnion('off', 'shadow', 'on').optional(() => 'off'),
    desc: [
      `Whether a client group can take a query's hydration from another group on`,
      `its sync worker that already has that query live at the same version.`,
      ``,
      `{bold shadow} still hydrates, and compares the result with what could have`,
      `been copied. {bold on} copies when it can. The outcomes are reported in the`,
      `{bold sync.hydration-clone} metric.`,
      ``,
      `Both read the operator state of the pipelines involved, holding up the worker`,
      `for large queries.`,
    ],
    hidden: true,
  },

  deferIvmWrites: {
    type: v.boolean().optional(() => true),
    desc: [
      `Derive IVM advancements without writing to the replica snapshot.`,
      ``,
      `A view-syncer normally makes each change durable in the SQLite snapshot`,
      `it is reading from, because the next change has to read a base that`,
      `includes the previous ones. Those writes are always rolled back -- the`,
      `replicator is the only committer -- so they exist only to serve reads`,
      `for the rest of the advancement.`,
      ``,
      `When enabled (the default), the changes are held in memory and merged`,
      `into each leaf scan instead, leaving the snapshot read-only, within the`,
      `budget set by {bold deferIvmWritesHeapProportion}. Disable it to write`,
      `every advancement through to the snapshot. The two modes are required`,
      `to be indistinguishable to the pipelines above the source.`,
    ],
    hidden: true,
  },

  deferIvmWritesHeapProportion: {
    type: v
      .number()
      .assert(
        value => value > 0 && value <= 1,
        'must be greater than 0 and at most 1',
      )
      .optional(() => 0.25),
    desc: [
      `With {bold deferIvmWrites}, the proportion of {bold --max-old-space-size}`,
      `that the client groups of one sync worker may hold in memory at once.`,
      `Each client group holds its own copy of the changes it is advancing`,
      `through. Before an advancement starts, the number of rows it will`,
      `change is reserved from this budget, at an assumed 1 KiB per row; an`,
      `advancement that does not fit is written`,
      `through to the replica snapshot instead, as when {bold deferIvmWrites}`,
      `is off. The bytes the rows are estimated to hold are also added up as`,
      `the client groups go, and a client group that takes the total past the`,
      `budget writes the rows it holds through to the replica snapshot, and`,
      `the rest of its changes after them.`,
    ],
    hidden: true,
  },

  costBasedSyncEnabled: {
    type: v.boolean().optional(() => false),
    desc: [
      `Choose per query, by cost, between pushing a batch of changes through`,
      `its pipeline and hydrating it again, and pace the batches of the client`,
      `groups of a sync worker.`,
      ``,
      `When enabled, a query that is estimated to be cheaper to hydrate again`,
      `than to push a batch of changes to (counting what the batch costs to`,
      `read), or whose pushes turn out to have taken as long as hydrating it`,
      `did, is hydrated again at the batch's snapshot, within the same poke.`,
      `This replaces the advancement time limit, which resets every query of`,
      `a client group. A sync worker whose client groups spend more than`,
      `{bold syncUpdateShareTarget} of its time on batches makes them wait`,
      `between batches, in proportion to what their batches cost.`,
      ``,
      `When disabled (the default), a batch of changes is pushed through`,
      `every query that reads it as soon as it is replicated, unless that`,
      `runs into the advancement time limit.`,
    ],
    hidden: true,
  },

  syncUpdateShareTarget: {
    type: v
      .number()
      .assert(
        // A target close to all of a worker's time cannot be held. A worker
        // that is busy for 95% of its time or more is treated as having no
        // time to spare, and its client groups' waits are raised by a lot
        // at once (see `BatchPacer`). Held near such a target, a worker
        // keeps crossing that line: its use swings by a fifth every few
        // seconds and averages less than a lower target gets it. In
        // simulation a target of 0.92 is held and one of 0.94 is not, so
        // this stops short of both. 1 is allowed because no worker is ever
        // over it: it is how to never make client groups wait.
        value => (value > 0 && value <= 0.9) || value === 1,
        'must be greater than 0 and at most 0.9, or 1',
      )
      .optional(() => 0.7),
    desc: [
      `With {bold costBasedSyncEnabled}, the largest share of its time that a`,
      `sync worker may be busy before its client groups are made to wait`,
      `between batches of changes: at most 0.9, or 1 for them never to be`,
      `made to wait.`,
    ],
    hidden: true,
  },

  syncMaxBatchIntervalMs: {
    type: v
      .number()
      .assert(value => value >= 0, 'must be nonnegative')
      .optional(() => 30_000),
    desc: [
      `With {bold costBasedSyncEnabled}, the longest that a client group is`,
      `made to wait between batches of changes, in milliseconds. This bounds`,
      `how stale the data of a paced client group can get.`,
    ],
    hidden: true,
  },

  syncRebuildMargin: {
    type: v
      .number()
      .assert(value => value >= 1, 'must be at least 1')
      .optional(() => 2),
    desc: [
      `With {bold costBasedSyncEnabled}, how many times the cost of hydrating`,
      `a query again the cost of pushing a batch of changes to it must be`,
      `estimated to be, for the query to be hydrated again without pushing.`,
      `A query below the margin is pushed, until the pushes have taken as`,
      `long as hydrating it did.`,
    ],
    hidden: true,
  },

  yieldThresholdMs: {
    type: v.number().optional(() => 10),
    desc: [
      `The maximum amount of time in milliseconds that a sync worker will`,
      `spend in IVM (processing query hydration and advancement) before yielding`,
      `to the event loop. Lower values increase responsiveness and fairness at`,
      `the cost of reduced throughput.`,
    ],
  },

  viewSyncerHydrationBudgetMs: {
    type: v
      .number()
      .assert(
        value => Number.isSafeInteger(value) && value >= 0,
        'must be a nonnegative integer',
      )
      .optional(() => 0),
    desc: [
      `The soft time budget in milliseconds for hydrating inactive queries`,
      `during a view-syncer hydration pass. Active and internal queries always`,
      `finish, and time spent in custom-query transform round trips is not`,
      `charged to the budget. An inactive query not reached before the budget`,
      `is spent is evicted: its CVR record and the remaining TTL that would`,
      `have kept it warm are both dropped. A value of 0 disables`,
      `hydration-budget eviction.`,
    ],
  },

  viewSyncerQueryHydrationTimeoutMs: {
    type: v
      .number()
      .assert(
        value => Number.isSafeInteger(value) && value >= 0,
        'must be a nonnegative integer',
      )
      .optional(() => 0),
    desc: [
      `The maximum processing time in milliseconds that a view-syncer spends`,
      `hydrating a single client query. Time spent yielding to other work is`,
      `not counted. A query whose hydration exceeds this limit is aborted and`,
      `removed from the client's view, and affected clients receive an error`,
      `for the query. The query is then rejected without being run again for`,
      `a cooldown period, after which a retry is allowed. Internal queries are`,
      `never aborted. A value of 0 disables the limit.`,
    ],
  },

  change: {
    db: {
      type: v.string().optional(),
      desc: [
        `The Postgres database used to store recent replication log entries, in order`,
        `to sync multiple view-syncers without requiring multiple replication slots on`,
        `the upstream database. If unspecified, the {bold upstream-db} will be used.`,
        ``,
        `Not used in high-availability mode, which keeps its change log in SQLite.`,
      ],
    },

    /** @deprecated */
    maxConns: {
      type: v.number().optional(() => 5),
      deprecated: [
        `Connections to the change db are created dynamically for subscriber catchup. Ensure`,
        `that the database supports sufficient connections for at least 5 + numViewSyncers.`,
      ],
      hidden: true,
    },

    tlsCa: {
      type: v.string().optional(),
      desc: [
        `CA certificates to trust for the change database, as the path to a PEM file or as`,
        `the PEM itself, in addition to Node's default CAs and the CAs of the hosted`,
        `providers that zero-cache knows. Set it to the root CA of a database whose`,
        `certificate is issued by a private CA (e.g. Crunchy Bridge, Cloud SQL or a`,
        `self-hosted CA). When set, connections verify the certificate and hostname,`,
        `unless the URL says {bold sslmode=no-verify} or {bold sslmode=disable}.`,
      ],
    },

    tlsServername: {
      type: v.string().optional(),
      desc: [
        `The hostname that the certificate of the change database must match, and that is`,
        `sent as the TLS server name (SNI). Set it to the database's own hostname when`,
        `the URL points at a proxy that passes TLS through. When set, connections verify`,
        `the certificate and hostname, unless the URL says {bold sslmode=no-verify} or`,
        `{bold sslmode=disable}.`,
      ],
    },

    statementTimeoutMs: {
      type: v.number().optional(() => 30_000),
      desc: [
        `Fail change-log db operations that make no progress within the specified timeout. This`,
        `differs from a postgres {bold statement_timeout} in that it is implemented to handle a`,
        `pathological case in which Postgres does not return a response but otherwise believes the`,
        `connection to be idle (e.g. a half-open connection).`,
      ],
      hidden: true, // make visible if proven to be effective/necessary
    },

    logBatchSize: {
      type: v
        .number()
        .assert(
          n => Number.isInteger(n) && n >= 1,
          `change.logBatchSize must be an integer >= 1`,
        )
        .optional(() => 2000),
      desc: [
        `The maximum number of change-log rows written per multi-row INSERT to the change`,
        `database. Larger upstream transactions are persisted in batches of this size rather`,
        `than one INSERT per change, which is the dominant cost when replicating large`,
        `transactions (e.g. bulk backfills or migrations). Larger values increase throughput`,
        `at the cost of higher transient memory; the effective batch is internally capped to`,
        `stay within Postgres's bind-parameter limit. Set to {bold 1} to disable batching.`,
      ],
      hidden: true, // make visible if proven to be effective/necessary
    },
  },

  dbTlsVerify: {
    type: v.literalUnion('off', 'log', 'enforce').optional(() => 'enforce'),
    desc: [
      `Whether zero-cache verifies the TLS certificates of the upstream, CVR and change`,
      `databases when their URLs do not ask for it:`,
      `* {bold off}: connections are as the URL's {bold sslmode} says, which verifies`,
      `          nothing unless it is {bold verify-ca} or {bold verify-full}.`,
      `* {bold log}: the same, and at startup zero-cache checks each database's`,
      `          certificate and logs whether it verifies.`,
      `* {bold enforce} (the default): also verifies the certificate and hostname of`,
      `          databases at hosted providers that zero-cache knows (Amazon RDS`,
      `          and Aurora, Supabase, Neon, PlanetScale, Azure and Render), even`,
      `          when the URL says {bold prefer}, {bold require} or nothing. Use`,
      `          {bold sslmode=no-verify} in a URL to opt that database out, or`,
      `          {bold log} to opt all of them out.`,
      ``,
      `Databases with {bold --*-tls-ca} or {bold --*-tls-servername} set are verified in`,
      `every mode.`,
    ],
  },

  replica: replicaOptions,

  log: logOptions,

  app: appOptions,

  shard: shardOptions,

  auth: authOptions,

  port: {
    type: v.number().optional(() => 4848),
    desc: [`The port for sync connections.`],
  },

  affinityCookie: {
    name: {
      type: v
        .string()
        .assert(value => COOKIE_NAME.test(value), 'must be a valid cookie name')
        .optional(),
      desc: [
        `The load balancer affinity cookie to expire in the WebSocket upgrade response`,
        `when draining. The dispatcher sends Rehome and closes without handing off the socket.`,
        `If unset, the dispatcher still sends Rehome but does not change cookies.`,
        `The load balancer must use the same cookie name, path, and domain. Cookie deletion`,
        `uses Secure and SameSite=None so it can be processed by cross-site HTTPS clients.`,
      ],
    },
    path: {
      type: v
        .string()
        .assert(
          value => value.startsWith('/') && COOKIE_PATH.test(value),
          'must be an absolute cookie path without control characters or semicolons',
        )
        .optional(() => '/'),
      desc: [`The path of the affinity cookie to expire during draining.`],
    },
    domain: {
      type: v
        .string()
        .assert(
          value => COOKIE_DOMAIN.test(value),
          'must be a valid cookie domain',
        )
        .optional(),
      desc: [
        `The domain of the affinity cookie to expire during draining. Leave unset for`,
        `a host-only cookie.`,
      ],
    },
  },

  selfDrainDelayMs: {
    type: v.number().optional(() => 0),
    desc: [
      `When the server initiates its own graceful restart (e.g. a view-syncer that restores a`,
      `new replica after a resync), it immediately fails health checks (both "/" and`,
      `"/keepalive") so that the container runner stops routing to it and shuts it down as usual`,
      `(e.g. running pre-stop hooks before sending {bold SIGTERM}). After this delay, the server`,
      `sends itself a {bold SIGTERM} if it has not already received one.`,
      ``,
      `The default of 0 drains immediately. In environments with liveness checks, set this to`,
      `exceed the time for the container runner to detect the failed liveness check plus any`,
      `pre-stop delay.`,
    ],
  },

  preDrainDelayMs: {
    type: v.number().optional(() => 0),
    desc: [
      `The time between receiving a {bold SIGTERM} (or {bold SIGINT}) and starting to drain.`,
      `During this interval the server fails readiness checks at "/" so that load balancers stop`,
      `routing to it, while it continues to accept and serve connections as usual. Liveness`,
      `checks at "/keepalive" continue to succeed.`,
      ``,
      `This takes the place of a pre-stop delay. Set it to exceed the time for the load balancer`,
      `to observe the failed readiness check, within the container runner's termination grace`,
      `period. The default of 0 drains immediately.`,
    ],
  },

  keepaliveTimeoutMs: {
    type: v.number().optional(),
    desc: [
      `The timeout since the last /keepalive request after which the server will initiate`,
      `a graceful shutdown. This is a workaround for AWS Elastic Container Service, which`,
      `otherwise provides no signal that a target has been deregistered (and should thus begin`,
      `shutdown); the cessation of health checks at /keepalive is instead used as the signal to`,
      `drain. (ECS later sends a SIGTERM before killing the server but only allows a 30-second`,
      `timeout before sending SIGKILL).`,
      ``,
      `Other container runners explicitly send a SIGTERM followed by a configurable drain interval,`,
      `in which case /keepalive logic is not necessary.`,
      ``,
      `When running the server in ECS, this timeout should be set to some multiple of the health`,
      `check interval. If the option is unset, the keepalive timeout is disabled in non-ECS environments,`,
      `and defaults to 20 seconds when run in ECS (determined by the presence of the`,
      `{bold ECS_CONTAINER_METADATA_URI_V4} environment variable as per`,
      `https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ecs-environment-variables.html).`,
    ],
  },

  changeStreamer: {
    uri: {
      type: v.string().optional(),
      desc: [
        `When set, connects to the {bold change-streamer} at the given URI.`,
        `In a multi-node setup, this should be specified in {bold view-syncer} options,`,
        `pointing to the {bold replication-manager} URI, which runs a {bold change-streamer}`,
        `on port 4849.`,
        ``,
        `Use an {bold https://} or {bold wss://} URI (see {bold --change-streamer-tls-cert})`,
        `unless the view-syncer and the replication-manager run on the same host: an`,
        `{bold http://} or {bold ws://} URI sends the replication stream and the`,
        `{bold change-streamer-secret} unencrypted, and logs a warning. TLS connections`,
        `require TLS 1.3.`,
      ],
    },

    secret: {
      type: v.string().optional(),
      desc: [
        `A shared secret that authenticates {bold view-syncers} to the {bold change-streamer}.`,
        `View-syncers present it when connecting to the {bold replication-manager}, which`,
        `refuses replication connections that do not present it. Set it to the same value`,
        `on the replication-manager and on every view-syncer.`,
        ``,
        `In a single-node configuration zero-cache generates a secret for its own workers,`,
        `so no value is needed. In a multi-node configuration it should always be set: while`,
        `it is unset, the replication-manager accepts replication connections from anything`,
        `that can reach its {bold change-streamer-port}, and logs a warning on startup.`,
        ``,
        `For a rolling upgrade, set the secret on the view-syncers before setting it on the`,
        `replication-manager, as a replication-manager without a secret accepts both.`,
      ],
    },

    tlsCert: {
      type: v.string().optional(),
      desc: [
        `The TLS certificate chain of the {bold change-streamer}, as the path to a PEM file`,
        `or as the PEM itself. Set it with {bold --change-streamer-tls-key} on the`,
        `{bold replication-manager} to serve the {bold change-streamer-port} over TLS 1.3`,
        `instead of plaintext, and point view-syncers at it with an {bold https://} or`,
        `{bold wss://} {bold --change-streamer-uri} whose host the certificate is valid for.`,
        ``,
        `Without it the replication stream and the {bold change-streamer-secret} cross the`,
        `network unencrypted, unless a proxy that terminates TLS sits in front of the port.`,
        `Health checks of the port must use HTTPS once it is set. The certificate is read`,
        `at startup, so restart the replication-manager to rotate it.`,
      ],
    },

    tlsKey: {
      type: v.string().optional(),
      desc: [
        `The private key of {bold --change-streamer-tls-cert}, as the path to a PEM file`,
        `or as the PEM itself.`,
      ],
    },

    tlsCa: {
      type: v.string().optional(),
      desc: [
        `The CA certificates that {bold view-syncers} trust when connecting to an`,
        `{bold https://} or {bold wss://} {bold --change-streamer-uri}, as the path to a PEM`,
        `file or as the PEM itself. Set it when the certificate of the {bold change-streamer}`,
        `(or of the proxy in front of it) is issued by a private CA. When unset, the`,
        `default CAs of Node.js are trusted.`,
      ],
    },

    /** @deprecated */
    mode: {
      type: v.literalUnion('dedicated', 'discover').optional(() => 'dedicated'),
      deprecated: [
        `Set the {bold ZERO_CHANGE_STREAMER_URI} on view-syncers instead.`,
        ``,
        `When {bold ZERO_UPSTREAM_PG_HIGH_AVAILABILITY_REPLICATION} (i.e. "RMv2") is enabled,`,
        `which is the default, the zero-cache does not support automatic change-streamer`,
        `discovery, and setting this flag to "discover" results in an error.`,
      ],
    },

    port: {
      type: v.number().optional(),
      desc: [
        `The port on which the {bold change-streamer} runs. This is an internal`,
        `protocol between the {bold replication-manager} and {bold view-syncers}, which`,
        `runs in the same process tree in local development or a single-node configuration.`,
        ``,
        `If unspecified, defaults to {bold --port} + 1.`,
      ],
    },

    /** @deprecated */
    address: {
      type: v.string().optional(),
      deprecated: [
        `Set the {bold ZERO_CHANGE_STREAMER_URI} on view-syncers instead.`,
      ],
      hidden: true,
    },

    /** @deprecated */
    protocol: {
      type: v.literalUnion('ws', 'wss').optional(() => 'ws'),
      deprecated: [
        `Set the {bold ZERO_CHANGE_STREAMER_URI} on view-syncers instead.`,
      ],
      hidden: true,
    },

    discoveryInterfacePreferences: {
      type: v.array(v.string()).optional(() => [...DEFAULT_PREFERRED_PREFIXES]),
      desc: [
        `The name prefixes to prefer when introspecting the network interfaces to determine`,
        `the externally reachable IP address for change-streamer discovery. This defaults`,
        `to commonly used names for standard ethernet interfaces in order to prevent selecting`,
        `special interfaces such as those for VPNs.`,
      ],
      // More confusing than it's worth to advertise this. The default list should be
      // adjusted to make things work for all environments; it is controlled as a
      // hidden flag as an emergency to unblock people with outlier network configs.
      hidden: true,
    },

    startupDelayMs: {
      type: v.number().optional(() => 15000),
      desc: [
        `The delay to wait before the change-streamer takes over the replication stream`,
        `(i.e. the handoff during replication-manager updates), to allow loadbalancers to register`,
        `the task as healthy based on healthcheck parameters. Note that if a change stream request`,
        `is received during this interval, the delay will be canceled and the takeover will happen`,
        `immediately, since the incoming request indicates that the task is registered as a target.`,
      ],
    },

    sqliteChangeLogRetentionMs: {
      type: v.number().optional(() => 60_000),
      desc: [`The minimum time window retained in the SQLite change log.`],
      hidden: true,
    },

    sqliteChangeLogReadBatchRows: {
      type: v.number().optional(() => 1000),
      desc: [`The target number of rows in each SQLite catchup read batch.`],
      hidden: true,
    },

    sqliteChangeLogPurgeBatchRows: {
      type: v.number().optional(() => 1000),
      desc: [`The target number of rows in each SQLite purge batch.`],
      hidden: true,
    },

    sqliteChangeLogBarrierTimeoutMs: {
      type: v.number().optional(() => 300_000),
      desc: [
        `The maximum wait for the SQLite required-head barrier. This is a`,
        `backstop for a wedged replica on an idle shard, where waiting costs`,
        `nothing and would otherwise go unnoticed. A shard with traffic is`,
        `bounded well before this by the subscriber's backlog reaching its`,
        `high water mark, which is the point at which waiting starts holding`,
        `up replication.`,
      ],
      hidden: true,
    },

    backPressureLimitHeapProportion: {
      type: v.number().optional(() => 0.04),
      desc: [
        `The percentage of {bold --max-old-space-size} to use as a buffer for absorbing replication`,
        `stream spikes. When the estimated amount of queued data exceeds this threshold, back pressure`,
        `is applied to the replication stream, delaying downstream sync as a result.`,
        ``,
        `The threshold was determined empirically with load testing. Higher thresholds have resulted`,
        `in OOMs. Note also that the byte-counting logic in the queue is strictly an underestimate of`,
        `actual memory usage (but importantly, proportionally correct), so the queue is actually`,
        `using more than what this proportion suggests.`,
        ``,
        `This parameter is exported as an emergency knob to reduce the size of the buffer in the`,
        `event that the server OOMs from back pressure. Resist the urge to {italic increase} this`,
        `proportion, as it is mainly useful for absorbing periodic spikes and does not meaningfully`,
        `affect steady-state replication throughput; the latter is determined by other factors such`,
        `as object serialization and PG throughput`,
        ``,
        `In other words, the back pressure limit does not constrain replication throughput;`,
        `rather, it protects the system when the upstream throughput exceeds the downstream`,
        `throughput.`,
      ],
    },

    flowControlConsensusTimeoutProportion: {
      type: v.number().optional(() => 4.0),
      desc: [
        `During periodic flow control checks (every 64kb), the amount of time to wait after the majority`,
        `of subscribers have acked, proportional to that interval, after which replication will continue`,
        `even if some subscribers have yet to ack.`,
        ``,
        `This allows a bounded amount of time for backlogged subscribers to catch up on each flush`,
        `without forcing all subscribers to wait for the entire backlog to be processed. It is also`,
        `useful for mitigating the effect of unresponsive subscribers due to severed websocket`,
        `connections or pathological zombie situations (until liveness checks or laggard detection`,
        `disconnects them).`,
        ``,
        `For example, if the majority of subscribers ack a message in 2.5ms, a padding proportion of`,
        `1.0 instructs replication to continue after an additional 2.5ms; for a proportion of 2.0, an`,
        `additional 5.0ms, etc. The default value of 4.0 allows for a subscriber to be 5x slower than the`,
        `majority in the steady state, while similarly bounding the extent to which a temporarily lagging`,
        `subscriber (e.g. due to catchup) slows down the fleet.`,
        ``,
        `Note that subscribers that continually exceed the timeout will eventually be disconnected and`,
        `instructed to shutdown in order to protect the healthy subscribers. It is thus important that`,
        `the proportion account for expected variance in processing speed across subscribers.`,
        ``,
        `Set this to a negative number to disable early flow control releases. (Not recommended, but`,
        `available as an emergency measure.)`,
      ],
    },

    flowControlSlowSubscriberGracePeriodSeconds: {
      type: v.number().optional(() => 30),
      desc: [
        `The period of time after which a lagging subscriber is disconnected and instructed to`,
        `restart. A subscriber is considered lagging if it {italic continuously} (1) exceeds the`,
        `consensus timeout and (2) fails to exceed the change rate of healthy subscribers. These`,
        `conditions distinguish expected, temporary periods of slowness from pathological`,
        `scenarios, such as zombie tasks, in which the subscriber is unlikely to recover.`,
        ``,
        `In particular, the second condition excludes subscribers that are performing initial`,
        `catchup, as the rate of change for catchup must eventually exceed the rate of upstream`,
        `changes. Note, however, that catchup rate can be legitimately slow during (rare) expensive`,
        `operations such as index creation.`,
        ``,
        `Thus, this grace period caps the amount of time that a lagging subscriber degrades overall`,
        `throughput, but should be long enough to allow for legitimate intervals of slowness.`,
        ``,
        `Note that in the pathological case where a catchup operation exceeds this grace period,`,
        `the system will eventually recover after the next backup/restore cycle, as the expensive`,
        `operation (e.g. index creation) will have been applied to the restored replica and no longer`,
        `executed during catchup.`,
        ``,
        `Set this to 0 or a negative number to disable laggard detection. (Not recommended, but`,
        `available as an emergency measure.)`,
      ],
    },

    maxConcurrentSwitchoverRestores: {
      type: v.number().optional(() => 1),
      desc: [
        `The targeted number of view-syncers allowed to restart and replace their replica with`,
        `this replication-manager's backup at a given time, when view-syncers with an incompatible`,
        `replica (e.g. after a resync) switch over from a draining replication-manager. These`,
        `view-syncers wait for permission to restore before switching over, so that not all of`,
        `them stop serving at once.`,
        ``,
        `Any view-syncer that replaces an incompatible or outdated local replica counts towards`,
        `this number (e.g. one that restarted on its own), but is not itself limited by it.`,
        `View-syncers restoring onto an empty disk (e.g. new pods) are not counted or limited.`,
        ``,
        `This parameter only has effect when {bold ZERO_UPSTREAM_PG_HIGH_AVAILABILITY_REPLICATION}`,
        `is enabled.`,
      ],
    },
  },

  taskID: {
    type: v.string().optional(),
    desc: [
      `Globally unique identifier for the zero-cache instance.`,
      ``,
      `Setting this to a platform specific task identifier can be useful for debugging.`,
      `If unspecified, zero-cache will attempt to extract the TaskARN if run from within`,
      `an AWS ECS container, and otherwise use a random string.`,
    ],
  },

  perUserMutationLimit,

  numSyncWorkers: {
    type: v.number().optional(),
    desc: [
      `The number of processes to use for view syncing.`,
      `Leave this unset to use the maximum available parallelism.`,
      `If set to 0, the server runs without sync workers, which is the`,
      `configuration for running the {bold replication-manager}.`,
    ],
  },

  autoReset: {
    type: v.boolean().optional(() => true),
    desc: [
      `Automatically wipe and resync the replica when replication is halted.`,
      `This situation can occur for configurations in which the upstream database`,
      `provider prohibits event trigger creation, preventing the zero-cache from`,
      `being able to correctly replicate schema changes. For such configurations,`,
      `an upstream schema change will instead result in halting replication with an`,
      `error indicating that the replica needs to be reset.`,
      ``,
      `When {bold auto-reset} is enabled, zero-cache will respond to such situations`,
      `by shutting down, and when restarted, resetting the replica and all synced `,
      `clients. This is a heavy-weight operation and can result in user-visible`,
      `slowness or downtime if compute resources are scarce.`,
    ],
  },

  replicationLag: {
    reportIntervalMs: {
      type: v.number().optional(() => 10000),
      desc: [
        `The approximate interval at which replication lag reports are written upstream and`,
        `reported via the {bold zero.replication.total_lag} opentelemetry metric. If`,
        `an expected report is not received before the next interval, Zero retries with`,
        `a new report and increments {bold zero.replication.lag_report_retries}.`,
        ``,
        `Note that the interval is approximate and scheduled with ~1 second jitter to allow`,
        `multiple replication-managers (in RMv2) to cooperatively share the same reports.`,
        ``,
        `When enabled, lag reports are used to gate readiness of servers coming online by waiting`,
        `for lag to fall below the {bold ZERO_REPLICATION_LAG_INITIAL_READINESS_THRESHOLD_MS}.`,
        `A report is requested as soon as a new server has caught up, so its readiness does not`,
        `wait for the next report interval.`,
        ``,
        `A negative or 0 value disables lag reporting and the associated readiness gating.`,
        ``,
        `This feature is only supported on the postgres upstream type.`,
      ],
    },

    initialReadinessThresholdMs: {
      type: v.number().optional(() => 1000),
      desc: [
        `The maximum replication lag in milliseconds that a server is allowed to have`,
        `before it advertises readiness (to serve traffic). This prevents the server`,
        `from serving stale data to clients when it is first started.`,
        ``,
        `Note that this is an initial readiness gate only. Once the server announces readiness,`,
        `it will continue to serve traffic even if the replication lag exceeds this threshold`,
        `thereafter.`,
        ``,
        `When lag reporting is disabled, readiness is not gated by replication lag.`,
      ],
    },

    maxReadinessDelayMs: {
      type: v.number().optional(() => 600_000), // 10 minutes
      desc: [
        `The maximum time in milliseconds that a server will wait for replication lag`,
        `to fall below the {bold ZERO_REPLICATION_LAG_INITIAL_READINESS_THRESHOLD_MS}`,
        `before it announces readiness. This prevents the server from waiting indefinitely`,
        `for lag to fall below the threshold, which can occur if the upstream database`,
        `is under heavy load or if there is a network partition.`,
      ],
    },
  },

  dbHealth: {
    probeIntervalMs: {
      type: v.number().optional(() => 45_000),
      desc: [
        `The interval at which each zero-cache process probes the health of the`,
        `databases it uses (upstream, CVR, change) with a {bold SELECT 1} on one of`,
        `its pooled connections. Results are reported via the`,
        `{bold zero.db.probes} opentelemetry metric, alongside`,
        `{bold zero.db.connection_attempts}, and let an idle server still report`,
        `whether its databases are usable.`,
        ``,
        `Keep this below the connection pools' 60 second idle timeout, so that a`,
        `probe reuses a pooled connection rather than opening a new one.`,
        ``,
        `A negative or 0 value disables the probes.`,
      ],
    },
  },

  adminPassword: {
    type: v.string().optional(),
    desc: [
      `A password used to administer zero-cache server, for example to access the`,
      `/statz endpoint.`,
      '',
      'A password is optional in development mode but {bold required in production} mode.',
      '',
      'The admin password also grants access to everything that the',
      '{bold operator-password} does.',
    ],
  },

  operatorPassword: {
    type: v.string().optional(),
    desc: [
      `A password that grants access only to the diagnostic endpoints that cannot`,
      `expose application data, so that people who operate zero-cache can`,
      `diagnose it without being able to read the data it serves. These are:`,
      '',
      `* {bold /profz} and {bold /profrmz}: CPU profiles. Profiles served for the`,
      `  operator password have the source of every regular expression redacted,`,
      `  since those can contain LIKE patterns from client queries.`,
      `* {bold /statz}: counts and sizes.`,
      `* {bold /plannerz}: the replica's schema and planner statistics.`,
      '',
      `All other protected endpoints (the inspector and {bold /heapz}) still`,
      `require the {bold admin-password}.`,
      '',
      `For {bold /profrmz} in a multi-node deployment, the replication-manager`,
      `must be configured with the same operator password.`,
      '',
      `If it is the same as the {bold admin-password}, it grants admin access.`,
    ],
  },

  enableHeapz: {
    type: v.boolean().optional(() => true),
    desc: [
      `Serves heap snapshots of the zero-cache process at {bold /heapz} to the`,
      `{bold admin-password}. A heap snapshot contains everything the process`,
      `holds in memory, including the auth tokens, cookies and API keys of`,
      `connected clients. Set this to {bold false} to turn the endpoint off`,
      `while keeping the other diagnostic endpoints and the inspector.`,
    ],
  },

  websocketCompression: {
    type: v.boolean().optional(() => false),
    desc: [
      'Enable WebSocket per-message deflate compression.',
      '',
      'Compression can reduce bandwidth usage for sync traffic but',
      'increases CPU usage on both client and server. Disabled by default.',
      '',
      'See: https://github.com/websockets/ws#websocket-compression',
    ],
  },

  websocketCompressionOptions: {
    type: v.string().optional(),
    desc: [
      'JSON string containing WebSocket compression options.',
      '',
      'Only used if websocketCompression is enabled.',
      '',
      'Example: \\{"zlibDeflateOptions":\\{"level":3\\},"threshold":1024\\}',
      '',
      'See https://github.com/websockets/ws/blob/master/doc/ws.md#new-websocketserveroptions-callback for available options.',
    ],
  },

  websocketMaxPayloadBytes: {
    type: v.number().optional(() => 10 * 1024 * 1024),
    desc: [
      'Maximum size of incoming WebSocket messages in bytes.',
      '',
      'Messages exceeding this limit are rejected before parsing.',
      'Default: 10MB (10 * 1024 * 1024 = 10485760)',
    ],
  },

  litestream: {
    // Hide legacy options without parser deprecation warnings: the image sets
    // both versions' executable/config paths even when only V5 is used.
    /** @deprecated Litestream v0.3.x backups and restores. */
    executable: {
      type: v.string().optional(),
      hidden: true,
      desc: [
        `Path to the Litestream v0.3.x executable from the`,
        `{bold rocicorp/litestream} fork. Only used for legacy backups and restores.`,
        `For v0.5.x, use {bold ZERO_LITESTREAM_EXECUTABLE_V5}.`,
      ],
    },

    executableV5: {
      type: v.string().optional(),
      desc: [
        `Path to the Litestream v0.5.x executable from the {bold rocicorp/litestream}`,
        `fork, used for backups and restores by default. Included in the official Zero image.`,
        ``,
        `v0.5.x can restore unencrypted v0.3.x backups. Age-encrypted v0.3.x backups`,
        `require the legacy restore path. v0.3.x cannot restore v0.5.x backups.`,
        ``,
        `Litestream v0.3.x is deprecated. To keep legacy backups and restores when upgrading,`,
        `set the following on every node:`,
        `  {bold ZERO_UPSTREAM_PG_HIGH_AVAILABILITY_REPLICATION=false}`,
        `  {bold ZERO_UPSTREAM_PG_REPLICATION_SLOT_PER_REPLICA=false}`,
        `  {bold ZERO_LITESTREAM_BACKUP_USING_V5=false}`,
        `  {bold ZERO_LITESTREAM_RESTORE_USING_V5=false}`,
        `Run one replication-manager and keep the existing backup URL, storage credentials,`,
        `and {bold ZERO_CHANGE_DB} (defaults to the upstream database). Outside the official image, set`,
        `{bold ZERO_LITESTREAM_EXECUTABLE} and {bold ZERO_LITESTREAM_CONFIG_PATH}`,
        `to the Rocicorp v0.3.x executable and YAML config.`,
        ``,
        `After running high-availability replication, follow the rollback procedure first:`,
        `https://zero.rocicorp.dev/docs/self-host#rolling-back-high-availability-replication`,
      ],
    },

    /** @deprecated Compatibility switch for Litestream v0.3.x restores. */
    restoreUsingV5: {
      type: v.boolean().optional(() => true),
      hidden: true,
      desc: [
        `Set to false for legacy v0.3.x restores, including age-encrypted backups.`,
        `See {bold ZERO_LITESTREAM_EXECUTABLE_V5} for the full legacy configuration.`,
        `High-availability replication overrides this setting to true.`,
      ],
    },

    /** @deprecated Compatibility switch for Litestream v0.3.x backups. */
    backupUsingV5: {
      type: v.boolean().optional(() => true),
      hidden: true,
      desc: [
        `Set to false for legacy v0.3.x backups.`,
        `See {bold ZERO_LITESTREAM_EXECUTABLE_V5} for the full legacy configuration.`,
        `High-availability replication overrides this setting to true.`,
        `When true, requires {bold ZERO_LITESTREAM_RESTORE_USING_V5=true}.`,
      ],
    },

    forkBackup: {
      type: v.boolean().optional(() => true), // TODO: Vet and make non-optional
      hidden: true,
      desc: [
        `When a replication-manager restores from another replication-manager's`,
        `backup, also copies the restored backup files into its own (new) backup`,
        `subfolder, so that its first backup continues incrementally instead of`,
        `uploading a full snapshot of the replica.`,
        ``,
        `This only works with a {bold ZERO_LITESTREAM_EXECUTABLE_V5} that supports`,
        `{bold restore -fork-to-url}. The flag is ignored if {bold ZERO_LITESTREAM_BACKUP_USING_V5}`,
        `is disabled.`,
      ],
    },

    /** @deprecated Litestream v0.3.x configuration. */
    configPath: {
      type: v.string().optional(() => './src/services/litestream/config.yml'),
      hidden: true,
      desc: [
        `Path to the Litestream v0.3.x YAML config file.`,
        `For v0.5.x, use {bold ZERO_LITESTREAM_CONFIG_PATH_V5}. zero-cache runs this with its`,
        `environment variables, which can be referenced in the file via $\\{ENV\\}`,
        `substitution, for example:`,
        `* {bold ZERO_REPLICA_FILE} for the db path`,
        `* {bold ZERO_LITESTREAM_BACKUP_URL} for the db replica url`,
        `* {bold ZERO_LITESTREAM_LOG_LEVEL} for the log level`,
        `* {bold ZERO_LOG_FORMAT} for the log type`,
      ],
    },

    configPathV5: {
      type: v
        .string()
        .optional(() => './src/services/litestream/config-v5.yml'),
      desc: [
        `Path to the litestream v5 yaml config file. zero-cache will run this with its`,
        `environment variables, which can be referenced in the file via $\\{ENV\\}`,
        `substitution, for example:`,
        `* {bold ZERO_REPLICA_FILE} for the db path`,
        `* {bold ZERO_LITESTREAM_BACKUP_URL} for the db replica url`,
        `* {bold ZERO_LITESTREAM_LOG_LEVEL} for the log level`,
        `* {bold ZERO_LOG_FORMAT} for the log type`,
      ],
    },

    logLevel: {
      type: v
        .literalUnion('debug', 'info', 'warn', 'error')
        .optional(() => 'warn'),
    },

    backupURL: {
      type: v.string().optional(),
      desc: [
        `The location of the litestream backup, usually an {bold s3://} URL.`,
        `This is only consulted by the {bold replication-manager}.`,
        `{bold view-syncers} receive this information from the {bold replication-manager}.`,
        ``,
        `With v0.5.x, use the same folder URL ending in / on all replication-managers.`,
        `Each manager writes to its own subfolder. To clean up old backups, use an`,
        `object-store lifecycle expiration of at least twice`,
        `{bold ZERO_LITESTREAM_SNAPSHOT_BACKUP_INTERVAL_HOURS}.`,
      ],
    },

    backupURLOverride: {
      type: v.string().optional(),
      desc: [`Overrides the backup URL when present.`],
      hidden: true, // internal use
    },

    endpoint: {
      type: v.string().optional(),
      desc: [
        `The S3-compatible endpoint URL to use for the litestream backup. Only required for non-AWS services.`,
        `The {bold replication-manager} and {bold view-syncers} must have the same endpoint.`,
      ],
    },

    region: {
      type: v.string().optional(),
      desc: [
        `The AWS region for the litestream backup bucket. Required for non-standard AWS partitions`,
        `(e.g. GovCloud {bold us-gov-west-1}) where Litestream cannot auto-detect the region.`,
        `The {bold replication-manager} and {bold view-syncers} must have the same region.`,
      ],
    },

    port: {
      type: v.number().optional(),
      desc: [
        `Port on which litestream exports metrics, used to determine the replication`,
        `watermark up to which it is safe to purge change log records.`,
        ``,
        `If unspecified, defaults to {bold --port} + 2.`,
      ],
    },

    checkpointThresholdMB: {
      type: v.number().optional(() => 40),
      desc: [
        `The size of the WAL file at which litestream performs background, best-effort (PASSIVE)`,
        `SQLite checkpoints to apply the writes in the WAL to the main database file. Checkpoints`,
        `result in new LTX files (WAL segments with legacy v0.3.x) that are then backed up asynchronously.`,
        ``,
        `Note that these PASSIVE checkpoints are skipped if a write is in progress, so high writes rates`,
        `can precipitate runaway wal growth. Also see {bold ZERO_LITESTREAM_FORCE_CHECKPOINT_THRESHOLD_MB}`,
      ],
    },

    minCheckpointPageCount: {
      type: v.number().optional(),
      deprecated: [`Use {bold ZERO_LITESTREAM_CHECKPOINT_THRESHOLD_MB}`],
      hidden: true,
    },

    /** @deprecated Only used for Litestream v0.3.x backups. */
    maxCheckpointPageCount: {
      type: v.number().optional(),
      hidden: true,
      desc: [
        `The WAL page count at which Litestream v0.3.x performs a RESTART checkpoint, which`,
        `blocks writers until complete. Defaults to {bold minCheckpointPageCount * 10}.`,
        `Set to {bold 0} to disable RESTART checkpoints entirely.`,
        ``,
        `This setting is only relevant when replicating with litestream v3, and is ignored`,
        `when replicating with litestream v5.`,
      ],
    },

    forceCheckpointThresholdMB: {
      type: v.number().optional(() => 256),
      desc: [
        `The size of the WAL file at which to pause writes and explicitly initiate a`,
        `local litestream sync. This is a safeguard for the situation in which litestream's`,
        `background checkpoints continually defer to incoming writes (i.e. high write load).`,
        ``,
        `If the WAL size reaches the forced checkpoint threshold, writes pause for an`,
        `an explicit litestream checkpoint, providing a flow-control mechanism to ensure timely`,
        `backups and prevent runaway wal growth.`,
        ``,
        `Note that these checkpoints {italic can} be skipped if litestream is performing a`,
        `snapshot at the time (though snapshots are disabled by default). For such configurations,`,
        `the {bold ZERO_LITESTREAM_MAX_WAL_SIZE_MB} provides an emergency break to prevent`,
        `exceeding available disk space.`,
        ``,
        `Set this to 0 to disable and instead rely on the litestream's default {bold truncate-page-n}`,
        `emergency break.`,
        ``,
        `This feature is only enabled with {bold ZERO_LITESTREAM_BACKUP_USING_V5}.`,
      ],
    },

    maxWalSizeMB: {
      type: v.number().optional(() => 10240),
      desc: [
        `A fail-safe that pauses writes once the un-checkpointed WAL reaches this size,`,
        `resuming when litestream manages to checkpoint it. This bounds WAL growth (and`,
        `ultimately disk usage) whenever litestream cannot checkpoint — e.g. while it holds`,
        `the checkpoint lock for an in-progress snapshot — and serves as an alternative to`,
        `litestream's {bold truncate-page-n} emergency checkpoint, which would otherwise block`,
        `writes for a second "bounary" snapshot.`,
        ``,
        `Size this generously relative to available disk; it should rarely be hit, as`,
        `{bold ZERO_LITESTREAM_FORCE_CHECKPOINT_THRESHOLD_MB} keeps the WAL far smaller in`,
        `normal operation. Set to {bold 0} to disable.`,
        ``,
        `This feature is only enabled with {bold ZERO_LITESTREAM_BACKUP_USING_V5}.`,
      ],
    },

    /** @deprecated Only used for Litestream v0.3.x backups. */
    incrementalBackupIntervalMinutes: {
      type: v.number().optional(() => 15),
      hidden: true,
      desc: [
        `The interval between incremental v0.3.x backups of the replica. Shorter intervals`,
        `reduce the amount of change history that needs to be replayed when catching`,
        `up a new view-syncer, at the expense of increasing the number of files needed`,
        `to download for the initial litestream restore.`,
        ``,
        `Ignored for v0.5.x backups. Use {bold ZERO_LITESTREAM_INCREMENTAL_BACKUP_INTERVAL_SECONDS}`,
        `to configure v0.5.x backup frequency.`,
      ],
    },

    snapshotBackupIntervalHours: {
      type: v.number().optional(() => 12),
      desc: [
        `The interval between snapshot backups of the replica. Applies to both`,
        `litestream v3 and v5 backups.`,
        ``,
        `For v3, each snapshot makes a full copy of the database to a new litestream`,
        `generation. This improves restore time at the expense of bandwidth.`,
        `Applications with a large database and low write rate can increase this`,
        `interval to reduce network usage for backups (litestream defaults to 24 hours).`,
        ``,
        `For v5, continuous compaction already keeps restore times low, so snapshots`,
        `serve a different purpose: they keep every file a restore needs within about`,
        `one interval of age, so that lifecycle policies can clean up old backups.`,
        `v5 snapshots are built by compacting the existing backup files rather than`,
        `reading the replica, so they do not block WAL checkpoints.`,
      ],
    },

    incrementalBackupIntervalSeconds: {
      type: v.number().optional(() => 15),
      desc: [
        `The interval between incremental v5 backups of the replica. With litestream v5`,
        `the upstream change source is not ACKed until the corresponding changes have been`,
        `applied to the replica and backed up by litestream. As such, shorter intervals`,
        `incur a higher number of backup storage writes and files managed (e.g. in s3),`,
        `while longer intervals result requiring a larger buffer for changes upstream `,
        `(e.g. per-replication slot wal records). The default value of 15 seconds targets`,
        `an s3 API cost of ~$1/month (not counting storage costs).`,
        ``,
        `This option only applies to litestream v5 backups. For deprecated v0.3.x backups, use`,
        `{bold ZERO_LITESTREAM_INCREMENTAL_BACKUP_INTERVAL_MINUTES}.`,
      ],
    },

    restoreParallelism: {
      type: v.number().optional(() => 48),
      desc: [
        `The number of WAL files to download in parallel when performing the`,
        `initial restore of the replica from the backup.`,
      ],
    },

    multipartConcurrency: {
      type: v.number().optional(),
      desc: [
        `The number of parts (of size {bold --litestream-multipart-size} bytes)`,
        `to upload or download in parallel when backing up or restoring the snapshot.`,
        `Leave this unset to use 48, reduced as needed to keep the parts within`,
        `a quarter of the memory available to the container.`,
      ],
    },

    multipartSize: {
      type: v.number().optional(() => 16 * 1024 * 1024),
      desc: [
        `The size of each part when uploading or downloading the snapshot with`,
        `{bold --multipart-concurrency}. Note that up to {bold concurrency * size}`,
        `bytes of memory are used when backing up or restoring the snapshot.`,
      ],
    },
  },

  storageDBTmpDir: {
    type: v.string().optional(),
    desc: [
      `tmp directory for IVM operator storage. Leave unset to use os.tmpdir()`,
    ],
  },

  operatorStorageHeapProportion: {
    type: v
      .number()
      .assert(value => value >= 0 && value <= 1, 'must be between 0 and 1')
      .optional(() => 0.1),
    desc: [
      `The proportion of {bold --max-old-space-size} that the IVM operators`,
      `of the client groups of one sync worker may keep in memory. Past it,`,
      `the least recently used operators spill their state to the SQLite`,
      `operator storage in {bold storageDBTmpDir}. 0 keeps all operator state`,
      `in SQLite.`,
    ],
    hidden: true,
  },

  initialSync: {
    tableCopyWorkers: {
      type: v.number().optional(() => 5),
      desc: [
        `The number of parallel workers used to copy tables during initial sync.`,
        `Each worker uses a database connection and will buffer up to (approximately)`,
        `10 MB of table data in memory during initial sync. Increasing the number of`,
        `workers may improve initial sync speed; however, note that local disk throughput`,
        `(i.e. IOPS), upstream CPU, and network bandwidth may also be bottlenecks.`,
      ],
    },

    profileCopy: {
      type: v.boolean().optional(),
      hidden: true,
      desc: [
        `Takes a cpu profile during the copy phase initial-sync, storing it as a JSON file`,
        `initial-copy.cpuprofile in the tmp directory.`,
      ],
    },

    textCopy: {
      type: v.boolean().optional(() => false),
      desc: [
        `Use text-format COPY instead of binary COPY for initial sync and`,
        `backfill streaming. This is slower but can work around issues with`,
        `binary encoding of certain data types.`,
      ],
    },
  },

  shadowSync: {
    enabled: {
      type: v.boolean().optional(() => false),
      desc: [
        `Periodically exercises the initial-sync code path against a sample of`,
        `rows from every published table, writing to a throwaway SQLite database.`,
        `This acts as a canary: if the real initial-sync path ever breaks (schema`,
        `drift, PG version quirks, etc.), the shadow run fails before a customer`,
        `actually needs a full reset.`,
      ],
    },

    intervalHours: {
      type: v.number().optional(() => 12),
      desc: [
        `The interval between shadow initial-sync runs, in hours. The first`,
        `run fires within [2/3, 1) of this interval after startup, so the`,
        `canary completes at least once per task lifetime (the replication`,
        `manager is restarted every ~24h) while still jittering so a fleet`,
        `restart does not cause all tasks to canary simultaneously.`,
      ],
    },

    sampleRate: {
      type: v.number().optional(() => 0.1),
      desc: [
        `The BERNOULLI sampling rate for each table (0 < rate <= 1). A value of`,
        `1 disables sampling and copies all rows (still subject to`,
        `{bold max-rows-per-table}).`,
      ],
    },

    maxRowsPerTable: {
      type: v.number().optional(() => 10000),
      desc: [
        `The hard upper bound on rows copied per table per shadow run. Guards`,
        `against unexpectedly large tables consuming disk / upstream bandwidth.`,
      ],
    },
  },

  /** @deprecated */
  targetClientRowCount: {
    type: v.number().optional(() => 20_000),
    deprecated: [
      'This option is no longer used and will be removed in a future version.',
      'The client-side cache no longer enforces a row limit. Instead, TTL-based expiration',
      'automatically manages cache size to prevent unbounded growth.',
    ],
    hidden: true,
  },

  lazyStartup: {
    type: v.boolean().optional(() => false),
    desc: [
      'Delay starting the majority of zero-cache until first request.',
      '',
      'This is mainly intended to avoid connecting to Postgres replication stream',
      'until the first request is received, which can be useful i.e., for preview instances.',
      '',
      'Currently only supported in single-node mode.',
    ],
  },

  serverVersion: {
    type: v.string().optional(),
    desc: [`The version string outputted to logs when the server starts up.`],
  },

  enableTelemetry: {
    type: v.boolean().optional(() => true),
    desc: [
      `Set to false to opt out of telemetry collection.`,
      ``,
      `This helps us improve Zero by collecting anonymous usage data.`,
      `Setting the DO_NOT_TRACK environment variable also disables telemetry.`,
    ],
  },

  cloudEvent: {
    sink: {
      type: v.string().optional(),
      desc: [
        `URI of a CloudEvents sink. When set, ZeroEvents will be published to the sink`,
        `as the {bold data} field of CloudEvents. The {bold source} field of the CloudEvents`,
        `will be set to the {bold ZERO_TASK_ID}, along with any extension attributes specified`,
        `by {bold ZERO_CLOUD_EVENT_EXTENSION_OVERRIDES}.`,
        ``,
        `Set either this or {bold ZERO_CLOUD_EVENT_SINK_ENV}, not both.`,
      ],
    },

    sinkEnv: {
      type: v.string().optional(),
      desc: [
        `ENV variable containing a URI to a CloudEvents sink. When set, ZeroEvents`,
        `will be published to the sink as the {bold data} field of CloudEvents.`,
        `The {bold source} field of the CloudEvents will be set to the {bold ZERO_TASK_ID},`,
        `along with any extension attributes specified by the {bold ZERO_CLOUD_EVENT_EXTENSION_OVERRIDES_ENV}.`,
        ``,
        `This configuration is modeled to easily integrate with a knative K_SINK binding,`,
        `(i.e. https://github.com/knative/eventing/blob/main/docs/spec/sources.md#sinkbinding).`,
        `However, any CloudEvents sink can be used. To set the URI directly, use`,
        `{bold ZERO_CLOUD_EVENT_SINK} instead.`,
      ],
    },

    extensionOverrides: {
      type: v.string().optional(),
      desc: [
        `A JSON stringified object with an {bold extensions} field containing attributes`,
        `that should be added or overridden on outbound CloudEvents, in the format of a`,
        `knative K_CE_OVERRIDES value.`,
        ``,
        `Set either this or {bold ZERO_CLOUD_EVENT_EXTENSION_OVERRIDES_ENV}, not both.`,
      ],
    },

    extensionOverridesEnv: {
      type: v.string().optional(),
      desc: [
        `ENV variable containing a JSON stringified object with an {bold extensions} field`,
        `containing attributes that should be added or overridden on outbound CloudEvents.`,
        ``,
        `This configuration is modeled to easily integrate with a knative K_CE_OVERRIDES binding,`,
        `(i.e. https://github.com/knative/eventing/blob/main/docs/spec/sources.md#sinkbinding).`,
        `To set the object directly, use {bold ZERO_CLOUD_EVENT_EXTENSION_OVERRIDES} instead.`,
      ],
    },
  },
};

export type ZeroConfig = Config<typeof zeroOptions>;

let loadedConfig: Config<typeof zeroOptions> | undefined;

export function getZeroConfig(
  opts: Omit<ParseOptions, 'envNamePrefix'> = {},
): ZeroConfig {
  if (!loadedConfig || singleProcessMode()) {
    loadedConfig = parseOptions(zeroOptions, {
      envNamePrefix: ZERO_ENV_VAR_PREFIX,
      emitDeprecationWarnings: false, // overridden at the top level parse
      ...opts,
    });

    if (loadedConfig.queryHydrationStats) {
      runtimeDebugFlags.trackRowCountsVended = true;
    }
    // Every worker loads the config before connecting to a database, so this
    // is where pgClient() learns each database's TLS settings.
    configureDbTls(loadedConfig);
  }
  return loadedConfig;
}

/**
 * Parses only the log options, ignoring all other flags and environment
 * variables. For lightweight workers that need to set up logging but do not
 * need (or require) the rest of the zero config to be present or normalized.
 */
export function getLogConfig(
  opts: Omit<ParseOptions, 'envNamePrefix' | 'allowUnknown'> = {},
): Pick<ZeroConfig, 'log'> {
  return parseOptions(
    {log: logOptions},
    {
      envNamePrefix: ZERO_ENV_VAR_PREFIX,
      emitDeprecationWarnings: false,
      allowUnknown: true,
      ...opts,
    },
  );
}

/**
 * Same as {@link getZeroConfig}, with an additional check that the
 * config has already been normalized (i.e. by the top level server/runner).
 */
export function getNormalizedZeroConfig(
  opts: Omit<ParseOptions, 'envNamePrefix'> = {},
): NormalizedZeroConfig {
  const config = getZeroConfig(opts);
  assertNormalized(config);
  return config;
}

/**
 * Gets the server version from the config if provided. Otherwise it gets it
 * from the Zero package.json.
 */
export function getServerVersion(
  config: Pick<ZeroConfig, 'serverVersion'> | undefined,
): string {
  return config?.serverVersion ?? packageJson.version;
}

/**
 * The access that a password grants to zero-cache's protected endpoints.
 * `admin` grants access to all of them. `operator` grants access only to the
 * ones that cannot expose application data (see `--operator-password`).
 */
export type AdminAccess = 'admin' | 'operator';

/**
 * Returns whether `password` is the admin password. Endpoints that can expose
 * application data must use this, which never accepts the operator password.
 */
export function isAdminPasswordValid(
  lc: LogContext,
  config: Pick<NormalizedZeroConfig, 'adminPassword'>,
  password: string | undefined,
): boolean {
  return getAccess(lc, config, undefined, password) === 'admin';
}

/**
 * Returns the access that `password` grants, accepting either the admin
 * password or the operator password, or `undefined` if it grants none.
 *
 * Only endpoints that cannot expose application data may use this, and they
 * must not serve anything to `operator` access that `--operator-password`
 * documents as withheld.
 */
export function getOperatorAccess(
  lc: LogContext,
  config: Pick<NormalizedZeroConfig, 'adminPassword' | 'operatorPassword'>,
  password: string | undefined,
): AdminAccess | undefined {
  return getAccess(lc, config, config.operatorPassword, password);
}

function getAccess(
  lc: LogContext,
  {adminPassword}: Pick<NormalizedZeroConfig, 'adminPassword'>,
  operatorPassword: string | undefined,
  password: string | undefined,
): AdminAccess | undefined {
  // If development mode, password is optional
  // We use process.env.NODE_ENV === 'development' as a sign that we're in
  // development mode, rather than a custom env var like ZERO_DEVELOPMENT_MODE,
  // because NODE_ENV is more standard and is already used by many tools.
  // Note that if NODE_ENV is not set, we assume production mode.

  if (!password && !adminPassword && isDevelopmentMode()) {
    warnOnce(
      lc,
      'No admin password set; allowing access in development mode only',
    );
    return 'admin';
  }

  if (!adminPassword && !operatorPassword) {
    lc.warn?.('No admin password set; denying access');
    return undefined;
  }

  // Compare against both configured passwords (rather than stopping at the
  // first match) so that timing does not reveal which one matched.
  const isAdmin = passwordMatches(password, adminPassword);
  const isOperator = passwordMatches(password, operatorPassword);

  if (isAdmin) {
    lc.debug?.('Admin password accepted');
    return 'admin';
  }
  if (isOperator) {
    lc.debug?.('Operator password accepted');
    return 'operator';
  }
  lc.warn?.(
    operatorPassword
      ? 'Invalid admin or operator password'
      : 'Invalid admin password',
  );
  return undefined;
}

/**
 * Compares `password` with `expected` in constant time. Returns `false` when
 * no `expected` password is configured.
 */
export function passwordMatches(
  password: string | undefined,
  expected: string | undefined,
): boolean {
  if (!expected) {
    return false;
  }

  // Compare digests rather than the strings themselves: the digests always
  // have the same length, so timingSafeEqual runs for every password and the
  // comparison does not short-circuit on a length mismatch.
  return timingSafeEqual(sha256(password ?? ''), sha256(expected));
}

function sha256(value: string): Buffer {
  return createHash('sha256').update(value).digest();
}

let hasWarned = false;

function warnOnce(lc: LogContext, msg: string) {
  if (!hasWarned) {
    lc.warn?.(msg);
    hasWarned = true;
  }
}

// For testing purposes - reset the warning state
export function resetWarnOnceState() {
  hasWarned = false;
}
