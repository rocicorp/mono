import {randomUUID} from 'node:crypto';
import type {LogContext} from '@rocicorp/logger';
import {logOptions} from '../../../otel/src/log-options.ts';
import type {Config} from '../../../shared/src/options.ts';
import {
  appOptions,
  getServerVersion,
  zeroOptions,
} from '../config/zero-config.ts';
import {
  checkDbTls,
  dbTlsCheckCode,
  type DbTlsCheckCode,
  type DbTlsCheckResult,
  type DbTlsOutcome,
} from '../db/tls/check.ts';
import {
  makeDbTlsState,
  resolvePgTls,
  type DbTlsState,
  type ResolvedPgTls,
} from '../db/tls/settings.ts';
import {createReplicationSlot} from '../services/change-source/pg/replication-slots.ts';
import {
  pgClient,
  type PostgresDB,
  type PostgresTransaction,
} from '../types/pg.ts';
import {id} from '../types/sql.ts';
import {orTimeoutWith} from '../types/timeout.ts';

/**
 * The options that `zero-db-check` reads: the subset of zero-cache's that
 * decide how it connects to its databases, so that the check sees exactly what
 * zero-cache would run with.
 */
export const dbCheckOptions = {
  app: {
    publications: appOptions.publications,
  },

  upstream: {
    db: zeroOptions.upstream.db,
    type: zeroOptions.upstream.type,
    tlsCa: zeroOptions.upstream.tlsCa,
    tlsServername: zeroOptions.upstream.tlsServername,
  },

  cvr: {
    db: zeroOptions.cvr.db,
    tlsCa: zeroOptions.cvr.tlsCa,
    tlsServername: zeroOptions.cvr.tlsServername,
  },

  dbTlsVerify: zeroOptions.dbTlsVerify,

  log: {level: logOptions.level, format: logOptions.format},
};

export type DbCheckConfig = Config<typeof dbCheckOptions>;

/**
 * The version of {@link DbCheckReport}. Fields are only ever added, so readers
 * should ignore the ones they don't know; this changes only if one has to be
 * removed or changed.
 */
export const DB_CHECK_REPORT_VERSION = 1;

/**
 * What `zero-db-check` found about the databases in a zero-cache config. It
 * reports facts, not verdicts: what to require of them is up to the caller.
 */
export type DbCheckReport = {
  readonly version: typeof DB_CHECK_REPORT_VERSION;
  /** The version of zero-cache that ran the check. */
  readonly zeroVersion: string;
  readonly roles: {
    readonly upstream: DbRoleReport;
    /** The CVR database, which is the upstream database if not configured. */
    readonly cvr: DbRoleReport;
  };
};

export type DbRoleReport = {
  readonly host: string;
  readonly port: number;
  /** Absent with `--db-tls-verify=off`, as zero-cache doesn't check then. */
  readonly tls?: DbTlsFacts | undefined;
  readonly connection: ConnectionFacts;
  /** The upstream database's replication facts, if it connected. */
  readonly replication?: ReplicationFacts | undefined;
};

/** zero-cache's startup TLS check, as it logs it. */
export type DbTlsFacts = {
  readonly code: DbTlsCheckCode;
  readonly outcome: DbTlsOutcome;
  /** Whether zero-cache's connections verify the certificate. */
  readonly connectionsVerify: boolean;
  /** What makes them verify it, if they do. */
  readonly verifiedBy?: ResolvedPgTls['verifiedBy'];
  /** The hostname that the certificate must match. */
  readonly servername: string;
  /** The known provider that the servername belongs to. */
  readonly provider?: string | undefined;
  readonly sslmode?: string | undefined;
  /** Why the certificate doesn't verify, or the check failed. */
  readonly error?: string | undefined;
  readonly tlsVersion?: string | undefined;
  readonly cipher?: string | undefined;
  readonly keyExchange?: string | undefined;
};

/** An error, by its SQLSTATE or Node error code where there is one. */
export type ErrorFacts = {
  readonly code?: string | undefined;
  readonly message: string;
};

export type ConnectionFacts =
  | {readonly ok: true; readonly server: ServerFacts}
  | {readonly ok: false; readonly error: ErrorFacts};

export type ServerFacts = {
  /** `server_version`, e.g. `16.4`. */
  readonly version: string;
  /** `server_version_num`, e.g. `160004`. */
  readonly versionNum: number;
  /** Whether the server is a read replica. */
  readonly inRecovery: boolean;
  /** Identifies the cluster; absent if the user may not read it. */
  readonly systemIdentifier?: string | undefined;
  readonly walLevel: string;
  readonly maxConnections: number;
  readonly superuserReservedConnections: number;
  /** `reserved_connections` (Postgres 16 and later), or 0. */
  readonly reservedConnections: number;
  /** Client connections open when checked, including the check's own. */
  readonly connectionsInUse: number;
  readonly user: {
    readonly name: string;
    readonly superuser: boolean;
    readonly replication: boolean;
  };
};

/**
 * Whether something zero-cache does with the upstream database works. Probes
 * that change the database do so in a transaction that is rolled back, or
 * with a temporary replication slot, so they leave nothing behind.
 */
export type ProbeFacts =
  | {readonly result: 'pass'}
  | {readonly result: 'fail'; readonly error: ErrorFacts}
  | {readonly result: 'skipped'};

export type PublicationFacts = {
  readonly name: string;
  readonly exists: boolean;
  /** The operations it publishes, if it exists. */
  readonly publishes?: {
    readonly insert: boolean;
    readonly update: boolean;
    readonly delete: boolean;
    readonly truncate: boolean;
  };
};

export type ReplicationFacts = {
  /** Opening a replication connection (`IDENTIFY_SYSTEM`). */
  readonly replicationConnection: ProbeFacts;
  /**
   * Creating a (temporary) replication slot and reading from its exported
   * snapshot in another connection, as the initial sync does. This fails
   * through poolers that don't keep a session's snapshot.
   */
  readonly snapshotExport: ProbeFacts;
  /** The configured publications (`--app-publications`). */
  readonly publications: readonly PublicationFacts[];
  /** Creating a schema, a table and a publication for it, as for zero's metadata. */
  readonly createPublication: ProbeFacts;
  /**
   * Creating a publication for the `public` schema, which zero does when no
   * publications are configured. Skipped when they are.
   */
  readonly createSchemaPublication: ProbeFacts;
  /** Creating an event trigger, which zero uses to detect schema changes. */
  readonly createEventTrigger: ProbeFacts;
  /**
   * Whether event triggers fire for `ALTER PUBLICATION`, which some providers
   * suppress. Skipped if event triggers can't be created.
   */
  readonly eventTriggerFiresOnAlterPublication: ProbeFacts;
};

const CONNECT_TIMEOUT_SECONDS = 10;
const STATEMENT_TIMEOUT_MS = 10_000;
/** Probes give up rather than queue behind the database's own work. */
const LOCK_TIMEOUT_MS = 2_000;
const SLOT_LOCK_TIMEOUT_MS = 9_000;
const SLOT_TIMEOUT_MS = 10_000;
const TIMED_OUT = Symbol('timed-out');
const ROLLBACK = Symbol('rollback');
const IPV6_BRACKETS = /^\[(.*)\]$/;

/**
 * Checks the databases in `cfg` as zero-cache would connect to them: whether
 * their certificates verify, whether they accept connections, what they are,
 * and whether the upstream database supports what zero-cache does with it.
 *
 * Throws only if the config is invalid (e.g. conflicting TLS options for one
 * server) or has a custom upstream, which isn't a database; everything found
 * about the databases is in the report.
 */
export async function checkDatabases(
  lc: LogContext,
  cfg: DbCheckConfig,
): Promise<DbCheckReport> {
  if (cfg.upstream.type !== 'pg') {
    throw new Error(
      `zero-db-check checks Postgres upstreams, not --upstream-type=${cfg.upstream.type}`,
    );
  }
  const tlsState = makeDbTlsState(cfg);
  const urls = dbUrls(cfg);
  const [tlsResults, upstream, cvr] = await Promise.all([
    checkDbTls(
      lc,
      [
        {role: 'upstream', url: urls.upstream},
        {role: 'cvr', url: urls.cvr},
      ],
      {tlsState},
    ),
    checkConnection(lc, 'upstream', urls.upstream, tlsState, {
      publications: cfg.app.publications,
    }),
    checkConnection(lc, 'cvr', urls.cvr, tlsState),
  ]);
  const tlsOf = (role: 'upstream' | 'cvr') => {
    const r = tlsResults.find(r => r.roles.includes(role));
    return r && tlsFacts(r);
  };
  return {
    version: DB_CHECK_REPORT_VERSION,
    zeroVersion: getServerVersion(undefined),
    roles: {
      upstream: {
        ...hostPort(urls.upstream),
        tls: tlsOf('upstream'),
        ...upstream,
      },
      cvr: {...hostPort(urls.cvr), tls: tlsOf('cvr'), ...cvr},
    },
  };
}

function tlsFacts(r: DbTlsCheckResult): DbTlsFacts {
  return {
    code: dbTlsCheckCode(r),
    outcome: r.outcome,
    connectionsVerify: r.connectionsVerify,
    servername: r.servername,
    ...(r.verifiedBy ? {verifiedBy: r.verifiedBy} : {}),
    ...(r.provider ? {provider: r.provider} : {}),
    ...(r.sslmode ? {sslmode: r.sslmode} : {}),
    ...(r.error ? {error: r.error} : {}),
    ...(r.tlsVersion ? {tlsVersion: r.tlsVersion} : {}),
    ...(r.cipher ? {cipher: r.cipher} : {}),
    ...(r.keyExchange ? {keyExchange: r.keyExchange} : {}),
  };
}

/** The URLs that zero-cache connects to for each role. */
export function dbUrls(cfg: DbCheckConfig): {upstream: string; cvr: string} {
  return {upstream: cfg.upstream.db, cvr: cfg.cvr.db ?? cfg.upstream.db};
}

export function hostPort(url: string): {host: string; port: number} {
  const {hostname, port} = new URL(url);
  return {
    host: hostname.replace(IPV6_BRACKETS, '$1'),
    port: Number(port || 5432),
  };
}

async function checkConnection(
  lc: LogContext,
  role: 'upstream' | 'cvr',
  url: string,
  tlsState: DbTlsState,
  upstream?: {publications: readonly string[]},
): Promise<Pick<DbRoleReport, 'connection' | 'replication'>> {
  // How zero-cache would connect, whatever this process's own TLS settings.
  const {ssl} = resolvePgTls(url, tlsState);
  const sql = pgClient(lc, url, `db-check-${role}`, {
    ssl,
    max: 4,
    ['connect_timeout']: CONNECT_TIMEOUT_SECONDS,
  });
  try {
    let server: ServerFacts;
    try {
      server = await serverFacts(sql);
    } catch (e) {
      return {connection: {ok: false, error: errorFacts(e)}};
    }
    return {
      connection: {ok: true, server},
      ...(upstream
        ? {
            replication: await replicationFacts(
              lc,
              url,
              ssl,
              sql,
              upstream.publications,
            ),
          }
        : {}),
    };
  } finally {
    await sql.end({timeout: 1});
  }
}

async function serverFacts(sql: PostgresDB): Promise<ServerFacts> {
  const [row] = await sql<
    (Omit<ServerFacts, 'user' | 'systemIdentifier'> & {
      userName: string;
      superuser: boolean;
      replication: boolean;
    })[]
  >`
    SELECT current_setting('server_version') AS "version",
           current_setting('server_version_num')::int AS "versionNum",
           pg_is_in_recovery() AS "inRecovery",
           current_setting('wal_level') AS "walLevel",
           current_setting('max_connections')::int AS "maxConnections",
           current_setting('superuser_reserved_connections')::int
             AS "superuserReservedConnections",
           coalesce(nullif(current_setting('reserved_connections', true), ''),
                    '0')::int AS "reservedConnections",
           (SELECT count(*)::int FROM pg_stat_activity
             WHERE backend_type = 'client backend') AS "connectionsInUse",
           current_user AS "userName",
           r.rolsuper AS "superuser",
           r.rolreplication AS "replication"
      FROM pg_roles r WHERE r.rolname = current_user`;
  const {userName, superuser, replication, ...server} = row;
  let systemIdentifier: string | undefined;
  try {
    // Restricted on some providers.
    [{systemIdentifier}] = await sql<{systemIdentifier: string}[]>`
      SELECT system_identifier::text AS "systemIdentifier"
        FROM pg_control_system()`;
  } catch {
    systemIdentifier = undefined;
  }
  return {
    ...server,
    ...(systemIdentifier ? {systemIdentifier} : {}),
    user: {name: userName, superuser, replication},
  };
}

async function replicationFacts(
  lc: LogContext,
  url: string,
  ssl: ResolvedPgTls['ssl'],
  sql: PostgresDB,
  publications: readonly string[],
): Promise<ReplicationFacts> {
  const [
    session,
    publicationFacts,
    createPublication,
    createSchemaPublication,
    eventTriggers,
  ] = await Promise.all([
    replicationSessionFacts(lc, url, ssl, sql),
    configuredPublications(sql, publications),
    probe(() =>
      rolledBack(sql, async tx => {
        const schema = probeName();
        await tx.unsafe(`CREATE SCHEMA ${id(schema)}`);
        await tx.unsafe(
          `CREATE TABLE ${id(schema)}."metadata" (id int PRIMARY KEY)`,
        );
        await tx.unsafe(
          `CREATE PUBLICATION ${id(probeName())}
             FOR TABLE ${id(schema)}."metadata"`,
        );
      }),
    ),
    publications.length > 0
      ? skipped()
      : probe(() =>
          rolledBack(sql, tx =>
            tx.unsafe(
              `CREATE PUBLICATION ${id(probeName())}
                 FOR TABLES IN SCHEMA public
                 WITH (publish_via_partition_root = true)`,
            ),
          ),
        ),
    eventTriggerFacts(sql),
  ]);
  return {
    ...session,
    publications: publicationFacts,
    createPublication,
    createSchemaPublication,
    ...eventTriggers,
  };
}

async function replicationSessionFacts(
  lc: LogContext,
  url: string,
  ssl: ResolvedPgTls['ssl'],
  sql: PostgresDB,
): Promise<Pick<ReplicationFacts, 'replicationConnection' | 'snapshotExport'>> {
  const session = pgClient(lc, url, 'db-check-replication', {
    ssl,
    max: 1,
    ['fetch_types']: false,
    ['connect_timeout']: CONNECT_TIMEOUT_SECONDS,
    connection: {replication: 'database'},
  });
  try {
    const replicationConnection = await probe(async () => {
      await session.unsafe('IDENTIFY_SYSTEM');
    });
    if (replicationConnection.result !== 'pass') {
      return {replicationConnection, snapshotExport: skipped()};
    }
    const snapshotExport = await probe(async () => {
      // Temporary, so that it is dropped when the session ends, however the
      // probe ends.
      const slot = await orTimeoutWith(
        createReplicationSlot(lc, session, {
          slotName: probeName(),
          temporary: true,
          lockTimeout: SLOT_LOCK_TIMEOUT_MS,
        }),
        SLOT_TIMEOUT_MS,
        TIMED_OUT,
      );
      if (slot === TIMED_OUT) {
        throw new Error(
          `timed out after ${SLOT_TIMEOUT_MS} ms creating a replication slot`,
        );
      }
      await sql.begin('READ ONLY ISOLATION LEVEL REPEATABLE READ', async tx => {
        await tx
          .unsafe(`SET TRANSACTION SNAPSHOT '${slot.snapshot_name}'`)
          .simple();
        const stream = await tx.unsafe('COPY (SELECT 1) TO STDOUT').readable();
        for await (const _ of stream) {
          // Drain it.
        }
      });
    });
    return {replicationConnection, snapshotExport};
  } finally {
    await session.end({timeout: 0});
  }
}

async function configuredPublications(
  sql: PostgresDB,
  publications: readonly string[],
): Promise<PublicationFacts[]> {
  if (publications.length === 0) {
    return [];
  }
  const rows = await sql<
    {
      name: string;
      insert: boolean;
      update: boolean;
      delete: boolean;
      truncate: boolean;
    }[]
  >`
    SELECT pubname AS "name", pubinsert AS "insert", pubupdate AS "update",
           pubdelete AS "delete", pubtruncate AS "truncate"
      FROM pg_publication WHERE pubname IN ${sql(publications)}`;
  const found = new Map(rows.map(({name, ...publishes}) => [name, publishes]));
  return publications.map(name => {
    const publishes = found.get(name);
    return publishes ? {name, exists: true, publishes} : {name, exists: false};
  });
}

async function eventTriggerFacts(
  sql: PostgresDB,
): Promise<
  Pick<
    ReplicationFacts,
    'createEventTrigger' | 'eventTriggerFiresOnAlterPublication'
  >
> {
  const createEventTrigger = await probe(() =>
    rolledBack(sql, async tx => {
      const schema = id(probeName());
      await tx.unsafe(`CREATE SCHEMA ${schema}`);
      await tx.unsafe(
        `CREATE FUNCTION ${schema}."noop"() RETURNS event_trigger
           LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$`,
      );
      await tx.unsafe(
        `CREATE EVENT TRIGGER ${id(probeName())} ON ddl_command_end
           EXECUTE FUNCTION ${schema}."noop"()`,
      );
    }),
  );
  if (createEventTrigger.result !== 'pass') {
    return {createEventTrigger, eventTriggerFiresOnAlterPublication: skipped()};
  }
  const eventTriggerFiresOnAlterPublication = await probe(() =>
    rolledBack(sql, async tx => {
      const schema = id(probeName());
      await tx.unsafe(`CREATE SCHEMA ${schema}`);
      await tx.unsafe(`CREATE TABLE ${schema}."fired" (tag text)`);
      await tx.unsafe(`CREATE TABLE ${schema}."a" (id int PRIMARY KEY)`);
      await tx.unsafe(`CREATE TABLE ${schema}."b" (id int PRIMARY KEY)`);
      await tx.unsafe(
        `CREATE FUNCTION ${schema}."record"() RETURNS event_trigger
           LANGUAGE plpgsql AS $$
           BEGIN INSERT INTO ${schema}."fired" VALUES (tg_tag); END $$`,
      );
      await tx.unsafe(
        `CREATE EVENT TRIGGER ${id(probeName())} ON ddl_command_end
           WHEN TAG IN ('ALTER PUBLICATION')
           EXECUTE FUNCTION ${schema}."record"()`,
      );
      const publication = id(probeName());
      await tx.unsafe(
        `CREATE PUBLICATION ${publication} FOR TABLE ${schema}."a"`,
      );
      await tx.unsafe(
        `ALTER PUBLICATION ${publication} ADD TABLE ${schema}."b"`,
      );
      const [{fired}] = await tx.unsafe<{fired: number}[]>(
        `SELECT count(*)::int AS "fired" FROM ${schema}."fired"`,
      );
      if (fired === 0) {
        throw new Error('the event trigger did not fire for ALTER PUBLICATION');
      }
    }),
  );
  return {createEventTrigger, eventTriggerFiresOnAlterPublication};
}

/** Runs `fn` in a transaction that is always rolled back. */
async function rolledBack(
  sql: PostgresDB,
  fn: (tx: PostgresTransaction) => Promise<unknown>,
): Promise<void> {
  try {
    await sql.begin(async tx => {
      await tx.unsafe(`SET LOCAL lock_timeout = ${LOCK_TIMEOUT_MS}`);
      await tx.unsafe(`SET LOCAL statement_timeout = ${STATEMENT_TIMEOUT_MS}`);
      await fn(tx);
      throw ROLLBACK;
    });
  } catch (e) {
    if (e !== ROLLBACK) {
      throw e;
    }
  }
}

async function probe(fn: () => Promise<unknown>): Promise<ProbeFacts> {
  try {
    await fn();
    return {result: 'pass'};
  } catch (e) {
    return {result: 'fail', error: errorFacts(e)};
  }
}

function skipped(): ProbeFacts {
  return {result: 'skipped'};
}

/** A name for a probe's object: lower case, so that it needs no quoting. */
function probeName(): string {
  return `zero_db_check_${randomUUID().replaceAll('-', '')}`;
}

function errorFacts(e: unknown): ErrorFacts {
  if (e instanceof Error) {
    const {code} = e as {code?: unknown};
    return {
      ...(typeof code === 'string' ? {code} : {}),
      message: e.message,
    };
  }
  return {message: String(e)};
}
