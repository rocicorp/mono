import type {LogContext} from '@rocicorp/logger';
import type {PostgresDB} from '../types/pg.ts';
import {getOrCreateCounter} from './metrics.ts';

/**
 * The databases zero-cache uses, by what it uses them for. CVR and change DB
 * default to the upstream URL, but are reported separately.
 */
export type DbRole =
  // The replication-manager's upstream connections: the replication stream,
  // initial sync, backfill, and the change source's own queries.
  | 'upstream-replication'
  // The view-syncer's upstream connections for CRUD mutations.
  | 'upstream-mutations'
  | 'cvr'
  | 'change';

// Error codes reported as-is in the `code` attribute: the ones that say why a
// database can't be used. Anything else reports as `other`, which bounds the
// attribute's cardinality.
const REPORTED_CODES: ReadonlySet<string> = new Set([
  // Postgres SQLSTATEs
  '08000', // connection_exception
  '08001', // sqlclient_unable_to_establish_sqlconnection
  '08003', // connection_does_not_exist
  '08004', // sqlserver_rejected_establishment_of_sqlconnection
  '08006', // connection_failure
  '28000', // invalid_authorization_specification
  '28P01', // invalid_password
  '3D000', // invalid_catalog_name
  '42501', // insufficient_privilege
  '53300', // too_many_connections
  '53400', // configuration_limit_exceeded
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now (starting up, shutting down, recovering)
  // Node and postgres.js errors before Postgres can answer
  'CONNECT_TIMEOUT',
  'CONNECTION_CLOSED',
  'ECONNREFUSED',
  'ECONNRESET',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENOTFOUND',
  'EAI_AGAIN',
  'ETIMEDOUT',
  'EPIPE',
  'ERR_TLS_CERT_ALTNAME_INVALID',
  'SELF_SIGNED_CERT_IN_CHAIN',
  'DEPTH_ZERO_SELF_SIGNED_CERT',
  'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
  'UNABLE_TO_GET_ISSUER_CERT_LOCALLY',
  'CERT_HAS_EXPIRED',
]);

// Ended by zero-cache itself (e.g. a pool shutting down): not a failure.
const OWN_ENDINGS: ReadonlySet<string> = new Set([
  'CONNECTION_DESTROYED',
  'CONNECTION_ENDED',
]);

/**
 * The `code` attribute for a failure, or undefined if the error is not a
 * failure of the database (zero-cache ended the connection itself).
 */
export function dbFailureCode(err: unknown): string | undefined {
  const code =
    typeof err === 'object' && err !== null && 'code' in err
      ? err.code
      : undefined;
  if (typeof code === 'string' && OWN_ENDINGS.has(code)) {
    return undefined;
  }
  return typeof code === 'string' && REPORTED_CODES.has(code) ? code : 'other';
}

function connectionAttempts() {
  return getOrCreateCounter('db', 'connection_attempts', {
    description:
      'Attempts to open a connection to a database, by role, result ' +
      '(success or failure) and, for failures, the error code.',
  });
}

function probes() {
  return getOrCreateCounter('db', 'probes', {
    description:
      'Periodic health probes (SELECT 1) of each database role, by result ' +
      '(success or failure) and, for failures, the error code.',
  });
}

// The errors that ended a counted connection attempt, so that callers can tell
// a database that can't be connected to from a failure on a working
// connection.
const attemptFailures = new WeakSet<object>();

const MAX_CAUSE_DEPTH = 8;

/**
 * The `onconnect` hook (added by Zero's postgres.js patch) that counts the
 * outcome of each connection attempt for `role`.
 */
export function countConnectionAttempts(
  role: DbRole,
): (err: Error | null) => void {
  return err => {
    if (err === null) {
      connectionAttempts().add(1, {role, result: 'success'});
      return;
    }
    const code = dbFailureCode(err);
    if (code !== undefined) {
      connectionAttempts().add(1, {role, result: 'failure', code});
      attemptFailures.add(err);
    }
  };
}

/**
 * Whether `err`, or an error in its `cause` chain, ended a connection attempt
 * counted as a failure in `zero.db.connection_attempts`: the database refused
 * or couldn't be reached, as opposed to a query failing on a working
 * connection. Always false without Zero's postgres.js patch, which provides
 * the hook.
 */
export function isConnectionAttemptFailure(err: unknown): boolean {
  let current = err;
  for (
    let depth = 0;
    depth < MAX_CAUSE_DEPTH && typeof current === 'object' && current !== null;
    depth++
  ) {
    if (attemptFailures.has(current)) {
      return true;
    }
    current = (current as {cause?: unknown}).cause;
  }
  return false;
}

/**
 * Probes one long-lived pool per role, per process, so that an idle stack
 * still reports the health of its databases. A probe runs on a connection the
 * pool already holds, so it exercises the same credentials, pooler and limits
 * as real traffic, and keeps that connection from closing idle.
 */
class DbHealthProbes {
  readonly #targets = new Map<DbRole, PostgresDB>();
  readonly #inFlight = new Set<DbRole>();
  #lc: LogContext | undefined;
  #intervalMs = 0;
  #timer: ReturnType<typeof setInterval> | undefined;

  start(lc: LogContext, intervalMs: number) {
    this.stop();
    this.#lc = lc.withContext('component', 'db-health-probes');
    this.#intervalMs = intervalMs;
    if (intervalMs <= 0) {
      return;
    }
    for (const [role, db] of this.#targets) {
      this.#checkIdleTimeout(role, db);
    }
    this.#timer = setInterval(() => void this.probeAll(), intervalMs);
    // Probes must never keep the process alive.
    this.#timer.unref?.();
  }

  stop() {
    clearInterval(this.#timer);
    this.#timer = undefined;
  }

  /**
   * The last pool registered for a role is the one probed, so a pool that
   * replaces an ended one is probed even if no probe has yet noticed the end.
   */
  register(role: DbRole, db: PostgresDB) {
    this.#targets.set(role, db);
    if (this.#timer) {
      this.#checkIdleTimeout(role, db);
    }
  }

  async probeAll() {
    await Promise.all(
      Array.from(this.#targets, ([role, db]) => this.#probe(role, db)),
    );
  }

  async #probe(role: DbRole, db: PostgresDB) {
    // A probe stuck on a hung connection is reset by the socket inactivity
    // watchdog; don't stack more behind it meanwhile.
    if (this.#inFlight.has(role)) {
      return;
    }
    this.#inFlight.add(role);
    try {
      await db`SELECT 1`.simple().execute();
      probes().add(1, {role, result: 'success'});
    } catch (e) {
      const code = dbFailureCode(e);
      if (code === undefined) {
        // The pool was ended: stop probing it, unless it has already been
        // replaced.
        if (this.#targets.get(role) === db) {
          this.#targets.delete(role);
        }
      } else {
        probes().add(1, {role, result: 'failure', code});
      }
    } finally {
      this.#inFlight.delete(role);
    }
  }

  // A probe keeps a pooled connection open only if it runs before the pool's
  // idle_timeout closes it. Otherwise every probe opens a new connection,
  // which some poolers bill or rate-limit.
  #checkIdleTimeout(role: DbRole, db: PostgresDB) {
    const idleTimeoutS = (db.options as {idle_timeout?: number | null})
      .idle_timeout;
    if (
      typeof idleTimeoutS === 'number' &&
      idleTimeoutS > 0 &&
      this.#intervalMs >= idleTimeoutS * 1000
    ) {
      this.#lc?.warn?.(
        `The database health probe interval (${this.#intervalMs} ms) is not ` +
          `shorter than the ${role} pool's idle timeout (${idleTimeoutS} s), ` +
          `so each probe will open a new connection. Lower ` +
          `ZERO_DB_HEALTH_PROBE_INTERVAL_MS, or set it to 0 to disable probes.`,
      );
    }
  }
}

const dbHealthProbes = new DbHealthProbes();

/**
 * Starts probing the pools registered with {@link registerDbHealthProbe}
 * every `intervalMs` (from `ZERO_DB_HEALTH_PROBE_INTERVAL_MS`). 0 or less
 * disables probes. Call once per process.
 */
export function startDbHealthProbes(lc: LogContext, intervalMs: number) {
  dbHealthProbes.start(lc, intervalMs);
}

export function registerDbHealthProbe(role: DbRole, db: PostgresDB) {
  dbHealthProbes.register(role, db);
}

// Exported for testing.
export {DbHealthProbes};
