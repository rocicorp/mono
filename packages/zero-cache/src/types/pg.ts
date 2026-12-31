import {Socket} from 'node:net';
import {
  PG_CONFIGURATION_LIMIT_EXCEEDED,
  PG_CONNECTION_DOES_NOT_EXIST,
  PG_CONNECTION_EXCEPTION,
  PG_CONNECTION_FAILURE,
  PG_INSUFFICIENT_PRIVILEGE,
  PG_INVALID_AUTHORIZATION_SPECIFICATION,
  PG_INVALID_CATALOG_NAME,
  PG_INVALID_PASSWORD,
  PG_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION,
  PG_TOO_MANY_CONNECTIONS,
} from '@drdgvhbh/postgres-error-codes';
import {PreciseDate} from '@google-cloud/precise-date';
import type {LogContext} from '@rocicorp/logger';
import postgres, {type Notice, type PostgresType} from 'postgres';
import {BigIntJSON, type JSONValue} from '../../../shared/src/bigint-json.ts';
import {randInt} from '../../../shared/src/rand.ts';
import {resolvePgTls} from '../db/tls/settings.ts';
import {
  countConnectionAttempts,
  registerDbHealthProbe,
  type DbRole,
} from '../observability/db-health.ts';
import {ConfigurationError} from './configuration-error.ts';
import {
  DATE,
  JSON,
  JSONB,
  NUMERIC,
  TIME,
  TIMESTAMP,
  TIMESTAMPTZ,
  TIMETZ,
} from './pg-types.ts';

// Matches: YEAR-MM-DD HH:MM:SS[.fraction][+-TZ[:MM[:SS]]][ BC]
const pgTimestampRe =
  /^(\d+)-(\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}(?:\.\d+)?)([+-]\d{1,2}(?::\d{2}){0,2})?(?: BC)?$/;

// Matches: YEAR-MM-DD[ BC]
const pgDateRe = /^(\d+)-(\d{2}-\d{2})(?: BC)?$/;

const MILLISECONDS_PER_DAY = 24 * 60 * 60 * 1000;
const MICROSECONDS_PER_DAY = BigInt(MILLISECONDS_PER_DAY) * 1000n;

// exported for testing.
export function timestampToFpMillis(timestamp: string): number {
  if (timestamp === 'infinity') return Infinity;
  if (timestamp === '-infinity') return -Infinity;
  const match = timestamp.match(pgTimestampRe);
  if (!match) {
    throw new Error(`Error parsing ${timestamp}`);
  }

  const [, yearStr, monthDay, time, tz] = match;
  const [isoYear, days] = pgYearToIsoYear(yearStr, timestamp.endsWith(' BC'));

  const [wholeSeconds, fraction = ''] = time.split('.');
  const millis = Date.parse(`${isoYear}-${monthDay}T${wholeSeconds}Z`);
  if (Number.isNaN(millis)) {
    throw new Error(`Error parsing ${timestamp}`);
  }
  let micros =
    BigInt(millis) * 1000n +
    BigInt(days) * MICROSECONDS_PER_DAY +
    BigInt(fraction.padEnd(6, '0').slice(0, 6));

  // Add back in the timezone offset. We passed local time as UTC,
  // so a positive offset means we need to subtract, and vice versa.
  if (tz) {
    const [hours, minutes = 0, seconds = 0] = tz.split(':').map(Number);
    const offset = Math.abs(hours) * 3600 + minutes * 60 + seconds;
    const offsetMicros = BigInt(offset) * 1_000_000n;
    micros = tz.startsWith('+') ? micros - offsetMicros : micros + offsetMicros;
  }
  return microsToFpMillis(micros);
}

/**
 * Converts whole microseconds since the Unix epoch to floating point
 * milliseconds, the representation of timestamps in the replica.
 */
export function microsToFpMillis(micros: bigint): number {
  return Number(micros) / 1000;
}

const DAYS_PER_400_YEARS = 146_097;

/**
 * Maps a Postgres year to a year from 0 to 399 with the same calendar, and the
 * days between the two. Date.parse() stops at year 275760, short of the range
 * of Postgres, but the calendar repeats every 400 years.
 */
function pgYearToIsoYear(
  pgYear: string,
  bc: boolean,
): [isoYear: string, days: number] {
  // Postgres: 1 BC = JS year 0, 2 BC = JS year -1, N BC = -(N-1)
  const year = bc ? 1 - Number(pgYear) : Number(pgYear);
  const periods = Math.floor(year / 400);
  return [
    String(year - periods * 400).padStart(4, '0'),
    periods * DAYS_PER_400_YEARS,
  ];
}

function serializeTimestamp(val: unknown): string {
  switch (typeof val) {
    case 'string':
      return val; // Let Postgres parse it
    case 'number': {
      if (Number.isInteger(val)) {
        return new PreciseDate(val).toISOString();
      }
      // Convert floating point to bigint nanoseconds.
      const nanoseconds =
        1_000_000n * BigInt(Math.trunc(val)) +
        BigInt(Math.trunc((val % 1) * 1e6));
      return new PreciseDate(nanoseconds).toISOString();
    }
    // Note: Don't support bigint inputs until we decide what the semantics are (e.g. micros vs nanos)
    // case 'bigint':
    //   return new PreciseDate(val).toISOString();
    default:
      if (val instanceof Date) {
        return val.toISOString();
      }
  }
  throw new Error(`Unsupported type "${typeof val}" for timestamp`);
}

function serializeTime(x: unknown, type: 'time' | 'timetz'): string {
  switch (typeof x) {
    case 'string':
      return x; // Let Postgres parse it
    case 'number':
      return millisecondsToPostgresTime(x);
  }
  throw new Error(`Unsupported type "${typeof x}" for ${type}`);
}

export function millisecondsToPostgresTime(milliseconds: number): string {
  if (milliseconds < 0) {
    throw new Error('Milliseconds cannot be negative');
  }

  if (milliseconds >= MILLISECONDS_PER_DAY) {
    throw new Error(
      `Milliseconds cannot exceed 24 hours (${MILLISECONDS_PER_DAY}ms)`,
    );
  }

  milliseconds = Math.floor(milliseconds); // Ensure it's an integer

  const totalSeconds = Math.floor(milliseconds / 1000);
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;
  const ms = milliseconds % 1000;

  return `${hours.toString().padStart(2, '0')}:${minutes.toString().padStart(2, '0')}:${seconds.toString().padStart(2, '0')}.${ms.toString().padStart(3, '0')}+00`;
}

// Matches HH:MM:SS[.ffffff], with an optional offset of +HH, +HH:MM or
// +HH:MM:SS (or -), e.g. 12:34:56.789+05:30 or 12:00:00-04:56:02.
const timeRegex =
  /^(\d{1,2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?(?:([+-])(\d{1,2})(?::(\d{2})(?::(\d{2}))?)?)?$/;

export function postgresTimeToMilliseconds(timeString: string): number {
  // Validate basic format
  if (!timeString || typeof timeString !== 'string') {
    throw new Error('Invalid time string: must be a non-empty string');
  }

  const match = timeString.match(timeRegex);

  if (!match) {
    throw new Error(
      `Invalid time format: "${timeString}". Expected HH:MM:SS[.mmm][+|-HH[:MM[:SS]]]`,
    );
  }

  // Extract components
  const hours = parseInt(match[1], 10);
  const minutes = parseInt(match[2], 10);
  const seconds = parseInt(match[3], 10);
  // Handle optional milliseconds, pad right with zeros if needed
  let milliseconds = 0;
  if (match[4]) {
    // Pad microseconds to 6 digits
    const msString = match[4].padEnd(6, '0');
    // slice milliseconds out of the microseconds
    // e.g. 123456 -> 123, 1234 -> 123,
    milliseconds = parseInt(msString.slice(0, 3), 10);
  }

  // Validate ranges
  if (hours < 0 || hours > 24) {
    throw new Error(
      `Invalid hours: ${hours}. Must be between 0 and 24 (24 means end of day)`,
    );
  }

  if (minutes < 0 || minutes >= 60) {
    throw new Error(`Invalid minutes: ${minutes}. Must be between 0 and 59`);
  }

  if (seconds < 0 || seconds >= 60) {
    throw new Error(`Invalid seconds: ${seconds}. Must be between 0 and 59`);
  }

  if (milliseconds < 0 || milliseconds >= 1000) {
    throw new Error(
      `Invalid milliseconds: ${milliseconds}. Must be between 0 and 999`,
    );
  }

  // Special case: PostgreSQL allows 24:00:00 to represent end of day
  if (hours === 24 && (minutes !== 0 || seconds !== 0 || milliseconds !== 0)) {
    throw new Error(
      'Invalid time: when hours is 24, minutes, seconds, and milliseconds must be 0',
    );
  }

  // Calculate total milliseconds
  let totalMs =
    hours * 3600000 + minutes * 60000 + seconds * 1000 + milliseconds;

  // Timezone Offset
  if (match[5]) {
    const sign = match[5] === '+' ? 1 : -1;
    const tzHours = parseInt(match[6], 10);
    const tzMinutes = match[7] ? parseInt(match[7], 10) : 0;
    const tzSeconds = match[8] ? parseInt(match[8], 10) : 0;
    const offsetMs =
      sign * (tzHours * 3600000 + tzMinutes * 60000 + tzSeconds * 1000);
    totalMs -= offsetMs;
  }

  // Normalize to 0-24h only if outside valid range
  if (totalMs > MILLISECONDS_PER_DAY || totalMs < 0) {
    return (
      ((totalMs % MILLISECONDS_PER_DAY) + MILLISECONDS_PER_DAY) %
      MILLISECONDS_PER_DAY
    );
  }

  return totalMs;
}

function dateToUTCMidnight(date: string): number {
  if (date === 'infinity') return Infinity;
  if (date === '-infinity') return -Infinity;
  const match = date.match(pgDateRe);
  if (!match) {
    // Another DateStyle, which UPSTREAM_SESSION_SETTINGS rules out.
    throw new Error('Error parsing a date that is not in the ISO DateStyle');
  }
  const [, yearStr, monthDay] = match;
  const [isoYear, days] = pgYearToIsoYear(yearStr, date.endsWith(' BC'));
  const millis = Date.parse(`${isoYear}-${monthDay}T00:00:00Z`);
  // Sums whole days, which are exact. The result may exceed 2^53 and be rounded.
  return (millis / MILLISECONDS_PER_DAY + days) * MILLISECONDS_PER_DAY;
}

/**
 * The (javascript) types of objects that can be returned by our configured
 * Postgres clients. For initial-sync, these comes from the postgres.js client:
 *
 * https://github.com/porsager/postgres/blob/master/src/types.js
 *
 * and for the replication stream these come from the the node-postgres client:
 *
 * https://github.com/brianc/node-pg-types/blob/master/lib/textParsers.js
 */
export type PostgresValueType = JSONValue | Uint8Array;

export type TypeOptions = {
  /**
   * Sends strings directly as JSON values (i.e. without JSON stringification).
   * The application is responsible for ensuring that string inputs for JSON
   * columns are already stringified. Other data types (e.g. objects) will
   * still be stringified by the pg client.
   */
  sendStringAsJson?: boolean;

  /**
   * Reads `json` and `jsonb` values with `JSON.parse()`, so that every number is
   * a JavaScript number, including an integer beyond the safe range, which
   * would otherwise be a `bigint`, and which this rounds instead. Use it only
   * for data that holds no such integers, like the CVR, where every number came
   * from a client or from a row sent to one.
   *
   * This matters for `jsonb`, which does not keep the form a number was written
   * in: `1e+19` comes back as digits, which look the same as an int8.
   */
  plainJSON?: boolean | undefined;
};

/**
 * Configures types for the Postgres.js client library (`postgres`).
 *
 * @param jsonAsString Keep JSON / JSONB values as strings instead of parsing.
 */
export const postgresTypeConfig = ({
  sendStringAsJson,
  plainJSON,
}: TypeOptions = {}) => ({
  // Type the type IDs as `number` so that Typescript doesn't complain about
  // referencing external types during type inference.
  types: {
    bigint: postgres.BigInt,
    json: {
      to: JSON,
      from: [JSON, JSONB],
      serialize: sendStringAsJson
        ? (x: unknown) => (typeof x === 'string' ? x : BigIntJSON.stringify(x))
        : BigIntJSON.stringify,
      parse: plainJSON ? globalThis.JSON.parse : BigIntJSON.parse,
    },
    // Timestamps are converted to PreciseDate objects.
    timestamp: {
      to: TIMESTAMP,
      from: [TIMESTAMP, TIMESTAMPTZ],
      serialize: serializeTimestamp,
      parse: timestampToFpMillis,
    },
    // Times are converted as strings
    time: {
      to: TIME,
      from: [TIME, TIMETZ],
      serialize: (x: unknown) => serializeTime(x, 'time'),
      parse: postgresTimeToMilliseconds,
    },

    timetz: {
      to: TIMETZ,
      from: [TIME, TIMETZ],
      serialize: (x: unknown) => serializeTime(x, 'timetz'),
      parse: postgresTimeToMilliseconds,
    },

    // The DATE type is stored directly as the PG normalized date string.
    date: {
      to: DATE,
      from: [DATE],
      serialize: (x: string | Date) =>
        (x instanceof Date ? x : new Date(x)).toISOString(),
      parse: dateToUTCMidnight,
    },
    // Returns a `js` number which can lose precision for large numbers.
    // JS number is 53 bits so this should generally not occur.
    // An API will be provided for users to override this type.
    numeric: {
      to: NUMERIC,
      from: [NUMERIC],
      serialize: (x: number) => String(x), // pg expects a string
      parse: (x: string | number) => Number(x),
    },
  },
});

/**
 * Startup settings for the connections that read upstream values for the
 * replica, which override any that the upstream database or role sets. The
 * text Postgres writes for some types depends on them: a lower
 * `extra_float_digits` rounds floats, the parsers in
 * {@link postgresTypeConfig} only read dates and timestamps in the ISO
 * `DateStyle`, and the bytea parser of postgres.js only reads hex. These are
 * the defaults. `extra_float_digits = 1` writes the shortest text that reads
 * back as the same float.
 */
export const UPSTREAM_SESSION_SETTINGS = {
  ['extra_float_digits']: '1',
  ['DateStyle']: 'ISO',
  ['bytea_output']: 'hex',
};

export type PostgresDB = postgres.Sql<{
  bigint: bigint;
  json: JSONValue;
}>;

export type PostgresTransaction = postgres.TransactionSql<{
  bigint: bigint;
  json: JSONValue;
}>;

// Guards against half-open TCP connections, which otherwise hang the pool
// indefinitely: a proxy can keep the client-facing socket alive (ACKing TCP
// keepalives) after its backend is gone, so no 'close' or 'error' event ever
// fires and statements like BEGIN / COMMIT await forever.
// See https://github.com/porsager/postgres/issues/1089.
//
// If no bytes are read or written for this long, the socket is reset, which
// rejects all in-flight queries and lets the pool recover. Wire activity
// resets the timer, so streaming operations (e.g. COPY) are safe, but
// statements that legitimately compute silently for longer (e.g. index
// builds in migrations) must raise this. Settable as an emergency measure
// (0 disables); deliberately not exposed as a server option.
const SOCKET_INACTIVITY_TIMEOUT_MS = parseInt(
  process.env.ZERO_PG_SOCKET_INACTIVITY_TIMEOUT ?? '120000',
);

// How long a connection attempt to one address may take before the next
// address is tried. Node's default of 250 ms is less than one SYN
// retransmission, and when no other address is reachable (e.g. an IPv6
// address from a pod without an IPv6 route), a single delayed SYN fails the
// connection with an AggregateError [ETIMEDOUT].
const CONNECT_ATTEMPT_TIMEOUT_MS = 5000;

type SocketFactoryOptions = {
  host: string[];
  port: number[];
  path?: string | false;
};

/**
 * Creates the custom socket factory passed to postgres.js via its (untyped)
 * `socket` option. postgres.js does not call `connect()` on custom sockets,
 * and its TLS upgrade reads `socket.host` for the SNI servername, so the
 * factory must handle both itself.
 *
 * Note: unlike postgres.js's internal socket, reconnects do not rotate
 * through multiple hosts; multi-host URIs are not used by the zero-cache.
 *
 * Exported for testing.
 */
export function inactivityTimeoutSocket(
  lc: LogContext,
  timeoutMs = SOCKET_INACTIVITY_TIMEOUT_MS,
  // When > 0, enables OS-level TCP keepalive probes with this initial delay.
  // Unlike the inactivity watchdog, keepalive distinguishes an idle-but-alive
  // connection from a dead one (the OS tears down the socket only when probes
  // go unanswered), so it does not false-positive on connections that are
  // legitimately idle for long stretches -- e.g. a backfill COPY stream that
  // this process deliberately back-pressures. It does NOT catch a proxy that
  // ACKs keepalives after its backend is gone (the case the watchdog guards);
  // callers that disable the watchdog (timeoutMs = 0) in favor of keepalive
  // accept that residual risk. Keepalive is a socket option, not a listener,
  // so it survives postgres.js's removeAllListeners() on TLS upgrade.
  keepAliveMs = 0,
) {
  return (options: SocketFactoryOptions): Socket => {
    const socket = new Socket();
    if (keepAliveMs > 0) {
      socket.setKeepAlive(true, keepAliveMs);
    }
    const target = options.path
      ? options.path
      : `${options.host[0]}:${options.port[0]}`;
    if (timeoutMs > 0) {
      // socket.setTimeout() cannot be used here: it registers its callback
      // as a 'timeout' event listener, and postgres.js removes all listeners
      // from the raw socket when upgrading it to TLS (removeAllListeners()
      // in secure()), which would silently disarm the watchdog on every TLS
      // connection. An interval is not a socket listener, so it survives the
      // upgrade, and encrypted traffic still flows through this raw socket,
      // advancing its byte counters.
      //
      // The counters are sampled once per timeout period, so a half-open
      // socket is reset after one to two timeout periods of inactivity.
      let lastActivity = -1;
      const watchdog = setInterval(() => {
        if (socket.destroyed) {
          clearInterval(watchdog);
          return;
        }
        const activity = socket.bytesRead + socket.bytesWritten;
        if (activity === lastActivity) {
          lc.warn?.(
            `resetting connection to ${target} after ${timeoutMs} ms of inactivity ` +
              `(likely half-open); in-flight queries will be rejected`,
          );
          clearInterval(watchdog);
          socket.resetAndDestroy();
        } else {
          lastActivity = activity;
        }
      }, timeoutMs);
      watchdog.unref();
      // Best-effort cleanup; removed on TLS upgrade, in which case the
      // destroyed check above clears the (unref'ed) interval instead.
      socket.once('close', () => clearInterval(watchdog));
    }
    if (options.path) {
      socket.connect(options.path);
    } else {
      const [host] = options.host;
      const [port] = options.port;
      socket.connect({
        host,
        port,
        autoSelectFamilyAttemptTimeout: CONNECT_ATTEMPT_TIMEOUT_MS,
      });
      // Read by postgres.js for the TLS SNI servername.
      Object.assign(socket, {host, port});
    }
    return socket;
  };
}

type PgClientOptions = postgres.Options<{
  bigint: PostgresType<bigint>;
  json: PostgresType<JSONValue>;
}> & {
  /**
   * How to detect a dead ("half-open") connection:
   *  - `'inactivity-timeout'` (default): reset the socket after
   *    {@link SOCKET_INACTIVITY_TIMEOUT_MS} of no read/write activity. Catches
   *    proxy-level half-opens, but false-positives on connections that are
   *    legitimately idle for long stretches.
   *  - `'keepalive'`: disable the inactivity watchdog and rely on OS TCP
   *    keepalive probes instead. Use for connections that are expected to sit
   *    idle under back-pressure (e.g. the backfill COPY stream), where the
   *    watchdog would reset a perfectly healthy connection.
   */
  liveness?: 'inactivity-timeout' | 'keepalive';
  /**
   * What the connection is for. Each connection attempt is counted in
   * `zero.db.connection_attempts` under this role (with Zero's
   * postgres.js patch), as are connections that copy this client's options
   * (e.g. replication sessions).
   */
  role?: DbRole;
  /**
   * Probe this pool's health periodically (see startDbHealthProbes()). Set
   * on one long-lived pool per role. Requires `role`.
   */
  healthProbe?: boolean;
};

// The arguments that clients were created with by pgClient(), for
// keepaliveClient().
const clientArgs = new WeakMap<PostgresDB, Parameters<typeof pgClient>>();

export function pgClient(
  lc: LogContext,
  connectionURI: string,
  // A descriptive name for the code that is making the connection, so that we
  // can debug things like deadlocks.
  applicationName: string,
  options?: PgClientOptions,
  opts?: TypeOptions,
): PostgresDB {
  const args: Parameters<typeof pgClient> = [
    lc,
    connectionURI,
    applicationName,
    options,
    opts,
  ];
  applicationName = `zero-${applicationName}`;

  // Postgres carries row values in the `detail`, `hint`, `where` and
  // `internal_query` fields -- e.g. a unique violation reports
  // `Key (email)=(someone@example.com) already exists` in `detail`. Forward
  // only the severity, SQLSTATE and schema location; never the Notice itself.
  // The text is logged as `noticeMessage` because a `message` field would be
  // clobbered by the log line's own message ("pg notice").
  const safeNotice = (n: Notice) => ({
    severity: n.severity,
    code: n.code,
    noticeMessage: n.message,
    schema: n.schema_name,
    table: n.table_name,
    column: n.column_name,
    constraint: n.constraint_name,
    routine: n.routine,
  });

  const onnotice = (n: Notice) => {
    // https://www.postgresql.org/docs/current/plpgsql-errors-and-messages.html#PLPGSQL-STATEMENTS-RAISE
    switch (n.severity) {
      case 'NOTICE':
        return; // silenced
      case 'DEBUG':
        lc.debug?.('pg notice', safeNotice(n));
        return;
      case 'WARNING':
        lc.warn?.('pg notice', safeNotice(n));
        return;
      case 'EXCEPTION':
        lc.error?.('pg notice', safeNotice(n));
        return;
      case 'LOG':
      case 'INFO':
      default:
        lc.info?.('pg notice', safeNotice(n));
    }
  };
  // See resolvePgTls() for how the URL's sslmode, the configured TLS options
  // and --db-tls-verify combine.
  const {ssl} = resolvePgTls(connectionURI);

  // Set connections to expire between 5 and 10 minutes to free up state on PG.
  const maxLifetimeSeconds = randInt(5 * 60, 10 * 60);
  const {
    liveness = 'inactivity-timeout',
    role,
    healthProbe = false,
    ...pgOptions
  } = options ?? {};
  const providedConnection = pgOptions.connection ?? {};

  // postgres.js supports a custom socket factory via the `socket` option,
  // but it is missing from its type declarations, hence the untyped spread.
  const socketLc = lc.withContext('appName', applicationName);
  const socketFactory = {
    socket:
      liveness === 'keepalive'
        ? // Disable the inactivity watchdog and use TCP keepalive instead.
          inactivityTimeoutSocket(socketLc, 0, 60_000)
        : inactivityTimeoutSocket(socketLc),
  };

  const db = postgres(connectionURI, {
    ...postgresTypeConfig(opts),
    onnotice,
    ...(role ? {onconnect: countConnectionAttempts(role)} : {}),
    ['max_lifetime']: maxLifetimeSeconds,
    // Close idle connections cleanly before the socket inactivity timer
    // (which cannot distinguish an idle pool connection from a hung query)
    // resets them. Keep it above the database health probe interval
    // (ZERO_DB_HEALTH_PROBE_INTERVAL_MS, 45 s by default), so that a probe
    // reuses a pooled connection instead of opening a new one each time, and
    // below SOCKET_INACTIVITY_TIMEOUT_MS (120 s).
    ['idle_timeout']: 60,
    ssl,
    ...socketFactory,
    ...pgOptions,
    connection: {
      ...providedConnection,
      ['application_name']: applicationName,
    },
  });
  if (role && healthProbe) {
    registerDbHealthProbe(role, db);
  }
  clientArgs.set(db, args);
  return db;
}

/**
 * Creates a single-connection client with the connection settings of `db`,
 * for statements that send nothing for longer than the socket inactivity
 * timeout, e.g. `CREATE INDEX CONCURRENTLY`. It uses TCP keepalive rather than
 * the inactivity watchdog (see `liveness`), and is not health probed. The
 * caller must end() it.
 *
 * Its connection has no max lifetime. When the lifetime of a connection that
 * is reserved (e.g. to hold a session-level lock) expires, postgres.js only
 * ends it at its next ReadyForQuery after it is released, which an idle
 * connection never gets, so end() would never resolve.
 *
 * Returns `undefined` if `db` was not created by {@link pgClient}.
 */
export function keepaliveClient(
  db: PostgresDB,
  applicationName: string,
): PostgresDB | undefined {
  const args = clientArgs.get(db);
  if (!args) {
    return undefined;
  }
  const [lc, connectionURI, dbAppName, options, opts] = args;
  return pgClient(
    lc,
    connectionURI,
    `${dbAppName}-${applicationName}`,
    {
      ...options,
      max: 1,
      ['max_lifetime']: null,
      liveness: 'keepalive',
      healthProbe: false,
    },
    opts,
  );
}

export async function connectPgClient(
  ...args: Parameters<typeof pgClient>
): Promise<PostgresDB> {
  const db = pgClient(...args);
  try {
    await db`SELECT 1`.simple().execute();
    return db;
  } catch (e) {
    // The caller never gets the pool, so nothing else can end it (e.g. when
    // the caller retries).
    void db.end().catch(() => {});
    if (isPostgresConfigError(e)) {
      throw new ConfigurationError(
        'Unable to connect to Postgres. Check your database configuration.',
        {cause: e},
      );
    }
    throw e;
  }
}

/**
 * Disables any statement_timeout for the current transaction. By default,
 * Postgres does not impose a statement timeout, but some users and providers
 * set one at the database level (even though it is explicitly discouraged by
 * the Postgres documentation).
 *
 * Zero logic in particular often does not fit into the category of general
 * application logic; for potentially long-running operations like migrations
 * and background cleanup, the statement timeout should be disabled to prevent
 * these operations from timing out.
 */
export function disableStatementTimeout(sql: PostgresTransaction) {
  void sql`SET LOCAL statement_timeout = 0;`.execute().catch(() => {});
}

export function isPostgresError(e: unknown, ...codes: [string, ...string[]]) {
  return e instanceof postgres.PostgresError && codes.includes(e.code);
}

function isPostgresStartupConnectionError(e: unknown) {
  if (!(e instanceof Error) || !('code' in e)) {
    return false;
  }
  const {code} = e;
  // postgres.js throws plain Error instances for connection failures that
  // happen before Postgres can return a SQLSTATE. These are still startup
  // configuration problems for Zero: wrong host/port, unreachable DB, DNS,
  // TLS certificate mismatch, etc.
  return (
    typeof code === 'string' &&
    [
      'CONNECT_TIMEOUT',
      'ECONNREFUSED',
      'ECONNRESET',
      'EHOSTUNREACH',
      'ENETUNREACH',
      'ENOTFOUND',
      'EAI_AGAIN',
      'ETIMEDOUT',
      'ERR_TLS_CERT_ALTNAME_INVALID',
      'SELF_SIGNED_CERT_IN_CHAIN',
      'DEPTH_ZERO_SELF_SIGNED_CERT',
      'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
      'UNABLE_TO_GET_ISSUER_CERT_LOCALLY',
      'CERT_HAS_EXPIRED',
    ].includes(code)
  );
}

export function isPostgresConfigError(e: unknown) {
  return (
    isPostgresStartupConnectionError(e) ||
    isPostgresError(
      e,
      PG_CONNECTION_EXCEPTION,
      PG_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION,
      PG_CONNECTION_DOES_NOT_EXIST,
      PG_CONNECTION_FAILURE,
      PG_INVALID_AUTHORIZATION_SPECIFICATION,
      PG_INVALID_PASSWORD,
      PG_INVALID_CATALOG_NAME,
      PG_INSUFFICIENT_PRIVILEGE,
      PG_TOO_MANY_CONNECTIONS,
      PG_CONFIGURATION_LIMIT_EXCEEDED,
    )
  );
}
