import {Readable} from 'node:stream';
import {
  PG_ADMIN_SHUTDOWN,
  PG_OBJECT_IN_USE,
  PG_OBJECT_NOT_IN_PREREQUISITE_STATE,
} from '@drdgvhbh/postgres-error-codes';
import type {LogContext} from '@rocicorp/logger';
import {defu} from 'defu';
import postgres, {type Options, type PostgresType} from 'postgres';
import {sleep} from '../../../../../../shared/src/sleep.ts';
import {getTypeParsers} from '../../../../db/pg-type-parser.ts';
import {getOrCreateHistogram} from '../../../../observability/metrics.ts';
import type {SlotKeeperConfig} from '../../../../server/slot-keeper.ts';
import {SLOT_KEEPER_URL} from '../../../../server/worker-urls.ts';
import {type PostgresDB} from '../../../../types/pg.ts';
import {childWorker, type Worker} from '../../../../types/processes.ts';
import {id, lit} from '../../../../types/sql.ts';
import {pipe, type Sink, type Source} from '../../../../types/streams.ts';
import {Subscription} from '../../../../types/subscription.ts';
import {AutoResetSignal} from '../../../change-streamer/schema/tables.ts';
import {fromBigInt, toBigInt, type LSN} from '../lsn.ts';
import {PgoutputParser} from './pgoutput-parser.ts';
import type {Message} from './pgoutput.types.ts';

export const DEFAULT_RETRIES_IF_REPLICATION_SLOT_ACTIVE = 5;

export type StreamMessage = [
  lsn: bigint,
  Message | {tag: 'keepalive'; shouldRespond: boolean},
];

// Expose the `queued` variable of the Subscription to allow
// the change-source to determine if there are more messages
// immediately available.
type SourceWithPendingQueue<T> = Source<T> & {
  queued: number;
};

export function createReplicationSessionFor(
  db: PostgresDB,
  applicationName: string,
) {
  return postgres(
    defu(
      {
        max: 1,
        ['fetch_types']: false, // Necessary for the streaming protocol
        ['idle_timeout']: null,
        ['max_lifetime']: null as unknown as number,
        connection: {
          ['application_name']: applicationName,
          replication: 'database', // https://www.postgresql.org/docs/current/protocol-replication.html
        },
      },
      // ParsedOptions are technically compatible with Options, but happen
      // to not be typed that way. The postgres.js author does an equivalent
      // merge of ParsedOptions and Options here:
      // https://github.com/porsager/postgres/blob/089214e85c23c90cf142d47fb30bd03f42874984/src/subscribe.js#L13
      db.options as unknown as Options<Record<string, PostgresType>>,
    ),
  );
}

export async function subscribe(
  lc: LogContext,
  db: PostgresDB,
  slot: string,
  publications: string[],
  lsn: bigint,
  retriesIfReplicationSlotActive = DEFAULT_RETRIES_IF_REPLICATION_SLOT_ACTIVE,
  applicationName = 'zero-replicator',
  inboundTimeoutOverrideMs?: number | undefined,
): Promise<{
  messages: SourceWithPendingQueue<StreamMessage>;
  acks: Sink<bigint>;
}> {
  const session = createReplicationSessionFor(db, applicationName);

  // Postgres will send keepalives before timing out a wal_sender. It is possible that
  // these keepalives are not received if there is back-pressure in the replication
  // stream. To keep the connection alive, explicitly send keepalives if none have been
  // sent within the last 75% of the wal_sender_timeout.
  //
  // https://www.postgresql.org/docs/current/runtime-config-replication.html#GUC-WAL-SENDER-TIMEOUT
  const [{walSenderTimeoutMs}] = await session<
    {walSenderTimeoutMs: number}[]
  >`SELECT EXTRACT(EPOCH FROM (setting || unit)::interval) * 1000 
        AS "walSenderTimeoutMs" FROM pg_settings
        WHERE name = 'wal_sender_timeout'`.simple();
  const {
    enabled: livenessEnabled,
    manualKeepaliveTimeout,
    inboundTimeoutMs,
    timerIntervalMs,
  } = computeLivenessTimings(walSenderTimeoutMs, inboundTimeoutOverrideMs);
  lc.info?.(
    livenessEnabled
      ? `wal_sender_timeout: ${walSenderTimeoutMs}ms. ` +
          `Ensuring manual keepalives at least every ${manualKeepaliveTimeout}ms. ` +
          `Inbound timeout: ${inboundTimeoutMs}ms` +
          (inboundTimeoutMs === walSenderTimeoutMs * 2
            ? ''
            : ' (configured override)')
      : `wal_sender_timeout is disabled (0); skipping manual keepalives and ` +
          `inbound liveness detection.`,
  );

  const decode = await InitialDecodeTracker.start(lc, session, slot, lsn);
  const [readable, writable] = await startReplicationStream(
    lc,
    session,
    slot,
    publications,
    lsn,
    retriesIfReplicationSlotActive + 1,
  );

  let lastAckTime = Date.now();
  function sendAck(lsn: bigint) {
    writable.write(makeAck(lsn));
    lastAckTime = Date.now();
  }

  // Tear down the readable to force a reconnect if the inbound half of the
  // connection goes silent (our outbound acks keep flowing into the void,
  // neither side errors, and the change-source would otherwise sit there
  // forever). See computeLivenessTimings for the derivation of these
  // thresholds — and why the whole timer is disabled when wal_sender_timeout
  // is 0.
  let lastReceivedTime = Date.now();

  const livenessTimer = livenessEnabled
    ? setInterval(() => {
        const now = Date.now();
        if (now - lastAckTime > manualKeepaliveTimeout) {
          sendAck(0n);
          lc.debug?.(`sent manual keepalive`);
        }
        const sinceLastReceived = now - lastReceivedTime;
        const {resetWindow, timedOut} = evaluateInboundLiveness({
          sinceLastReceived,
          inboundTimeoutMs,
          queued: messages.queued,
        });
        if (resetWindow) {
          // Downstream back-pressure is preventing us from consuming (and thus
          // receiving) upstream messages. Keep the inbound window fresh so that
          // when the backlog finally drains we grant a full inboundTimeoutMs
          // before concluding the connection is dead — otherwise a long stall
          // would leave lastReceivedTime stale and fire this watchdog on the
          // first post-drain tick, tearing down a healthy connection.
          lastReceivedTime = now;
        } else if (timedOut && !readable.destroyed) {
          lc.warn?.(
            `no message received from ${db.options.host} in ${sinceLastReceived}ms ` +
              `(> inbound timeout ${inboundTimeoutMs}ms). Destroying ` +
              `replication stream to force reconnect.`,
          );
          readable.destroy(
            new Error(
              `replication stream inbound timeout after ${sinceLastReceived}ms`,
            ),
          );
        }
      }, timerIntervalMs)
    : undefined;

  let destroyed = false;
  const typeParsers = await getTypeParsers(db, {returnJsonAsString: true});
  const parser = new PgoutputParser(typeParsers);
  const messages = Subscription.create<StreamMessage>({
    cleanup: () => {
      destroyed = true;
      readable.destroyed || readable.destroy();
      clearInterval(livenessTimer);
      return session.end();
    },
  });

  readable.once(
    'close',
    () =>
      // Only log a warning if the stream was not manually closed.
      destroyed || lc.warn?.(`replication stream closed by ${db.options.host}`),
  );
  readable.once(
    'error',
    e =>
      // Don't log the shutdown signal. This is the expected way for upstream
      // to close the connection (and will be logged downstream).
      (e instanceof postgres.PostgresError && e.code === PG_ADMIN_SHUTDOWN) ||
      lc.warn?.(`error from ${db.options.host}`, e),
  );

  pipe({
    source: readable,
    sink: messages,
    parse: buffer => {
      lastReceivedTime = Date.now();
      const msg = parseStreamMessage(lc, buffer, parser);
      if (msg) {
        decode.observe(msg, lastReceivedTime);
      }
      return msg;
    },
    // Allow a small buffer of messages to be queued in the subscription so
    // that the change-source loop can check the queue to determine if more
    // messages are immediately available.
    bufferMessages: 5,
  });

  return {
    messages,
    acks: {push: sendAck},
  };
}

const INITIAL_DECODE_HISTOGRAM_BOUNDARIES_S = [
  0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1200, 2400, 3600, 7200,
];

function initialDecodeHistogram() {
  return getOrCreateHistogram('replication', 'stream_initial_decode', {
    description:
      'Time from START_REPLICATION until upstream has decoded the WAL ' +
      "between the slot's restart_lsn and the start of the stream",
    unit: 's',
    bucketBoundaries: INITIAL_DECODE_HISTOGRAM_BOUNDARIES_S,
  });
}

/**
 * Measures how long upstream takes to decode the WAL between the slot's
 * `restart_lsn` and the start of the stream, during which the stream
 * delivers nothing but keepalives. This span can be large, e.g. for a slot
 * that was created (or last acked) long before the requested start LSN.
 *
 * The walsender streams from `max(lsn, confirmed_flush_lsn)`, but must
 * decode from `restart_lsn` to rebuild its transaction state. The decode is
 * considered complete upon the first message at or past the start:
 * * any XLogData message, since only transactions committed after the
 *   start are sent, or
 * * a keepalive at or past the start. Keepalives report the decoding
 *   position, except for the first one of the stream, which reports the
 *   slot's `confirmed_flush_lsn` and is thus ignored if it is at or past the
 *   start.
 *
 * Note that on an idle upstream, a walsender whose start is already
 * confirmed may not send a keepalive until other WAL is written or the
 * periodic keepalive (`wal_sender_timeout / 2`) is due, so the measured
 * time is an upper bound when completed by a keepalive.
 */
export class InitialDecodeTracker {
  static async start(
    lc: LogContext,
    session: postgres.Sql,
    slot: string,
    lsn: bigint,
  ): Promise<InitialDecodeTracker> {
    let restartLSN: bigint | undefined;
    let confirmedFlushLSN: bigint | undefined;
    try {
      // Replication sessions only support the simple query protocol, so the
      // slot name is inlined as a literal.
      const [row] = await session
        .unsafe<{restartLSN: LSN | null; confirmedFlushLSN: LSN | null}[]>(
          `SELECT restart_lsn AS "restartLSN",
                  confirmed_flush_lsn AS "confirmedFlushLSN"
             FROM pg_replication_slots
             WHERE slot_name = ${lit(slot)}`,
        )
        .simple();
      restartLSN = row?.restartLSN ? toBigInt(row.restartLSN) : undefined;
      confirmedFlushLSN = row?.confirmedFlushLSN
        ? toBigInt(row.confirmedFlushLSN)
        : undefined;
    } catch (e) {
      lc.warn?.(`unable to read position of replication slot ${slot}`, e);
    }
    return new InitialDecodeTracker(
      lc,
      lsn,
      restartLSN,
      confirmedFlushLSN,
      Date.now(),
    );
  }

  readonly #lc: LogContext;
  readonly #start: bigint;
  readonly #restartLSN: bigint | undefined;
  readonly #confirmedFlushLSN: bigint | undefined;
  readonly #startTime: number;
  #first = true;
  #done = false;

  constructor(
    lc: LogContext,
    lsn: bigint,
    restartLSN: bigint | undefined,
    confirmedFlushLSN: bigint | undefined,
    startTime: number,
  ) {
    // The walsender silently starts at confirmed_flush_lsn if the
    // requested lsn is behind it.
    this.#start =
      confirmedFlushLSN !== undefined && confirmedFlushLSN > lsn
        ? confirmedFlushLSN
        : lsn;
    this.#lc = lc.withContext('decodeStart', fromBigInt(this.#start));
    this.#restartLSN = restartLSN;
    this.#confirmedFlushLSN = confirmedFlushLSN;
    this.#startTime = startTime;

    if (restartLSN !== undefined) {
      this.#lc.info?.(
        `decoding ${this.#start - restartLSN} bytes of WAL from ` +
          `restart_lsn ${fromBigInt(restartLSN)} to the start of the stream`,
      );
    }
  }

  /**
   * Observes a received message, returning the elapsed decode time (ms) if
   * this message completed the initial decode.
   */
  observe([lsn, msg]: StreamMessage, now: number): number | undefined {
    if (this.#done) {
      return undefined;
    }
    const first = this.#first;
    this.#first = false;
    if (msg.tag === 'keepalive') {
      if (
        lsn < this.#start ||
        (first && lsn === this.#confirmedFlushLSN) // reports confirmed_flush
      ) {
        return undefined;
      }
    }
    this.#done = true;
    const elapsed = now - this.#startTime;
    initialDecodeHistogram().recordMs(elapsed);
    this.#lc.info?.(
      `upstream decoded the WAL to the start of the stream in ` +
        `${elapsed} ms (${msg.tag} at ${fromBigInt(lsn)}` +
        (this.#restartLSN === undefined
          ? ')'
          : `, ${this.#start - this.#restartLSN} bytes from restart_lsn)`),
      {elapsed},
    );
    return elapsed;
  }
}

/**
 * Derives the timings for the replication liveness timer from the server's
 * `wal_sender_timeout` (in milliseconds).
 *
 * Postgres treats `wal_sender_timeout = 0` as "disabled": it will neither
 * terminate an idle wal sender nor emit the periodic keepalives it otherwise
 * sends at roughly `wal_sender_timeout / 2`. Every timing below is derived from
 * that interval, so a disabled timeout disables the liveness machinery entirely
 * (`enabled: false`). Otherwise the derived thresholds would all collapse to 0,
 * inverting the intended meaning: the inbound watchdog would fire on the very
 * first tick and destroy the stream, while the timer itself would busy-spin at
 * a 0ms interval — together producing a continuous reconnect storm.
 *
 * An `inboundTimeoutOverrideMs` (when positive) replaces the default
 * `2x wal_sender_timeout` inbound threshold. The two timeouts protect
 * different parties with asymmetric false-positive costs: `wal_sender_timeout`
 * is the server reaping dead clients (a false positive there costs a cheap
 * reconnect), while the inbound watchdog tears down the stream and replays the
 * in-flight transaction — expensive, and self-defeating when the wal sender is
 * legitimately silent for long stretches (e.g. decoding through WAL from
 * unpublished tables, or assembling a large transaction that pgoutput only
 * sends at commit). Operators who don't own the server setting (e.g. managed
 * or operator-provisioned Postgres with an aggressive cluster-wide
 * `wal_sender_timeout`) can widen the client-side fuse independently.
 *
 * The override has no effect when `wal_sender_timeout` is disabled (0): the
 * server then sends no periodic keepalives, so inbound silence is normal even
 * on an idle healthy connection and any silence-based watchdog would
 * false-positive.
 *
 * https://www.postgresql.org/docs/current/runtime-config-replication.html#GUC-WAL-SENDER-TIMEOUT
 */
export function computeLivenessTimings(
  walSenderTimeoutMs: number,
  inboundTimeoutOverrideMs?: number | undefined,
): {
  enabled: boolean;
  manualKeepaliveTimeout: number;
  inboundTimeoutMs: number;
  timerIntervalMs: number;
} {
  // Guard with `!(x > 0)` so that 0, negative, and NaN values all disable the
  // timer rather than producing degenerate (zero / NaN) thresholds.
  if (!(walSenderTimeoutMs > 0)) {
    return {
      enabled: false,
      manualKeepaliveTimeout: 0,
      inboundTimeoutMs: 0,
      timerIntervalMs: 0,
    };
  }
  // Send a manual keepalive if nothing has been sent in the last 75% of the
  // wal_sender_timeout, so Postgres never times us out under back-pressure.
  const manualKeepaliveTimeout = Math.floor(walSenderTimeoutMs * 0.75);
  return {
    enabled: true,
    manualKeepaliveTimeout,
    // Force a reconnect after 2x wal_sender_timeout — i.e. two consecutive
    // missed keepalives — without any inbound message, to avoid spurious
    // reconnects from a single delayed keepalive (PG scheduling jitter under
    // load, our own event-loop stalls, etc.). A 0 / negative / NaN override
    // falls back to the default rather than degenerating the threshold.
    inboundTimeoutMs:
      inboundTimeoutOverrideMs !== undefined && inboundTimeoutOverrideMs > 0
        ? inboundTimeoutOverrideMs
        : walSenderTimeoutMs * 2,
    // Poll at 1/5th of the manual keepalive interval.
    timerIntervalMs: manualKeepaliveTimeout / 5,
  };
}

/**
 * Pure decision for the inbound-liveness watchdog, given the time since the
 * last inbound message, the timeout threshold, and the number of messages
 * currently queued downstream (see {@link SourceWithPendingQueue.queued}).
 *
 * A non-empty downstream queue means we have received data we haven't yet
 * consumed: the reason we aren't receiving *more* is our own back-pressure, not
 * upstream silence. In that case we `resetWindow` (treat the backlog as
 * liveness evidence) rather than counting the stall against the connection.
 * This both suppresses false timeouts during back-pressure and — crucially —
 * keeps `lastReceivedTime` fresh so the drain transition (queue emptying after
 * a long stall) doesn't fire the watchdog against a stale timestamp on the very
 * next tick.
 *
 * Only when the queue is empty (consumption has caught up, so reading — and
 * thus keepalives — should be flowing again) does an over-threshold gap
 * indicate a genuinely dead inbound half.
 */
export function evaluateInboundLiveness({
  sinceLastReceived,
  inboundTimeoutMs,
  queued,
}: {
  sinceLastReceived: number;
  inboundTimeoutMs: number;
  queued: number;
}): {resetWindow: boolean; timedOut: boolean} {
  if (queued > 0) {
    return {resetWindow: true, timedOut: false};
  }
  return {resetWindow: false, timedOut: sinceLastReceived > inboundTimeoutMs};
}

/**
 * Formats publication names for the START_REPLICATION command.
 * The replication protocol expects format: publication_names 'pub1,pub2'
 * Each name is escaped to handle any quotes that may have passed validation.
 */
function formatPublicationNames(publications: string[]): string {
  // lit() returns 'escaped_name' with surrounding quotes
  // We strip the quotes since the outer quotes are in the template
  return publications.map(p => lit(p).slice(1, -1)).join(',');
}

export async function startReplicationStream(
  lc: LogContext,
  session: postgres.Sql,
  slot: string,
  publications: string[],
  lsn: bigint,
  maxAttempts: number = DEFAULT_RETRIES_IF_REPLICATION_SLOT_ACTIVE + 1,
) {
  for (let i = 0; i < maxAttempts; i++) {
    try {
      const stream = session
        .unsafe(
          `START_REPLICATION SLOT ${id(slot)} LOGICAL ${fromBigInt(lsn)} (
        proto_version '1',
        publication_names '${formatPublicationNames(publications)}',
        messages 'true'
      )`,
        )
        .execute();
      return await Promise.all([stream.readable(), stream.writable()]);
    } catch (e) {
      if (e instanceof postgres.PostgresError) {
        // error: replication slot "zero_slot_change_source_test_id" is active for PID 268
        if (e.code === PG_OBJECT_IN_USE) {
          // The freeing up of the replication slot is not transactional;
          // sometimes it takes time for Postgres to consider the slot
          // inactive.
          lc.warn?.(`attempt ${i + 1}: ${String(e)}`, e);
          await sleep(Math.min(10 * 2 ** i, 1000));
          continue;
        }
        // error: This slot has been invalidated because it exceeded the maximum reserved size.
        // (This is a different manifestation of a slot being invalidated when
        //  the wal exceeds the max_slot_wal_keep_size)
        if (e.code === PG_OBJECT_NOT_IN_PREREQUISITE_STATE) {
          lc.error?.(`error starting replication stream`, e);
          throw new AutoResetSignal(`unable to start replication stream`, {
            cause: e,
          });
        }
      }
      throw e;
    }
  }
  throw new Error(
    `exceeded max attempts (${maxAttempts}) to start the Postgres stream`,
  );
}

/**
 * Starts a "dummy" replication session for the specified `slot` which:
 * * does not consume any records
 * * keeps the session alive by sending status messages at the starting LSN
 *
 * This essentially reserves the replication slot for this process by marking
 * it as "active" in pg_replication_slots, allowing replication slot cleanup
 * logic to distinguish a new-but-initializing replication slot from one that
 * has been abandoned / orphaned.
 *
 * When initialization (e.g. initial-sync) has finished, the server should take
 * over the replication slot using pg_terminate_backend, which will close the
 * session.
 *
 * Note that caller should not close the supplied `session`, as that will
 * also terminate the dummy replication session.
 */
export class SlotReservationHandle extends Readable {
  readonly #worker: Worker;
  readonly #closedPromise: Promise<void>;
  #stopped = false;
  #sigtermTimer?: NodeJS.Timeout | undefined;

  constructor(worker: Worker) {
    super({read() {}});
    this.#worker = worker;
    this.#closedPromise = new Promise(resolve => {
      worker.once('close', () => {
        clearTimeout(this.#sigtermTimer);
        resolve();
      });
    });
    // Suppress unhandled error events if destroyed with an error
    this.on('error', () => {});
    worker.on('close', () => {
      if (!this.destroyed) {
        this.destroy();
      }
    });
    worker.on('error', err => {
      if (!this.destroyed) {
        this.destroy(err instanceof Error ? err : new Error(String(err)));
      }
    });
  }

  override _destroy(
    error: Error | null,
    callback: (error?: Error | null) => void,
  ): void {
    if (!this.#stopped) {
      this.#stopped = true;
      try {
        this.#worker.send(['stop', {}]);
      } catch {
        // ignore
      }
      this.#sigtermTimer = setTimeout(() => {
        try {
          this.#worker.kill('SIGTERM');
        } catch {}
      }, 5_000);
      this.#sigtermTimer.unref();
    }
    callback(error);
  }

  async end(timeoutMs = 5_000): Promise<void> {
    this.destroy();
    const closed = await Promise.race([
      this.#closedPromise.then(() => true),
      sleep(timeoutMs).then(() => false),
    ]);
    if (!closed) {
      try {
        this.#worker.kill('SIGKILL');
      } catch {}
      // Await worker closure after forced kill so that the replication session
      // is completely terminated before any subsequent slot drop attempt.
      await Promise.race([this.#closedPromise, sleep(2_000)]);
    }
  }
}

export async function endSession(session?: Readable): Promise<void> {
  if (!session) {
    return;
  }
  if ('end' in session && typeof session.end === 'function') {
    await (session as {end: () => Promise<void>}).end();
  } else {
    session.destroy();
  }
}

export type PgConnectionConfig = {
  host?: string | string[] | undefined;
  port?: number | number[] | undefined;
  path?: string | undefined;
  database?: string | undefined;
  user?: string | undefined;
  pass?: string | null | undefined;
  ssl?:
    | boolean
    | string
    | {
        rejectUnauthorized?: boolean | undefined;
        ca?: string[] | undefined;
        servername?: string | undefined;
      }
    | undefined;
};

export function extractConnectionConfig(
  session: postgres.Sql,
): PgConnectionConfig {
  const opts = session.options;
  return {
    host: opts.host,
    port: opts.port,
    path: (opts as {path?: string | undefined}).path,
    database: opts.database,
    user: opts.user,
    pass: opts.pass,
    // Only the serializable TLS options (see resolvePgTls()), which are sent
    // to the slot-keeper process.
    ssl:
      typeof opts.ssl === 'object' && opts.ssl !== null
        ? (({rejectUnauthorized, ca, servername}) => ({
            rejectUnauthorized,
            ...(ca ? {ca} : {}),
            ...(servername ? {servername} : {}),
          }))(
            opts.ssl as {
              rejectUnauthorized?: boolean | undefined;
              ca?: string[] | undefined;
              servername?: string | undefined;
            },
          )
        : (opts.ssl as boolean | string | undefined),
  };
}

/**
 * Starts a "dummy" replication session for the specified `slot` which:
 * * does not consume any records
 * * keeps the session alive by sending status messages at the starting LSN
 *
 * Runs in a separate process with its own event loop and connection reconnect
 * loop to prevent slot drop races during heavy initial sync table copy or
 * SQLite index building.
 */
export async function keepSlotActiveUntilTakenOver(
  lc: LogContext,
  config: SlotKeeperConfig,
): Promise<Readable> {
  const {slot, lsn} = config;
  lc.info?.(`spawning slot-keeper process for ${slot} at lsn ${lsn} ...`);
  const worker = childWorker(SLOT_KEEPER_URL, process.env);
  worker.onMessageType('init', () => {
    worker.send(['start', config]);
  });

  // Wait for the slot keeper to establish replication before returning
  await new Promise<void>((resolve, reject) => {
    const onReady = () => {
      cleanup();
      resolve();
    };
    const onError = (err: unknown) => {
      cleanup();
      reject(err);
    };
    const onClose = (code: number) => {
      cleanup();
      reject(
        new Error(
          `slot-keeper for ${slot} exited with code ${code} before becoming ready`,
        ),
      );
    };
    function cleanup() {
      worker.off('error', onError);
      worker.off('close', onClose);
    }
    worker.onceMessageType('ready', onReady);
    worker.once('error', onError);
    worker.once('close', onClose);
  });

  lc.info?.(`slot-keeper active for ${slot}`);
  return new SlotReservationHandle(worker);
}

function parseStreamMessage(
  lc: LogContext,
  buffer: Buffer,
  parser: PgoutputParser,
): StreamMessage | null {
  // https://www.postgresql.org/docs/current/protocol-replication.html#PROTOCOL-REPLICATION-START-REPLICATION
  if (buffer[0] !== 0x77 && buffer[0] !== 0x6b) {
    lc.warn?.('Unknown message', buffer[0]);
    return null;
  }
  const lsn = buffer.readBigUInt64BE(1);
  if (buffer[0] === 0x77) {
    // https://www.postgresql.org/docs/current/protocol-replication.html#PROTOCOL-REPLICATION-XLOGDATA
    // (Byte 25 is where the WAL data begins)
    return [lsn, parser.parse(buffer.subarray(25))];
  }
  // https://www.postgresql.org/docs/current/protocol-replication.html#PROTOCOL-REPLICATION-PRIMARY-KEEPALIVE-MESSAGE
  // (Byte 17: shouldRespond)
  const shouldRespond = buffer.readInt8(17) !== 0;
  return [lsn, {tag: 'keepalive', shouldRespond}];
}

// https://www.postgresql.org/docs/current/protocol-replication.html#PROTOCOL-REPLICATION-STANDBY-STATUS-UPDATE
export function makeAck(lsn: bigint): Buffer {
  const microNow = BigInt(Date.now() - Date.UTC(2000, 0, 1)) * BigInt(1000);

  const x = Buffer.alloc(34);
  x[0] = 'r'.charCodeAt(0);
  x.writeBigInt64BE(lsn, 1);
  x.writeBigInt64BE(lsn, 9);
  x.writeBigInt64BE(lsn, 17);
  x.writeBigInt64BE(microNow, 25);
  return x;
}
