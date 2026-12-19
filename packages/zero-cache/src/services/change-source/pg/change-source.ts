import {timingSafeEqual} from 'node:crypto';
import {
  PG_ADMIN_SHUTDOWN,
  PG_INSUFFICIENT_PRIVILEGE,
} from '@drdgvhbh/postgres-error-codes';
import type {LogContext} from '@rocicorp/logger';
import {nanoid} from 'nanoid';
import postgres from 'postgres';
import {AbortError} from '../../../../../shared/src/abort-error.ts';
import {assert} from '../../../../../shared/src/asserts.ts';
import {stringify} from '../../../../../shared/src/bigint-json.ts';
import {deepEqual} from '../../../../../shared/src/json.ts';
import {must} from '../../../../../shared/src/must.ts';
import {mapValues} from '../../../../../shared/src/objects.ts';
import {
  equals,
  intersection,
  symmetricDifferences,
} from '../../../../../shared/src/set-utils.ts';
import * as v from '../../../../../shared/src/valita.ts';
import {mapIndexPredicateColumns} from '../../../db/index-predicate.ts';
import {
  newColumnDefault,
  UnsupportedColumnDefaultError,
} from '../../../db/pg-to-lite.ts';
import type {
  ColumnSpec,
  PublishedIndexSpec,
  PublishedTableSpec,
} from '../../../db/specs.ts';
import {getOrCreateCounter} from '../../../observability/metrics.ts';
import {type LexiVersion} from '../../../types/lexi-version.ts';
import {PG_17} from '../../../types/pg-versions.ts';
import {
  isPostgresError,
  pgClient,
  UPSTREAM_SESSION_SETTINGS,
  type PostgresDB,
} from '../../../types/pg.ts';
import {upstreamSchema, type ShardID} from '../../../types/shards.ts';
import {
  majorVersionFromString,
  majorVersionToString,
} from '../../../types/state-version.ts';
import type {Sink} from '../../../types/streams.ts';
import {UnrecoverableError} from '../../running-state.ts';
import type {ChangeSource, ChangeStream} from '../change-source.ts';
import {BackfillManager} from '../common/backfill-manager.ts';
import {
  ChangeStreamMultiplexer,
  type Listener,
} from '../common/change-stream-multiplexer.ts';
import type {
  BackfillRequest,
  DownstreamStatusMessage,
  JSONObject,
} from '../protocol/current.ts';
import type {
  ColumnAdd,
  Identifier,
  MessageRelation,
  SchemaChange,
  TableCreate,
} from '../protocol/current/data.ts';
import type {
  ChangeStreamData,
  ChangeStreamMessage,
  Data,
} from '../protocol/current/downstream.ts';
import type {ColumnMetadata, TableMetadata} from './backfill-metadata.ts';
import {streamBackfill} from './backfill-stream.ts';
import {
  forkRequestMessagePrefix,
  forkRequestSchema,
  type ParsedForkRequest,
} from './fork-request.ts';
import {type ServerContext} from './initial-sync.ts';
import type {
  Message,
  MessageMessage,
  MessageRelation as PostgresRelation,
} from './logical-replication/pgoutput.types.ts';
import {subscribe, type StreamMessage} from './logical-replication/stream.ts';
import {fromBigInt, toBigInt, toStateVersionString, type LSN} from './lsn.ts';
import {ReplicationSlotCleanupMonitor} from './replication-slot-cleanup-monitor.ts';
import {registerReplicationSlotHealthMetrics} from './replication-slot-health.ts';
import {replicationEventSchema, type ReplicationEvent} from './schema/ddl.ts';
import {
  getPublicationInfo,
  warnForSkippedIndexes,
  type PublishedSchema,
  type PublishedTableWithReplicaIdentity,
} from './schema/published.ts';
import {Replicate} from './schema/replica-stage-enum.ts';
import {
  getInternalShardConfig,
  getReplicaAtVersion,
  replicaIdentitiesForTablesWithoutPrimaryKeys,
  replicationSlotPrefix,
  type BackupOptions,
  type InternalShardConfig,
  type Replica,
} from './schema/shard.ts';
import {validate, validateRelationNames} from './schema/validation.ts';

// Parameterize this if necessary. In practice starvation may never happen.
const MAX_LOW_PRIORITY_DELAY_MS = 1000;

type ReservationState = {
  lastWatermark?: string;
};

/**
 * Postgres implementation of a {@link ChangeSource} backed by a logical
 * replication stream.
 */
export class PostgresChangeSource implements ChangeSource {
  readonly #lc: LogContext;
  readonly #db: PostgresDB;
  readonly #upstreamUri: string;
  readonly #shard: ShardID;
  readonly #replica: Replica;
  readonly #slotCleanupMonitor: ReplicationSlotCleanupMonitor;
  readonly #backupOptions: BackupOptions;
  readonly #context: ServerContext;
  readonly #lagReporter: LagReporter | null;
  readonly #textCopy: boolean;
  readonly #streamInboundTimeoutMs: number | undefined;
  readonly #minStartWatermark: string | undefined;
  readonly #subscribe: typeof subscribe;
  readonly #streamBackfill: typeof streamBackfill;
  #stopped = false;

  constructor(
    lc: LogContext,
    upstreamUri: string,
    shard: ShardID,
    replica: Replica,
    pgVersion: number,
    backupOptions: BackupOptions,
    context: ServerContext,
    lagReportIntervalMs: number,
    textCopy?: boolean | undefined,
    streamInboundTimeoutMs?: number | undefined,
    /**
     * The watermark below which a stream cannot be started without skipping
     * transactions, as Postgres would silently start from the slot's position
     * instead (see `minStartWatermark()` in change-source-init.ts).
     */
    minStartWatermark?: string | undefined,
    // Injectable dependencies, overridable in tests. Default to the production
    // implementations.
    deps: {
      subscribe?: typeof subscribe;
      streamBackfill?: typeof streamBackfill;
    } = {},
  ) {
    this.#lc = lc.withContext('component', 'change-source');
    this.#subscribe = deps.subscribe ?? subscribe;
    this.#streamBackfill = deps.streamBackfill ?? streamBackfill;
    // used for schema changes, lag reporting, and slot cleanup, and the
    // replication stream copies its options
    this.#db = pgClient(lc, upstreamUri, 'replication-monitor', {
      max: 3,
      idle_timeout: 60,
      connection: UPSTREAM_SESSION_SETTINGS,
      role: 'upstream-replication',
      healthProbe: true,
    });
    this.#upstreamUri = upstreamUri;
    this.#shard = shard;
    this.#replica = replica;
    this.#slotCleanupMonitor = new ReplicationSlotCleanupMonitor(
      lc.withContext('component', 'replication-slot-monitor'),
      shard,
      this.#db,
      pgVersion,
      replica.slot,
    );
    this.#backupOptions = backupOptions;
    this.#context = context;
    this.#textCopy = textCopy ?? false;
    this.#streamInboundTimeoutMs = streamInboundTimeoutMs;
    this.#minStartWatermark = minStartWatermark;
    this.#lagReporter =
      lagReportIntervalMs > 0
        ? new LagReporter(
            lc.withContext('component', 'lag-reporter'),
            shard,
            this.#db,
            pgVersion,
            lagReportIntervalMs,
          )
        : null;
    registerReplicationSlotHealthMetrics(
      this.#lc,
      this.#db,
      replica.slot,
      () => this.#stopped,
    );
  }

  async stop(): Promise<void> {
    this.#stopped = true;
    this.#lagReporter?.stop();
    await this.#db.end();
  }

  async startLagReporter() {
    if (this.#lagReporter) {
      try {
        return await this.#lagReporter.initiateLagReport(true);
      } catch (e) {
        if (isPostgresError(e, PG_INSUFFICIENT_PRIVILEGE)) {
          const functionName =
            (this.#lagReporter.pgVersion ?? 0) >= PG_17
              ? 'pg_logical_emit_message(boolean, text, text, boolean)'
              : 'pg_logical_emit_message(boolean, text, text)';
          this.#lc.warn?.(
            `\n\nUnable to initiate replication lag reports due to insufficient privileges.` +
              `\nTo enable replication lag reporting, run:`,
            `\n\tGRANT EXECUTE ON FUNCTION ${functionName} TO <your_db_user>;\n\n`,
            e,
          );
        } else {
          this.#lc.error?.(
            `Unexpected error while initiating lag reports. Lag reports will be disabled.`,
            e,
          );
        }
      }
    }
    return null;
  }

  requestLagReport() {
    this.#lagReporter?.requestReport();
  }

  async startStream(
    clientWatermark: string,
    backfillRequests: BackfillRequest[] = [],
  ): Promise<ChangeStream> {
    await this.#takeoverReplicationSlot();
    const config = await getInternalShardConfig(this.#db, this.#shard);
    const {slot} = this.#replica;
    this.#lc.info?.(`starting replication stream@${slot}`);
    await this.#checkConfirmedFlushLSN(slot, clientWatermark);
    const changeStream = await this.startStreamInternal(
      slot,
      clientWatermark,
      config,
      backfillRequests,
    );
    const {signal} = changeStream.changes;
    if (!signal.aborted) {
      // The slot cleanup monitor runs when a replication slot is active.
      // If no slots are active, they are all available for claiming by a
      // replication-manager; inactive slots are only cleaned up when at
      // least one stream is being processed.
      this.#slotCleanupMonitor.start();
      signal.addEventListener('abort', () => this.#slotCleanupMonitor.stop());
    }
    return changeStream;
  }

  // Exported for testing.
  async startStreamInternal(
    slot: string,
    clientWatermark: string,
    shardConfig: InternalShardConfig,
    backfillRequests: BackfillRequest[],
  ): Promise<ChangeStream> {
    if (
      this.#minStartWatermark !== undefined &&
      majorVersionFromString(clientWatermark) <
        majorVersionFromString(this.#minStartWatermark)
    ) {
      // Retrying would resume from the same watermark, so fail the service
      // (rather than backing off). Nothing has been acked, so the slot is
      // left intact.
      throw new UnrecoverableError(
        `cannot start replication stream@${slot} from ${clientWatermark}, ` +
          `which is before its minimum start watermark ` +
          `${this.#minStartWatermark}: transactions in between would be ` +
          `silently skipped`,
      );
    }
    const clientStart = majorVersionFromString(clientWatermark) + 1n;
    const {messages, acks} = await this.#subscribe(
      this.#lc,
      this.#db,
      slot,
      [...shardConfig.publications],
      clientStart,
      undefined,
      undefined,
      this.#streamInboundTimeoutMs,
    );
    const acker = new Acker(acks, clientWatermark);

    // The ChangeStreamMultiplexer facilitates cooperative streaming from
    // the main replication stream and backfill streams initiated by the
    // BackfillManager.
    const changes = new ChangeStreamMultiplexer(this.#lc, clientWatermark);
    const backfillManager = new BackfillManager(this.#lc, changes, req =>
      this.#streamBackfill(this.#lc, this.#upstreamUri, this.#replica, req, {
        textCopy: this.#textCopy,
      }),
    );
    changes
      .addProducers(messages, backfillManager)
      .addListeners(backfillManager, acker);
    backfillManager.run(clientWatermark, backfillRequests);

    const changeMaker = new ChangeMaker(
      this.#shard,
      shardConfig,
      this.#db,
      this.#replica,
    );

    const forkRequestPrefix = forkRequestMessagePrefix(this.#shard);

    /**
     * Determines if the incoming message is transactional, otherwise handling
     * non-transactional messages with a downstream status message.
     */
    const isTransactionalMessage = (
      lsn: bigint,
      msg: StreamMessage[1],
    ): msg is Message => {
      if (
        msg.tag === 'message' &&
        msg.prefix === this.#lagReporter?.messagePrefix
      ) {
        const status = this.#lagReporter.processLagReportMessage(msg, lsn);
        if (status) {
          changes.pushStatus(status);
        }
        return false;
      }
      // Checks if we are passed the LSN of the expected lag report, in which
      // case a new one is initiated.
      const status = this.#lagReporter?.checkCurrentLSN(lsn);
      if (status) {
        changes.pushStatus(status);
      }

      if (
        msg.tag === 'message' &&
        !msg.transactional &&
        msg.prefix === forkRequestPrefix
      ) {
        const status = this.#forkRequestStatus(msg, lsn);
        if (status) {
          changes.pushStatus(status);
        }
        return false;
      }

      if (msg.tag === 'keepalive') {
        changes.pushStatus([
          'status',
          {ack: msg.shouldRespond},
          {watermark: majorVersionToString(lsn)},
        ]);
        return false;
      }

      // The only non-transaction "message" we process is our own lagReporter's
      // message (handled above). Non-transactional messages from other shards
      // (e.g. lag reports), should be ignored but properly classified as
      // non-transactional, so as not to incorrectly request a stream
      // reservation.
      if (msg.tag === 'message' && !msg.transactional) {
        this.#lc.debug?.(
          'ignoring non-transactional message for different shard',
          msg.prefix,
        );
        return false;
      }

      return true;
    };

    void (async () => {
      try {
        let reservation: ReservationState | null = null;
        let inTransaction = false;

        for await (const [lsn, msg] of messages) {
          if (!isTransactionalMessage(lsn, msg)) {
            // If we're not in a transaction but the last reservation was kept
            // because of pending keepalives or lag reports in the queue,
            // release the reservation.
            if (!inTransaction && reservation?.lastWatermark) {
              changes.release(reservation.lastWatermark);
              reservation = null;
            }
            continue;
          }

          if (!reservation) {
            const res = changes.reserve('replication');
            const lastWatermark = typeof res === 'string' ? res : await res;
            reservation = {lastWatermark};
          }

          let lastChange: ChangeStreamMessage | undefined;
          for (const change of await changeMaker.makeChanges(
            this.#lc.withContext('lsn', fromBigInt(lsn)),
            lsn,
            msg,
          )) {
            await changes.push(change); // Allow the change-streamer to push back.
            lastChange = change;
          }

          switch (lastChange?.[0]) {
            case 'begin':
              inTransaction = true;
              break;
            case 'commit':
              inTransaction = false;
              reservation.lastWatermark = lastChange[2].watermark;
              if (
                messages.queued === 0 ||
                changes.waiterDelay() > MAX_LOW_PRIORITY_DELAY_MS
              ) {
                // After each transaction, release the reservation:
                // - if there are no pending upstream messages
                // - or if a low priority request has been waiting for longer
                //   than MAX_LOW_PRIORITY_DELAY_MS. This is to prevent
                //   (backfill) starvation on very active upstreams.
                changes.release(reservation.lastWatermark);
                reservation = null;
              }
              break;
          }
        }
      } catch (e) {
        // Note: no need to worry about reservations here since downstream
        //       is being completely canceled.
        const err = translateError(e);
        if (err instanceof ShutdownSignal) {
          // Log the new state of the replica to surface information about the
          // server that sent the shutdown signal, if any.
          await this.#logCurrentReplicaInfo();
        }
        changes.fail(err);
      }
    })();

    this.#lc.info?.(
      `started replication stream@${slot} from ${clientWatermark} (replicaVersion: ${
        this.#replica.generation
      })`,
    );

    return {
      changes: changes.asSource(),
      acks: {push: status => acker.ack(status[2].watermark)},
    };
  }

  /**
   * Translates a {@link ParsedForkRequest} into a status message that requests a
   * prompt backup through the new replica's slot position, the ack of which
   * the fork waits on. The status is at the message's position, which
   * precedes the transaction that inserts the new replica's row, so
   * watermarks never move backwards.
   *
   * A malformed request (including its `consistentPoint` LSN, which the
   * schema converts) is ignored, as it only serves to expedite the fork.
   */
  #forkRequestStatus(
    msg: MessageMessage,
    lsn: bigint,
  ): DownstreamStatusMessage | undefined {
    let request: ParsedForkRequest;
    try {
      request = parseLogicalMessageContent(this.#lc, msg, forkRequestSchema);
    } catch {
      return undefined; // logged by parseLogicalMessageContent()
    }
    const {syncBackupThrough} = request;
    this.#lc.info?.(
      `received fork request from ${request.replicaID}@${request.slot}. ` +
        `Requesting backup through ${request.consistentPoint} ` +
        `(${syncBackupThrough}).`,
      {request},
    );
    return [
      'status',
      {ack: false, syncBackupThrough},
      {watermark: majorVersionToString(lsn)},
    ];
  }

  /**
   * Warns if the stream is about to start from before the slot's
   * `confirmed_flush_lsn`, from which Postgres starts streaming instead.
   *
   * This is benign if the slot was only acked past `clientWatermark` for
   * keepalives (i.e. with no transactions in between), which the
   * {@link Acker} does on a caught-up stream. It is therefore not an error
   * (`minStartWatermark` is the bound that is), but it is the evidence needed
   * to diagnose a skipped interval.
   */
  async #checkConfirmedFlushLSN(slot: string, clientWatermark: string) {
    try {
      const [row] = await this.#db<{confirmedFlushLSN: LSN | null}[]>`
        SELECT confirmed_flush_lsn AS "confirmedFlushLSN"
          FROM pg_replication_slots WHERE slot_name = ${slot}`;
      const confirmed = row?.confirmedFlushLSN;
      if (!confirmed) {
        return;
      }
      const start = majorVersionFromString(clientWatermark);
      const confirmedLSN = toBigInt(confirmed);
      if (start < confirmedLSN) {
        this.#lc.warn?.(
          `starting replication stream@${slot} from ${clientWatermark}, ` +
            `which is ${confirmedLSN - start} bytes before the slot's ` +
            `confirmed_flush_lsn ${confirmed} ` +
            `(${toStateVersionString(confirmed)}). Postgres starts from the ` +
            `latter, which skips nothing only if the slot was acked past ` +
            `${clientWatermark} for keepalives.`,
        );
      } else {
        this.#lc.info?.(
          `replication slot ${slot} confirmed_flush_lsn: ${confirmed} ` +
            `(${toStateVersionString(confirmed)})`,
        );
      }
    } catch (e) {
      this.#lc.warn?.(`unable to read the position of slot ${slot}`, e);
    }
  }

  async #logCurrentReplicaInfo() {
    try {
      const replica = await getReplicaAtVersion(
        this.#lc,
        this.#db,
        this.#shard,
        this.#replica.generation,
        this.#replica.id,
      );
      if (replica) {
        this.#lc.info?.(
          `Shutdown signal from replica@${this.#replica.generation}: ${stringify(replica.subscriberContext)}`,
        );
      }
    } catch (e) {
      this.#lc.warn?.(`error logging replica info`, e);
    }
  }

  /**
   * In RMv1, a single replication slot is taken over by the next
   * replication-manager, signaling the old one to shut down.
   *
   * With litestream v5, the two replication-managers must replicate to unique
   * backupPaths, as is required by the LTX backup schema.
   *
   * Thus, in addition to taking over the replication slot, the
   * replication-manager also updates the `replicas` table with its
   * `backupPath` so that future RM's restore from that path instead
   * of the vestigial path of the previous replication-manager.
   *
   * In RMv2, each replication-manager will have its own slot and
   * row in the `replicas` table, so this "takeover" will be unnecessary
   * (but a harmless no-op).
   */
  async #takeoverReplicationSlot() {
    const sql = this.#db;
    const {id: replicaID, slot} = this.#replica;
    const replicasTable = `${upstreamSchema(this.#shard)}.replicas`;

    // Before terminating (and taking over) the replication slot, transition
    // the stage from InitialSync to Replicate, so that a replica in the
    // InitialSync stage is never intentionally inactive. This allows the
    // restore logic to safely exclude (actually) orphaned initial syncs.
    //
    // "version" is also backfilled for rollbacks to 1.10 (see createReplica()),
    // since earlier 1.11 canaries left it NULL.
    await sql`
      UPDATE ${sql(replicasTable)} 
        SET "stage" = ${Replicate},
            "version" = "generation",
            "subscriberContext" = ${this.#context},
            "backupPath" = ${this.#backupOptions.backupPath},
            "backupV5" = ${this.#backupOptions.backupV5},
            "pgChangeLog" = ${this.#backupOptions.pgChangeLog}
        WHERE id = ${replicaID}`;

    const result = await sql`
      SELECT pg_terminate_backend(active_pid) as terminated, active_pid as pid
        FROM pg_replication_slots
        WHERE slot_name = ${slot}
    `;
    if (result.length === 0) {
      const slotExpression = replicationSlotPrefix(this.#shard);
      const replicas = await sql`
        SELECT id, rank, slot, generation, "initialSyncContext", "subscriberContext" 
          FROM ${sql(replicasTable)} ORDER BY rank DESC`;
      const slots = await sql`
        SELECT slot_name as slot, active, active_pid as pid
          FROM pg_replication_slots
          WHERE slot_name LIKE ${slotExpression}
          ORDER BY slot_name`;
      this.#lc.warn?.(`slot ${slot} not found while cleaning subscribers`, {
        slots,
        replicas,
      });
      throw new AbortError(
        `replication slot ${slot} is missing. A different ` +
          `replication-manager should now be running on a new ` +
          `replication slot.`,
      );
    }
    this.#lc.info?.(`terminated replication slots: ${JSON.stringify(result)}`);
  }
}

// Exported for testing.
export class Acker implements Listener {
  #acks: Sink<bigint>;
  #waitingForDownstreamAck: string | null;

  /**
   * @param resumeWatermark the watermark the stream resumes after. What came
   *     before it was received on an earlier connection, and only the
   *     change-streamer knows whether it has persisted it, so keepalives are
   *     not acked until the change-streamer has acked it. A change-streamer
   *     whose SQLite change log is ahead of its backup would otherwise have
   *     the slot moved past transactions that only that log holds.
   */
  constructor(acks: Sink<bigint>, resumeWatermark: string | null) {
    this.#acks = acks;
    this.#waitingForDownstreamAck = resumeWatermark;
  }

  onChange(change: ChangeStreamMessage): void {
    switch (change[0]) {
      case 'status':
        const {watermark} = change[2];
        if (change[1].ack) {
          this.#expectDownstreamAck(watermark);
        } else {
          // Keepalives with shouldRespond = false are not acked by the
          // change-streamer. Ack them here if the change-streamer is caught
          // up. This updates the replication slot's `confirmed_flush_lsn`
          // more quickly (rather than waiting for the periodic shouldRespond),
          // which is useful for monitoring replication slot lag.
          this.#ackIfDownstreamIsCaughtUp(watermark);
        }
        break;
      case 'begin':
        // Mark the commit watermark as being expected so that any intermediate
        // shouldRespond=false watermarks, which will be at the
        // commitWatermark, are *not* acked, as the ack must come from
        // change-streamer after it commits the transaction.
        if (!change[1].skipAck) {
          this.#expectDownstreamAck(change[2].commitWatermark);
        }
        break;
    }
  }

  #expectDownstreamAck(watermark: string) {
    this.#waitingForDownstreamAck = watermark;
  }

  ack(watermark: LexiVersion) {
    if (
      this.#waitingForDownstreamAck &&
      this.#waitingForDownstreamAck <= watermark
    ) {
      this.#waitingForDownstreamAck = null;
    }
    this.#sendAck(watermark);
  }

  #ackIfDownstreamIsCaughtUp(watermark: string) {
    if (this.#waitingForDownstreamAck === null) {
      this.#sendAck(watermark);
    }
  }

  #sendAck(watermark: LexiVersion) {
    const lsn = majorVersionFromString(watermark);
    this.#acks.push(lsn);
  }
}

const lagReportSchema = v.object({
  id: v.string(),
  sendTimeMs: v.number(),
  commitTimeMs: v.number(),
});

export type LagReport = v.Infer<typeof lagReportSchema>;

type InitiatedLagReport = LagReport & {lsn: bigint};

export class LagReporter {
  static readonly MESSAGE_SUFFIX = '/lag-report/v1';

  readonly #lc: LogContext;
  readonly messagePrefix: string;

  // oxlint-disable-next-line no-unused-private-class-members
  readonly #db: PostgresDB;
  readonly #reportIntervalMs: number;
  readonly #reportIntervalJitterMs: number;
  readonly #lagReportRetries = getOrCreateCounter(
    'replication',
    'lag_report_retries',
    {
      description:
        'Number of replication lag reports retried because the expected ' +
        'report was not received before the next report interval.',
      unit: '{report}',
    },
  );
  readonly #lagReportsIgnored = getOrCreateCounter(
    'replication',
    'lag_reports_ignored',
    {
      description:
        'Number of messages with the lag report prefix ignored because ' +
        'their content could not be parsed as a lag report.',
      unit: '{message}',
    },
  );

  readonly #pgVersion: number;
  #expectingLagReport: InitiatedLagReport | null = null;
  // The sendTimeMs of the latest report from which the next report was
  // scheduled.
  #lastAcceptedSendTimeMs = 0;
  #timer: NodeJS.Timeout | undefined;

  constructor(
    lc: LogContext,
    shard: ShardID,
    db: PostgresDB,
    pgVersion: number,
    reportIntervalMs: number,
    reportIntervalJitterMs: number = 2000, // +/- 1 second
  ) {
    this.#lc = lc;
    this.messagePrefix = `${shard.appID}/${shard.shardNum}${LagReporter.MESSAGE_SUFFIX}`;
    this.#db = db;
    this.#pgVersion = pgVersion;
    this.#reportIntervalMs = reportIntervalMs;
    this.#reportIntervalJitterMs = reportIntervalJitterMs;
  }

  get pgVersion() {
    return this.#pgVersion;
  }

  async initiateLagReport(log = false) {
    const now = Date.now();
    const id = nanoid();

    // lsn is filled in after the db call.
    const lagReport = {id, sendTimeMs: now, commitTimeMs: now, lsn: 0n};
    this.#expectingLagReport = lagReport;

    let commitTimeMs: number;
    let lsn: string;

    try {
      if (this.#pgVersion >= PG_17) {
        [{commitTimeMs, lsn}] = await this.#db /*sql*/ `
          WITH CTE AS (SELECT extract(epoch from now()) * 1000 AS "commitTimeMs")
          SELECT "commitTimeMs", pg_logical_emit_message(
            false,
            ${this.messagePrefix},
            json_build_object(
              'id', ${id}::text,
              'sendTimeMs', ${now}::int8,
              'commitTimeMs', "commitTimeMs"
            )::text,
            true
          ) as lsn FROM CTE;
      `;
      } else {
        // Versions before PG 17 do not support the final `flush` option of
        // pg_logical_emit_message(). This results in an extra 50~100ms latency
        // for replication reports when the db is idle, which is still
        // acceptable for the purpose for alerting on pathological lag, for
        // which the threshold is much higher (e.g. many seconds).
        [{commitTimeMs, lsn}] = await this.#db /*sql*/ `
          WITH CTE AS (SELECT extract(epoch from now()) * 1000 as "commitTimeMs")
          SELECT "commitTimeMs", pg_logical_emit_message(
            false,
            ${this.messagePrefix},
            json_build_object(
              'id', ${id}::text,
              'sendTimeMs', ${now}::int8,
              'commitTimeMs', "commitTimeMs"
            )::text
          ) as lsn FROM CTE;
      `;
        // The LSN returned by pg_logical_emit_message() is not necessarily
        // comparable to the LSNs of the replication stream (e.g. on Aurora,
        // it is in the cluster volume's separate logical WAL stream). The
        // WAL insert position, read after the message is emitted, is in the
        // stream's LSN space and is at or beyond the end of the message,
        // which is what checkCurrentLSN() requires.
        [{lsn}] = await this.#db /*sql*/ `
          SELECT pg_current_wal_insert_lsn() AS lsn`;
      }
    } catch (e) {
      if (this.#expectingLagReport?.id === id) {
        this.#expectingLagReport = null;
      }
      throw e;
    }

    // Note: We don't know the lsn until after pg_logical_emit_message()
    //       returns, at which point it is possible that the report has
    //       already been sent through the replication stream, but this
    //       is okay since this.#expectingLagReport will have be updated.
    lagReport.lsn = toBigInt(lsn);
    lagReport.commitTimeMs = commitTimeMs;
    if (this.#expectingLagReport?.id === id) {
      this.#scheduleMissingReportRetry(id);
    }

    if (log) {
      this.#lc.info?.(`initiated lag report at lsn ${lsn}`, {
        id,
        lsn,
        sendTimeMs: now,
        commitTimeMs,
      });
    }
    return {firstCommitTimeMs: commitTimeMs, nextSendTimeMs: now};
  }

  /**
   * In Postgres < 17, the pg_logical_emit_message lacks an immediate "flush"
   * option, which can cause messages to be missed when the replication stream
   * starts up:
   *
   * ```
   * * emit message → WAL write (buffered, not flushed)
   * * walsender reads up to current flush LSN
   * * emitted message's LSN is beyond flush LSN → not yet visible
   * * stream feedback/acknowledgment advances slot
   * * WAL eventually flushes → but slot has already moved past it
   * ```
   *
   * This has been seen to happen for the initial `wal_writer_delay` interval
   * of a replication session.
   *
   * To account for this, the last emitted lag report is considered "received"
   * if the stream has advanced beyond the WAL insert position read after the
   * report was emitted (see initiateLagReport()).
   *
   * This is unnecessary in PG 17+, where reports are emitted with `flush`.
   */
  checkCurrentLSN(lsn: bigint): DownstreamStatusMessage | undefined {
    if (this.#pgVersion >= PG_17) {
      return undefined;
    }
    if (this.#expectingLagReport?.lsn && lsn > this.#expectingLagReport.lsn) {
      this.#lc.info?.(
        `LSN ${fromBigInt(lsn)} is passed expected lag report ` +
          `${fromBigInt(this.#expectingLagReport.lsn)}. Processing it as received.`,
      );
      return this.#processLagReport(
        this.#expectingLagReport,
        majorVersionToString(lsn),
      );
    }
    return undefined;
  }

  stop() {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    this.#expectingLagReport = null;
    this.#lastAcceptedSendTimeMs = 0;
  }

  /**
   * Initiates the next report now rather than at its scheduled time, e.g. so
   * that a subscriber that has just caught up receives a report without
   * waiting out the report interval.
   *
   * This is a no-op while a report is in flight, as its receipt serves the
   * same purpose, which also coalesces concurrent requests. It is also a no-op
   * when no report is scheduled (e.g. after {@link stop}), so that a request
   * never starts reporting on its own.
   */
  requestReport() {
    if (this.#expectingLagReport !== null || this.#timer === undefined) {
      return;
    }
    clearTimeout(this.#timer);
    this.#timer = undefined;
    void this.#initiateScheduledReport();
  }

  #scheduleNextReportWithJitter(delayMs: number) {
    const jitter =
      Math.floor(Math.random() * this.#reportIntervalJitterMs) -
      this.#reportIntervalJitterMs / 2;
    delayMs = Math.max(0, delayMs + jitter);

    this.#expectingLagReport = null;
    clearTimeout(this.#timer);
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      void this.#initiateScheduledReport();
    }, delayMs);
  }

  async #initiateScheduledReport() {
    try {
      await this.initiateLagReport();
    } catch (e) {
      this.#lc.warn?.(`error initiating lag report`, e);
      this.#scheduleNextReportWithJitter(this.#reportIntervalMs);
    }
  }

  #scheduleMissingReportRetry(reportID: string) {
    clearTimeout(this.#timer);
    this.#timer = setTimeout(async () => {
      this.#timer = undefined;
      const missingReport = this.#expectingLagReport;
      if (missingReport?.id !== reportID) {
        return;
      }

      this.#lagReportRetries.add(1);
      this.#lc.warn?.(`retrying missing lag report`, {
        id: missingReport.id,
        lsn: fromBigInt(missingReport.lsn),
        sendTimeMs: missingReport.sendTimeMs,
      });
      try {
        await this.initiateLagReport();
      } catch (e) {
        this.#lc.warn?.(`error retrying lag report`, e);
        this.#scheduleNextReportWithJitter(this.#reportIntervalMs);
      }
    }, this.#reportIntervalMs);
  }

  /**
   * @param lsn The LSN of the message in the replication stream (i.e. from the
   *     XLogData header), rather than the `messageLsn` of the message itself,
   *     which is not guaranteed to be comparable to other stream LSNs (e.g. on
   *     Aurora). See {@link initiateLagReport}.
   * @returns the status to send downstream, or `undefined` if the message is
   *     not a lag report. Any session that can call
   *     `pg_logical_emit_message()` can emit a message with the lag report
   *     prefix; one that cannot be parsed carries no report and is ignored,
   *     as a message of an unknown prefix would be, rather than failing the
   *     stream (which would replay it from the same position).
   */
  processLagReportMessage(
    msg: MessageMessage,
    lsn: bigint,
  ): DownstreamStatusMessage | undefined {
    assert(
      msg.prefix === this.messagePrefix,
      `unexpected message prefix: ${msg.prefix}`,
    );
    let report: LagReport;
    try {
      report = parseLogicalMessageContent(this.#lc, msg, lagReportSchema);
    } catch {
      // logged by parseLogicalMessageContent()
      this.#lagReportsIgnored.add(1);
      return undefined;
    }
    return this.#processLagReport(report, majorVersionToString(lsn));
  }

  #processLagReport(
    report: LagReport,
    watermark: string,
  ): DownstreamStatusMessage {
    const now = Date.now();
    const expectedReport = this.#expectingLagReport;
    let nextSendTimeMs: number;
    if (
      expectedReport
        ? // Accept any report whose send time is within the reporting
          // interval of the report that is expected.
          Math.abs(report.sendTimeMs - expectedReport.sendTimeMs) <
          this.#reportIntervalMs
        : // When waiting to send the next report, accept a newer report
          // (i.e. from another replication-manager) as a substitute, and
          // postpone the next report accordingly. This, in addition to
          // scheduling each report with jitter, allows multiple
          // replication-managers to coalesce on a single stream of reports.
          //
          // Note that a report is never initiated from here if one was not
          // already scheduled (e.g. after stop()).
          this.#timer !== undefined &&
          report.sendTimeMs > this.#lastAcceptedSendTimeMs
    ) {
      this.#lastAcceptedSendTimeMs = report.sendTimeMs;
      nextSendTimeMs = Math.max(
        now,
        report.sendTimeMs + this.#reportIntervalMs,
      );
      this.#scheduleNextReportWithJitter(nextSendTimeMs - now);
    } else {
      // Other reports, such as historic reports in the WAL, are still
      // sent downstream, but the next report is not actually scheduled.
      nextSendTimeMs =
        expectedReport?.sendTimeMs ??
        Math.max(now, report.sendTimeMs + this.#reportIntervalMs);
    }
    const {sendTimeMs, commitTimeMs} = report;
    return [
      'status',
      {
        ack: false,
        lagReport: {
          lastTimings: {
            sendTimeMs,
            commitTimeMs,
            receiveTimeMs: now,
          },
          nextSendTimeMs,
        },
      },
      {watermark},
    ];
  }
}

type ReplicationError = {
  lsn: bigint;
  msg: Message;
  err: unknown;
  lastLogTime: number;
};

const SET_REPLICA_IDENTITY_DELAY_MS = 50;

class ChangeMaker {
  readonly #shard: ShardID;
  readonly #shardPrefix: string;
  readonly #shardConfig: InternalShardConfig;
  readonly #replica: Replica;
  readonly #db: PostgresDB;

  #replicaIdentityTimer: NodeJS.Timeout | undefined;
  #error: ReplicationError | undefined;
  readonly #skippedIndexWarnings = new Set<string>();

  constructor(
    shard: ShardID,
    shardConfig: InternalShardConfig,
    db: PostgresDB,
    replica: Replica,
  ) {
    this.#shard = shard;
    // Note: This matches the prefix used in pg_logical_emit_message() in pg/schema/ddl.ts.
    this.#shardPrefix = `${shard.appID}/${shard.shardNum}`;
    this.#shardConfig = shardConfig;
    this.#replica = replica;
    this.#db = db;
  }

  async makeChanges(
    lc: LogContext,
    lsn: bigint,
    msg: Message,
  ): Promise<ChangeStreamMessage[]> {
    if (this.#error) {
      this.#logError(lc, this.#error);
      return [];
    }
    try {
      return await this.#makeChanges(lc, lsn, msg);
    } catch (err) {
      this.#error = {lsn, msg, err, lastLogTime: 0};
      this.#logError(lc, this.#error);

      await this.#invalidateReplica(lc, err);

      const message = `Unable to continue replication from LSN ${fromBigInt(lsn)}`;
      const errorDetails: JSONObject = {error: message};
      if (err instanceof UnsupportedSchemaChangeError) {
        errorDetails.reason = err.description;
        errorDetails.context = err.event.context;
      } else {
        errorDetails.reason = String(err);
      }

      // Rollback the current transaction to avoid dangling transactions in
      // downstream processors (i.e. changeLog, replicator).
      return [
        ['rollback', {tag: 'rollback'}],
        ['control', {tag: 'reset-required', message, errorDetails}],
      ];
    }
  }

  #replicaInvalidated = false;

  // Deletes this replica's row in the `replicas` table so that it, and its
  // slot, are removed from candidacy for restore. This is a poison pill to
  // initiate an auto-reset (i.e. resync) without relying on a separate
  // global store (e.g. no PG change-log required).
  //
  // Note that there is no need to delete the slot, as this will be taken care
  // of in `dropUnclaimedSlots()` when a new replica is synced, or by the
  // replication-slot-cleanup-monitor of a healthy replica.
  async #invalidateReplica(lc: LogContext, err: unknown) {
    if (this.#replicaInvalidated) {
      return;
    }
    const sql = this.#db;
    const {id: replicaID} = this.#replica;
    const replicasTable = `${upstreamSchema(this.#shard)}.replicas`;

    lc.warn?.(`deleting invalid replica: ${this.#replica.id}`, err);
    await sql`
      DELETE FROM ${sql(replicasTable)} WHERE "id" = ${replicaID}
    `;
    this.#replicaInvalidated = true;
  }

  #logError(lc: LogContext, error: ReplicationError) {
    const {lsn, msg, err, lastLogTime} = error;
    const now = Date.now();

    // Output an error to logs as replication messages continue to be dropped,
    // at most once a minute.
    if (now - lastLogTime > 60_000) {
      lc.error?.(
        `Unable to continue replication from LSN ${fromBigInt(lsn)}: ${String(
          err,
        )}`,
        {
          // 'content' can be a large byte Buffer. Exclude it from logging output.
          ...{change: {...msg, content: undefined}},
          ...(err instanceof UnsupportedSchemaChangeError && {
            context: err.event.context,
          }),
          ...(err instanceof Error && {
            errorMsg: err.message,
            name: err.name,
            stack: err.stack,
          }),
        },
      );
      error.lastLogTime = now;
    }
  }

  async #makeChanges(
    lc: LogContext,
    lsn: bigint,
    msg: Message,
  ): Promise<ChangeStreamData[]> {
    // A table with no published columns is not on the replica, as it has
    // nothing to store.
    if (
      (msg.tag === 'insert' || msg.tag === 'update' || msg.tag === 'delete') &&
      msg.relation.columns.length === 0
    ) {
      return [];
    }
    if (msg.tag === 'truncate') {
      const relations = msg.relations.filter(r => r.columns.length > 0);
      if (relations.length === 0) {
        return [];
      }
      msg = {...msg, relations};
    }
    switch (msg.tag) {
      case 'begin':
        return [
          [
            'begin',
            {...msg, json: 's'},
            {commitWatermark: toStateVersionString(must(msg.commitLsn))},
          ],
        ];

      case 'delete': {
        if (!(msg.key ?? msg.old)) {
          throw new Error(
            `Invalid DELETE msg (missing key): ${stringify(msg)}`,
          );
        }
        return [
          [
            'data',
            {
              ...msg,
              relation: makeRelation(msg.relation),
              // https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html#PROTOCOL-LOGICALREP-MESSAGE-FORMATS-DELETE
              key: must(msg.old ?? msg.key),
            },
          ],
        ];
      }

      case 'update': {
        return [
          [
            'data',
            {
              ...msg,
              relation: makeRelation(msg.relation),
              // https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html#PROTOCOL-LOGICALREP-MESSAGE-FORMATS-UPDATE
              key: msg.old ?? msg.key,
            },
          ],
        ];
      }

      case 'insert': {
        const populating = this.#populatingNewTable;
        if (populating && !populating.has(msg.relation.relationOid)) {
          // The rows of a CREATE TABLE AS or SELECT INTO precede the event
          // that creates the table, which backfills them instead.
          return [];
        }
        return [['data', {...msg, relation: makeRelation(msg.relation)}]];
      }
      case 'truncate':
        return [['data', {...msg, relations: msg.relations.map(makeRelation)}]];

      case 'message':
        if (!msg.prefix.startsWith(this.#shardPrefix)) {
          lc.debug?.('ignoring message for different shard', msg.prefix);
          return [];
        }
        switch (msg.prefix.substring(this.#shardPrefix.length)) {
          case '': // Legacy prefix
          case '/ddl':
            return this.#handleDdlMessage(lc, lsn, msg);
          default:
            lc.debug?.('ignoring unknown message type', msg.prefix);
            return [];
        }

      case 'commit':
        // The DDL event that provides command-tag context for a subsequent
        // event (see #handleDdlMessage) is only meaningful within a single
        // (upstream) transaction, since related ddl events (e.g. the nested
        // start->start->end->end sequence) are always emitted together. Clear
        // it at the transaction boundary so that a lingering event (e.g. a
        // `CREATE TABLE` ddlStart) is not misattributed as the context for an
        // unrelated event in a later transaction. Note that this is safe for
        // the DDL commands that span multiple transactions,
        // `CREATE INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY`, because
        // their changes are self declaring in the `ddlUpdate` and do not
        // depend on the value of the preceding event.
        this.#lastReplicationEvent = undefined;
        this.#populatingNewTable = undefined;
        return [
          [
            'commit',
            // `commitTime` is microseconds since the unix epoch. Carrying it
            // as milliseconds gives the ViewSyncer the origin timestamp for
            // the end-to-end serving lag histogram.
            {...msg, commitTimeMs: Number(msg.commitTime / 1000n)},
            {watermark: toStateVersionString(must(msg.commitLsn))},
          ],
        ];

      case 'relation':
        return await this.#handleRelation(msg);
      case 'type':
        return []; // Nothing need be done for custom types.
      case 'origin':
        // No need to detect replication loops since we are not a
        // PG replication source.
        return [];
      default:
        msg satisfies never;
        throw new Error(`Unexpected message type ${stringify(msg)}`);
    }
  }

  /**
   * Any session that can call `pg_logical_emit_message()` can emit a message
   * with the shard's ddl prefix. Only events that carry the shard's secret,
   * which the upstream functions read from a table in the shard's schema
   * (see `createEventFunctionStatements()`), are applied. Events emitted
   * before the secret was installed (by functions that predate it) are
   * accepted without one.
   *
   * @returns why the event cannot be verified, or `undefined` if it can.
   */
  #ddlEventOriginProblem(
    lsn: bigint,
    json: unknown,
    ddlSecret: string,
    ddlSecretLsn: string | null | undefined,
  ): string | undefined {
    const secret = field(json, 'secret');
    if (typeof secret === 'string') {
      if (equalSecrets(secret, ddlSecret)) {
        return undefined;
      }
    } else if (
      (secret === undefined || secret === null) &&
      ddlSecretLsn &&
      lsn <= toBigInt(ddlSecretLsn)
    ) {
      return undefined;
    }
    return (
      `the event does not carry the secret of the ` +
      `${upstreamSchema(this.#shard)} schema's event functions ` +
      `(secret ${typeof secret === 'string' ? 'mismatch' : 'absent'}, ` +
      `installed at ${ddlSecretLsn ?? 'unknown'})`
    );
  }

  // The lastReplicationEvent is stored to understand the context
  // of the next one.
  #lastReplicationEvent: ReplicationEvent | undefined;

  // The OIDs of the tables that existed before a command that creates a table
  // with its rows. Set from the ddlStart of the command until the next ddl
  // event.
  #populatingNewTable: Set<number> | undefined;

  readonly #ddlEventsIgnored = getOrCreateCounter(
    'replication',
    'ddl_events_ignored',
    {
      description:
        'Number of ddl messages ignored because they were not emitted by ' +
        "the shard's upstream functions (missing or wrong secret, or not " +
        'valid JSON).',
      unit: '{message}',
    },
  );

  #handleDdlMessage(
    lc: LogContext,
    lsn: bigint,
    msg: MessageMessage,
  ): ChangeStreamData[] {
    // The secret is installed with the shard schema (upstream v32), before
    // any stream is started. Not having one is a bug, not an unverified
    // event, and must halt replication (for every message, whatever its
    // content) rather than silently drop every schema change.
    const {ddlSecret, ddlSecretLsn} = this.#shardConfig;
    assert(ddlSecret, 'shard config has no ddl event secret');

    const content = decodeLogicalMessage(msg);
    let json: unknown;
    let problem: string | undefined;
    try {
      json = JSON.parse(content);
    } catch (e) {
      problem = `not valid JSON: ${String(e)}`;
    }
    problem ??= this.#ddlEventOriginProblem(lsn, json, ddlSecret, ddlSecretLsn);
    if (problem !== undefined) {
      // A message that was not emitted by the shard's own upstream functions
      // does not describe a schema change: there is nothing to apply, and
      // the replica is not behind. It is skipped rather than failing the
      // stream, because halting replication or resetting the replica here
      // would let any session that can emit a logical message do so.
      //
      // The failure modes that do halt replication (via `reset-required`)
      // are those of a verified event: an event schema this version cannot
      // parse (an incompatible upstream function version), or a schema
      // change the replica cannot mirror. Continuing past either would
      // replicate against the wrong schema.
      //
      // This is logged as a warning rather than an error: replication is
      // unaffected and there is nothing for an operator to fix in zero-cache.
      // A session on upstream emitting such messages is a matter for the
      // database's owner; the `ddl_events_ignored` counter is there to
      // alert on if wanted.
      this.#ddlEventsIgnored.add(1);
      lc.warn?.(
        `ignoring ${msg.prefix} message at ${fromBigInt(lsn)} ` +
          `(not emitted by the shard's upstream functions; replication ` +
          `continues): ${problem}`,
        describeUnverifiedMessage(json),
      );
      lc.debug?.(`ignored ${msg.prefix} message content`, {
        content: content.substring(0, 4096),
      });
      return [];
    }
    const event = validateLogicalMessage(
      lc,
      msg,
      json,
      replicationEventSchema,
      // The event's secret must not end up in the logs.
      () =>
        stringify(
          field(json, 'secret') === undefined
            ? json
            : {...(json as object), secret: '<redacted>'},
        ),
    );
    lc = lc
      .withContext('lsn', fromBigInt(lsn))
      .withContext('tag', event.event.tag)
      .withContext('query', event.context.query);

    if (event.previousSchema) {
      warnForSkippedIndexes(
        lc,
        event.previousSchema,
        this.#skippedIndexWarnings,
      );
    }
    if (event.schema) {
      warnForSkippedIndexes(lc, event.schema, this.#skippedIndexWarnings);
    }

    // Cancel manual schema adjustment timeouts when an upstream schema change
    // is about to happen, so as to avoid interfering / redundant work.
    clearTimeout(this.#replicaIdentityTimer);

    const {type} = event;
    switch (type) {
      case 'ddlStart':
      case 'schemaSnapshot':
      case 'ddlUpdate':
        break;
      default: // Ignore unknown types for forwards compatibility
        lc.info?.(`ignoring unknown ddl message type: ${type}`);
        return [];
    }

    const prevEvent = this.#lastReplicationEvent;
    // Store the new event to understand the context of the next event.
    this.#lastReplicationEvent = event;
    // An event without a schema does not say which tables are new, so no
    // inserts are held back for it.
    this.#populatingNewTable =
      type === 'ddlStart' &&
      CREATES_TABLE_WITH_ROWS.has(event.event.tag) &&
      event.schema
        ? new Set(event.schema.tables.map(t => t.oid))
        : undefined;

    const {schema} = event;
    if (schema === undefined) {
      // A schema-less (protocol v2) ddlStart event signifies that there was
      // no schema change; it is stored (above) only to provide the command
      // tag context for a subsequent event with a schema change.
      lc.debug?.(`received context-only ${msg.prefix}/${type} event`, {
        event: summarizeReplicationEventForLog(event),
      });
      return [];
    }

    const prevSchema =
      event.previousSchema === undefined // pre-v21 event => use prevEvent
        ? prevEvent?.schema
        : event.previousSchema;
    if (!prevSchema) {
      lc.info?.(`received ${msg.prefix}/${type} event`, {
        event: summarizeReplicationEventForLog(event),
      });
      return [];
    }

    // The tag (i.e. command) is used as an optimization to determine whether
    // backfill is necessary (CREATE TABLE vs ALTER TABLE vs
    // ALTER PUBLICATION). If the context is not available (rare), the tag
    // falls back to 'UNKNOWN', which conservatively initiates a backfill.
    //
    // Because ddl events may be nested, e.g.
    //
    // ```
    //          [1]          [2]        [3]          [4]        [5]
    // ddl_start => ddl_start => ddl_end => ddl_start => ddl_end => ddl_end
    // ```
    //
    // The effective tag is determined from the previous event if it is
    // ddl_start (e.g. cases 1, 2, and 4), and from the current event
    // if it is a ddl_end (case 5), and 'UNKNOWN' otherwise (case 3 and
    // 'schemaSnapshot' workarounds).
    //
    // A 'schemaSnapshot' is special: it is a standalone hook (emitted by the
    // COMMENT ON PUBLICATION workaround, or a MANUAL update_schemas() call)
    // that substitutes for a missing ALTER PUBLICATION event on databases
    // (e.g. supabase) that do not fire event triggers for it. It must never
    // adopt the command tag of a preceding ddlStart (e.g. a `CREATE TABLE`
    // in the same transaction), as that would cause a newly *published*
    // table to be misclassified as a freshly *created* one and skip the
    // backfill of its pre-existing rows. It therefore always falls back to
    // 'UNKNOWN', which conservatively initiates a backfill.
    const effectiveTag =
      event.type === 'schemaSnapshot'
        ? 'UNKNOWN'
        : prevEvent?.type === 'ddlStart'
          ? prevEvent.event.tag
          : event.type === 'ddlUpdate'
            ? event.event.tag
            : 'UNKNOWN';
    lc.info?.(`processing ${effectiveTag} command from ${msg.prefix}/${type}`, {
      event: summarizeReplicationEventForLog(event),
    });
    const changes = this.#makeSchemaChanges(
      lc,
      prevSchema,
      schema,
      event,
      effectiveTag,
    ).map(change => ['data', change] satisfies Data);

    lc.info?.(`${changes.length} schema change(s)`, {changes});

    const replicaIdentities =
      replicaIdentitiesForTablesWithoutPrimaryKeys(schema);
    if (replicaIdentities) {
      this.#replicaIdentityTimer = setTimeout(async () => {
        try {
          await replicaIdentities.apply(lc, this.#db);
        } catch (err) {
          lc.warn?.(`error setting replica identities`, err);
        }
      }, SET_REPLICA_IDENTITY_DELAY_MS);
    }

    return changes;
  }

  /**
   *  A note on operation order:
   *
   * Postgres will drop related indexes when columns are dropped,
   * but SQLite will error instead (https://sqlite.org/forum/forumpost/2e62dba69f?t=c&hist).
   * The current workaround is to drop indexes first.
   *
   * Also note that although it should not be possible to both rename and
   * add/drop tables/columns in a single statement, the operations are
   * ordered to handle that possibility, by always dropping old entities,
   * then modifying kept entities, and then adding new entities.
   *
   * Thus, the order of replicating DDL updates is:
   * - drop indexes
   * - drop tables
   * - alter tables
   *   - drop columns
   *   - alter columns
   *   - add columns
   * - create tables
   * - create indexes
   *
   * In the future the replication logic should be improved to handle this
   * behavior in SQLite by dropping dependent indexes manually before dropping
   * columns. This, for example, would be needed to properly support changing
   * the type of a column that's indexed.
   */
  #makeSchemaChanges(
    lc: LogContext,
    preSchema: PublishedSchema,
    nextSchema: PublishedSchema,
    event: ReplicationEvent,
    tag: string,
  ): SchemaChange[] {
    try {
      const [prevTbl, prevIdx] = specsByID(preSchema);
      const [nextTbl, nextIdx] = specsByID(nextSchema);
      const changes: SchemaChange[] = [];

      // Validate the new table schemas
      for (const table of nextTbl.values()) {
        validate(lc, table);
      }
      validateRelationNames(nextSchema);

      const [droppedIdx, createdIdx] = symmetricDifferences(prevIdx, nextIdx);

      // Detect modified indexes (same name, different definition).
      // This happens when a constraint is dropped and recreated with the
      // same name in a single ALTER TABLE statement.
      // Note: We compare using stable column attnums rather than names,
      // because table/column renames change the index spec cosmetically
      // (tableName, column keys) without the index actually being recreated.
      const keptIdx = intersection(prevIdx, nextIdx);
      for (const id of keptIdx) {
        if (
          isIndexStructurallyChanged(
            must(prevIdx.get(id)),
            must(nextIdx.get(id)),
            prevTbl,
            nextTbl,
          )
        ) {
          droppedIdx.add(id);
          createdIdx.add(id);
        }
      }

      for (const id of droppedIdx) {
        const {schema, name} = must(prevIdx.get(id));
        changes.push({tag: 'drop-index', id: {schema, name}});
      }

      // DROP
      const [droppedTbl, createdTbl] = symmetricDifferences(prevTbl, nextTbl);
      const tables = intersection(prevTbl, nextTbl);

      // Attaching, detaching or dropping a partition adds rows to, or removes
      // rows from, the partitioned table without changes to those rows in the
      // replication stream. The replica cannot tell which rows these are, so
      // the table is dropped, created again and backfilled.
      for (const id of tables) {
        const prev = must(prevTbl.get(id));
        const next = must(nextTbl.get(id));
        if (partitionsChanged(prev, next, tag)) {
          lc.info?.(
            `resyncing ${next.schema}.${next.name}: its partitions changed`,
          );
          tables.delete(id);
          droppedTbl.add(id);
          createdTbl.add(id);
          for (const [idxID, idx] of nextIdx) {
            if (idx.schema === next.schema && idx.tableName === next.name) {
              createdIdx.add(idxID);
            }
          }
        }
      }

      for (const id of droppedTbl) {
        const {schema, name} = must(prevTbl.get(id));
        changes.push({tag: 'drop-table', id: {schema, name}});
      }
      // ALTER TABLE | ALTER PUBLICATION
      for (const id of tables) {
        changes.push(
          ...this.#getTableChanges(
            lc,
            must(prevTbl.get(id)),
            must(nextTbl.get(id)),
            tag,
          ),
        );
      }
      // CREATE
      for (const id of createdTbl) {
        const spec = must(nextTbl.get(id));
        const createTable: TableCreate = {
          tag: 'create-table',
          spec,
          metadata: getMetadata(spec),
        };
        // Only tables introduced by a `CREATE` statement can skip backfill,
        // unless the statement also inserts their rows.
        // All other scenarios in which tables are introduced into the
        // schema, e.g.
        // * ALTER PUBLICATION statements
        // * COMMENT statements
        // * MANUAL snapshots
        // * UNKNOWN command tags
        // must be backfilled.
        if (!tag.startsWith('CREATE') || CREATES_TABLE_WITH_ROWS.has(tag)) {
          createTable.backfill = mapValues(spec.columns, ({pos: attNum}) => ({
            attNum,
          })) satisfies Record<string, ColumnMetadata>;
        }
        changes.push(createTable);
      }

      // Add indexes last since they may reference tables / columns that need
      // to be created first.
      for (const id of createdIdx) {
        const spec = must(nextIdx.get(id));
        changes.push({tag: 'create-index', spec});
      }
      return changes;
    } catch (e) {
      throw new UnsupportedSchemaChangeError(String(e), event, {cause: e});
    }
  }

  #getTableChanges(
    lc: LogContext,
    oldTable: PublishedTableWithReplicaIdentity,
    newTable: PublishedTableWithReplicaIdentity,
    ddlTag: string,
  ): SchemaChange[] {
    const changes: SchemaChange[] = [];
    if (
      oldTable.schema !== newTable.schema ||
      oldTable.name !== newTable.name
    ) {
      changes.push({
        tag: 'rename-table',
        old: {schema: oldTable.schema, name: oldTable.name},
        new: {schema: newTable.schema, name: newTable.name},
      });
    }
    const oldMetadata = getMetadata(oldTable);
    const newMetadata = getMetadata(newTable);
    if (!deepEqual(oldMetadata, newMetadata)) {
      changes.push({
        tag: 'update-table-metadata',
        table: {schema: newTable.schema, name: newTable.name},
        old: oldMetadata,
        new: newMetadata,
      });
    }
    const table = {schema: newTable.schema, name: newTable.name};
    const oldColumns = columnsByID(oldTable.columns);
    const newColumns = columnsByID(newTable.columns);

    // DROP
    const [dropped, added] = symmetricDifferences(oldColumns, newColumns);
    for (const id of dropped) {
      const {name: column} = must(oldColumns.get(id));
      changes.push({tag: 'drop-column', table, column});
    }

    // ALTER
    const both = intersection(oldColumns, newColumns);
    for (const id of both) {
      const {name: oldName, ...oldSpec} = must(oldColumns.get(id));
      const {name: newName, ...newSpec} = must(newColumns.get(id));
      // The three things that we care about are:
      // 1. name
      // 2. type
      // 3. not-null
      if (
        oldName !== newName ||
        oldSpec.dataType !== newSpec.dataType ||
        oldSpec.notNull !== newSpec.notNull
      ) {
        changes.push({
          tag: 'update-column',
          table,
          old: {name: oldName, spec: oldSpec},
          new: {name: newName, spec: newSpec},
        });
      }
    }

    // Only columns introduced by `ALTER TABLE` statements can potentially
    // skip backfill if they have non-constant defaults. All other scenarios
    // in which columns are introduced, e.g.
    // * ALTER PUBLICATION
    // * COMMENT
    // * MANUAL
    // * UNKNOWN
    // must be backfilled.
    const alwaysBackfill = ddlTag !== 'ALTER TABLE';

    // ADD
    for (const id of added) {
      const {name, ...spec} = must(newColumns.get(id));
      const column = {name, spec};
      const addColumn: ColumnAdd = {
        tag: 'add-column',
        table,
        column,
        tableMetadata: getMetadata(newTable),
      };
      if (alwaysBackfill) {
        addColumn.column.spec.dflt = null;
        addColumn.backfill = {attNum: spec.pos} satisfies ColumnMetadata;
      } else {
        // Determine the default that the ChangeProcessor sets, if any.
        try {
          addColumn.column.spec.dflt = newColumnDefault(table.name, column);
        } catch (e) {
          if (!(e instanceof UnsupportedColumnDefaultError)) {
            // Note: newColumnDefault is not expected to throw any other
            // types of errors.
            throw e;
          }
          // If the column has an unsupported default (e.g. an expression or a
          // generated value), create the column as initially hidden with a
          // `null` default, and publish it after backfilling the values from
          // upstream. Note that this does require that the table have a valid
          // REPLICA IDENTITY, since backfill relies on merging new data with
          // an existing row.
          lc.info?.(`Backfilling column ${table.name}.${name}: ${String(e)}`);
          addColumn.column.spec.dflt = null;
          addColumn.backfill = {attNum: spec.pos} satisfies ColumnMetadata;
        }
      }
      changes.push(addColumn);
    }
    return changes;
  }

  /**
   * If `ddlDetection === true`, relation messages are irrelevant,
   * as schema changes are detected by event triggers that
   * emit custom messages.
   *
   * For degraded-mode replication (`ddlDetection === false`):
   * 1. query the current published schemas on upstream
   * 2. compare that with the InternalShardConfig.initialSchema
   * 3. compare that with the incoming MessageRelation
   * 4. On any discrepancy, throw an UnsupportedSchemaChangeError
   *    to halt replication.
   *
   * Note that schemas queried in step [1] will be *post-transaction*
   * schemas, which are not necessarily suitable for actually processing
   * the statements in the transaction being replicated. In other words,
   * this mechanism cannot be used to reliably *replicate* schema changes.
   * However, they serve the purpose determining if schemas have changed.
   */
  async #handleRelation(rel: PostgresRelation): Promise<ChangeStreamData[]> {
    const {publications, ddlDetection} = this.#shardConfig;
    if (ddlDetection) {
      return [];
    }
    const currentSchema = await getPublicationInfo(this.#db, publications);
    const difference = getSchemaDifference(
      this.#replica.initialSchema,
      currentSchema,
    );
    if (difference !== null) {
      throw new MissingEventTriggerSupport(difference);
    }
    // Even if the currentSchema is equal to the initialSchema, the
    // MessageRelation itself must be checked to detect transient
    // schema changes within the transaction (e.g. adding and dropping
    // a table, or renaming a column and then renaming it back).
    const orel = this.#replica.initialSchema.tables.find(
      t => t.oid === rel.relationOid,
    );
    if (!orel && rel.columns.length === 0) {
      // A table with no published columns is not in the published schema.
      return [];
    }
    if (!orel) {
      // Can happen if a table is created and then dropped in the same transaction.
      throw new MissingEventTriggerSupport(
        `relation not in initialSchema: ${stringify(rel)}`,
      );
    }
    if (relationDifferent(orel, rel)) {
      throw new MissingEventTriggerSupport(
        `relation has changed within the transaction: ${stringify(orel)} vs ${stringify(rel)}`,
      );
    }
    return [];
  }
}

function getSchemaDifference(
  a: PublishedSchema,
  b: PublishedSchema,
): string | null {
  // Note: ignore indexes since changes need not to halt replication
  if (a.tables.length !== b.tables.length) {
    return `tables created or dropped`;
  }
  for (let i = 0; i < a.tables.length; i++) {
    const at = a.tables[i];
    const bt = b.tables[i];
    const difference = getTableDifference(at, bt);
    if (difference) {
      return difference;
    }
  }
  return null;
}

// ColumnSpec comparator
const byColumnPos = (a: [string, ColumnSpec], b: [string, ColumnSpec]) =>
  a[1].pos < b[1].pos ? -1 : a[1].pos > b[1].pos ? 1 : 0;

function getTableDifference(
  a: PublishedTableSpec,
  b: PublishedTableSpec,
): string | null {
  if (a.oid !== b.oid || a.schema !== b.schema || a.name !== b.name) {
    return `Table "${a.name}" differs from table "${b.name}"`;
  }
  if (!deepEqual(a.primaryKey, b.primaryKey)) {
    return `Primary key of table "${a.name}" has changed`;
  }
  const acols = Object.entries(a.columns).sort(byColumnPos);
  const bcols = Object.entries(b.columns).sort(byColumnPos);
  if (
    acols.length !== bcols.length ||
    acols.some(([aname, acol], i) => {
      const [bname, bcol] = bcols[i];
      return (
        aname !== bname ||
        acol.pos !== bcol.pos ||
        acol.typeOID !== bcol.typeOID ||
        acol.notNull !== bcol.notNull
      );
    })
  ) {
    return `Columns of table "${a.name}" have changed`;
  }
  return null;
}

function relationDifferent(a: PublishedTableSpec, b: PostgresRelation) {
  if (a.oid !== b.relationOid || a.schema !== b.schema || a.name !== b.name) {
    return true;
  }
  if (
    // The MessageRelation's `keyColumns` field contains the columns in column
    // declaration order, whereas the PublishedTableSpec's `primaryKey`
    // contains the columns in primary key (i.e. index) order. Do an
    // order-agnostic compare here since it is not possible to detect
    // key-order changes from the MessageRelation message alone.
    b.replicaIdentity === 'default' &&
    !equals(new Set(a.primaryKey), new Set(b.keyColumns))
  ) {
    return true;
  }
  const acols = Object.entries(a.columns).sort(byColumnPos);
  const bcols = b.columns;
  return (
    acols.length !== bcols.length ||
    acols.some(([aname, acol], i) => {
      const bcol = bcols[i];
      return aname !== bcol.name || acol.typeOID !== bcol.typeOid;
    })
  );
}

function translateError(e: unknown): Error {
  if (!(e instanceof Error)) {
    return new Error(String(e));
  }
  if (e instanceof postgres.PostgresError && e.code === PG_ADMIN_SHUTDOWN) {
    return new ShutdownSignal(e);
  }
  return e;
}
const idString = (id: Identifier) => `${id.schema}.${id.name}`;

/**
 * Whether the rows of a partitioned table may have changed because the set of
 * its partitions did. A new partition made by `CREATE TABLE` is empty.
 */
function partitionsChanged(
  prev: PublishedTableWithReplicaIdentity,
  next: PublishedTableWithReplicaIdentity,
  tag: string,
): boolean {
  return (
    tag !== 'CREATE TABLE' &&
    // Unknown for a schema stored before partitions were reported.
    prev.partitions !== undefined &&
    next.partitions !== undefined &&
    !deepEqual(prev.partitions, next.partitions)
  );
}

function specsByID(published: PublishedSchema) {
  return [
    // It would have been nice to use a CustomKeyMap here, but we rely on set-utils
    // operations which use plain Sets.
    new Map(published.tables.map(t => [t.oid, t])),
    new Map(published.indexes.map(i => [idString(i), i])),
  ] as const;
}

/**
 * Determines if an index was structurally changed (e.g. constraint dropped
 * and recreated with different columns) vs cosmetically changed (e.g. the
 * index spec changed because the table or a column was renamed).
 *
 * Compares boolean properties directly and resolves column names to their
 * stable attnums (pg_attribute `attnum`) for the column comparison.
 */
export function isIndexStructurallyChanged(
  prev: PublishedIndexSpec,
  next: PublishedIndexSpec,
  prevTables: Map<number, PublishedTableWithReplicaIdentity>,
  nextTables: Map<number, PublishedTableWithReplicaIdentity>,
): boolean {
  if (
    prev.unique !== next.unique ||
    prev.isPrimaryKey !== next.isPrimaryKey ||
    prev.isReplicaIdentity !== next.isReplicaIdentity ||
    prev.isImmediate !== next.isImmediate
  ) {
    return true;
  }

  const prevTable = findTableBySchemaAndName(
    prevTables,
    prev.schema,
    prev.tableName,
  );
  const nextTable = findTableBySchemaAndName(
    nextTables,
    next.schema,
    next.tableName,
  );
  if (!prevTable || !nextTable) {
    // Can't resolve tables; conservatively treat as changed.
    return true;
  }

  if ((prev.predicate === undefined) !== (next.predicate === undefined)) {
    return true;
  }
  if (prev.predicate && next.predicate) {
    let unresolved = false;
    const prevPredicate = mapIndexPredicateColumns(prev.predicate, name => {
      const pos = prevTable.columns[name]?.pos;
      if (pos === undefined) unresolved = true;
      return String(pos);
    });
    const nextPredicate = mapIndexPredicateColumns(next.predicate, name => {
      const pos = nextTable.columns[name]?.pos;
      if (pos === undefined) unresolved = true;
      return String(pos);
    });
    if (unresolved || !deepEqual(prevPredicate, nextPredicate)) {
      return true;
    }
  }

  const prevEntries = Object.entries(prev.columns);
  const nextEntries = Object.entries(next.columns);
  if (prevEntries.length !== nextEntries.length) {
    return true;
  }

  // Resolve column names → attnums and compare.
  const prevByAttnum = new Map<number | undefined, string>(
    prevEntries.map(([name, dir]) => [prevTable.columns[name]?.pos, dir]),
  );
  const nextByAttnum = new Map<number | undefined, string>(
    nextEntries.map(([name, dir]) => [nextTable.columns[name]?.pos, dir]),
  );

  if (prevByAttnum.has(undefined) || nextByAttnum.has(undefined)) {
    // Column not found in table spec; conservatively treat as changed.
    return true;
  }
  if (prevByAttnum.size !== nextByAttnum.size) {
    return true;
  }
  for (const [attnum, dir] of prevByAttnum) {
    if (nextByAttnum.get(attnum) !== dir) {
      return true;
    }
  }
  return false;
}

function findTableBySchemaAndName(
  tables: Map<number, PublishedTableWithReplicaIdentity>,
  schema: string,
  name: string,
): PublishedTableWithReplicaIdentity | undefined {
  for (const table of tables.values()) {
    if (table.schema === schema && table.name === name) {
      return table;
    }
  }
  return undefined;
}

function columnsByID(
  columns: Record<string, ColumnSpec>,
): Map<number, ColumnSpec & {name: string}> {
  const colsByID = new Map<number, ColumnSpec & {name: string}>();
  for (const [name, spec] of Object.entries(columns)) {
    // The `pos` field is the `attnum` in `pg_attribute`, which is a stable
    // identifier for the column in this table (i.e. never reused).
    colsByID.set(spec.pos, {...spec, name});
  }
  return colsByID;
}

function getMetadata(table: PublishedTableWithReplicaIdentity): TableMetadata {
  return {
    schemaOID: must(table.schemaOID),
    relationOID: table.oid,
    rowKey: Object.fromEntries(
      table.replicaIdentityColumns.map(k => [
        k,
        {attNum: table.columns[k].pos},
      ]),
    ),
  };
}

// The command tags that create a table and insert its rows before the event
// trigger for the end of the command fires.
const CREATES_TABLE_WITH_ROWS: ReadonlySet<string> = new Set([
  'CREATE TABLE AS',
  'SELECT INTO',
]);

// Avoid sending the `columns` from the Postgres MessageRelation message.
// They are not used downstream and the message can be large.
function makeRelation(relation: PostgresRelation): MessageRelation {
  // Avoid sending the `columns` from the Postgres MessageRelation message.
  // They are not used downstream and the message can be large.
  const {columns: _, keyColumns, replicaIdentity, ...rest} = relation;
  return {
    ...rest,
    rowKey: {
      columns: keyColumns,
      type: replicaIdentity,
    },
    // For now, deprecated columns are sent for backwards compatibility.
    // These can be removed when bumping the MIN_PROTOCOL_VERSION to 5.
    keyColumns,
    replicaIdentity,
  };
}

function summarizeSchemaForLog(schema: PublishedSchema) {
  return {
    tables: schema.tables.length,
    indexes: schema.indexes.length,
  };
}

function summarizeReplicationEventForLog(event: ReplicationEvent): JSONObject {
  const {schema, previousSchema, secret: _, ...eventWithoutSchemas} = event;
  return {
    ...eventWithoutSchemas,
    ...(schema !== undefined && {schema: summarizeSchemaForLog(schema)}),
    ...(previousSchema !== undefined && {
      previousSchema:
        previousSchema === null ? null : summarizeSchemaForLog(previousSchema),
    }),
  };
}

class UnsupportedSchemaChangeError extends Error {
  readonly name = 'UnsupportedSchemaChangeError';
  readonly description: string;
  readonly event: ReplicationEvent;

  constructor(
    description: string,
    event: ReplicationEvent,
    options?: ErrorOptions,
  ) {
    super(
      `Replication halted. Resync the replica to recover: ${description}`,
      options,
    );
    this.description = description;
    this.event = event;
  }
}

class MissingEventTriggerSupport extends Error {
  readonly name = 'MissingEventTriggerSupport';

  constructor(msg: string) {
    super(
      `${msg}. Schema changes cannot be reliably replicated without event trigger support.`,
    );
  }
}

// TODO(0xcadams): should this be a ProtocolError?
class ShutdownSignal extends AbortError {
  readonly name = 'ShutdownSignal';

  constructor(cause: unknown) {
    super(
      'shutdown signal received (e.g. another zero-cache taking over the replication stream)',
      {
        cause,
      },
    );
  }
}

function decodeLogicalMessage({content}: MessageMessage): string {
  return content instanceof Buffer
    ? content.toString('utf-8')
    : new TextDecoder().decode(content);
}

function parseLogicalMessageContent<T>(
  lc: LogContext,
  msg: MessageMessage,
  schema: v.Type<T>,
): T {
  const str = decodeLogicalMessage(msg);
  let json: unknown;
  try {
    json = JSON.parse(str);
  } catch (e) {
    return failParse(lc, msg, e, str);
  }
  return validateLogicalMessage(lc, msg, json, schema, () => str);
}

function validateLogicalMessage<T>(
  lc: LogContext,
  msg: MessageMessage,
  json: unknown,
  schema: v.Type<T>,
  contentForLog: () => string,
): T {
  try {
    return v.parse(json, schema, 'passthrough');
  } catch (e) {
    return failParse(lc, msg, e, contentForLog());
  }
}

/**
 * Logs and rethrows a parse failure. Any session that can call
 * `pg_logical_emit_message()` can emit a message with a prefix that the
 * zero-cache parses, so the content is untrusted: it is logged at `warn`
 * (callers skip the message, so there is nothing for an operator to fix in
 * zero-cache) without the content, which goes to `debug`, bounded.
 */
function failParse(
  lc: LogContext,
  msg: MessageMessage,
  e: unknown,
  content: string,
): never {
  const {content: _, ...header} = msg;
  lc.warn?.(`unable to parse logical message content: ${String(e)}`, {
    message: header,
    contentLength: content.length,
  });
  lc.debug?.(`unparseable logical message content`, {
    content: content.substring(0, 4096),
  });
  throw e;
}

/** A property of untrusted JSON, or `undefined` if there is no such property. */
function field(json: unknown, name: string): unknown {
  return typeof json === 'object' && json !== null && name in json
    ? (json as Record<string, unknown>)[name]
    : undefined;
}

// The identifying fields of an unverified ddl message, for the log. The
// values are untrusted, so only (bounded) strings are passed through.
function describeUnverifiedMessage(json: unknown): JSONObject {
  const str = (value: unknown) =>
    typeof value === 'string' ? value.substring(0, 200) : null;
  return {
    type: str(field(json, 'type')),
    tag: str(field(field(json, 'event'), 'tag')),
    query: str(field(field(json, 'context'), 'query')),
  };
}

function equalSecrets(a: string, b: string): boolean {
  const bufA = Buffer.from(a);
  const bufB = Buffer.from(b);
  return bufA.length === bufB.length && timingSafeEqual(bufA, bufB);
}
