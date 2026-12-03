import type {LogContext} from '@rocicorp/logger';
import {AbortError} from '../../../../../shared/src/abort-error.ts';
import {assert} from '../../../../../shared/src/asserts.ts';
import {stringify} from '../../../../../shared/src/bigint-json.ts';
import {CustomKeyMap} from '../../../../../shared/src/custom-key-map.ts';
import {must} from '../../../../../shared/src/must.ts';
import {promiseOrAbort} from '../../../../../shared/src/promise-race.ts';
import {Queue} from '../../../../../shared/src/queue.ts';
import {randInt} from '../../../../../shared/src/rand.ts';
import {resolver} from '../../../../../shared/src/resolver.ts';
import {JSON_STRINGIFIED, type JSONFormat} from '../../../types/lite.ts';
import {
  stateVersionFromString,
  stateVersionToString,
} from '../../../types/state-version.ts';
import type {
  BackfillCompleted,
  BackfillRequest,
  ChangeStreamMessage,
  Identifier,
  MessageBackfill,
} from '../protocol/current.ts';
import type {
  Cancelable,
  ChangeStreamMultiplexer,
  Listener,
} from './change-stream-multiplexer.ts';

function tableKey({schema, name}: Identifier) {
  return `${schema}.${name}`;
}

/**
 * A {@link MessageBackfill} or {@link BackfillCompleted} paired with the
 * approximate number of upstream bytes it represents. The BackfillManager uses
 * `byteSize` to bound the size of each replica transaction, committing and
 * reopening once {@link COMMIT_THRESHOLD_BYTES} is reached.
 */
export type BackfillMessage = {
  message: MessageBackfill | BackfillCompleted;
  byteSize: number;
};

type BackfillStreamer = (
  req: BackfillRequest,
) => AsyncGenerator<BackfillMessage>;

/**
 * Commit (and reopen) the current backfill transaction once this many bytes of
 * backfill data have accumulated in it. Bounds the size of a single replica
 * COMMIT/checkpoint so it can't monopolize the replica.
 */
const COMMIT_THRESHOLD_BYTES = 8 * 1024 * 1024;

/**
 * How many backfill messages the prefetch producer may read ahead of the
 * reservation-holding consumer loop. This bounds the in-memory buffer (~this
 * many {@link BackfillMessage}s, each up to the stream's flush threshold, e.g.
 * 64 KiB) while giving the consumer a supply of ready messages so it never
 * has to wait on the upstream COPY while holding the change-stream reservation.
 */
const BACKFILL_PREFETCH_CREDITS = 16;

/**
 * While the backfill holds an open transaction but its prefetch queue is empty
 * (i.e. the upstream is momentarily behind), the consumer polls for the next
 * message at this interval so that a replication transaction that begins
 * waiting mid-fetch can preempt the backfill within this bound, rather than
 * being blocked for the entire (possibly slow) upstream read.
 *
 * If stats indicate that these stalls are highly correlative with replication
 * lag (indicating that replication changes are waiting on these polls), we
 * can address this by adding an API to the change stream multiplexer that
 * would allow backfill to relinquish an in-progress commit on demand (i.e.
 * only if replication asks for a reservation).
 */
const BACKFILL_WAITER_POLL_MS = 10;

/** Interval at which in-progress backfill timing stats are logged. */
const BACKFILL_STATS_LOG_INTERVAL_MS = 10_000;

/** Sentinel enqueued by the prefetch producer when the backfill stream ends. */
const DONE = Symbol('backfill-done');
/** Sentinel returned by a polled dequeue that timed out (see {@link BACKFILL_WAITER_POLL_MS}). */
const POLL = Symbol('backfill-poll');

type Pull = BackfillMessage | typeof DONE | typeof POLL;

/**
 * Accumulated timing attribution for a single backfill run, logged
 * periodically to reveal where the backfill spends its time (and, in
 * particular, where the change-stream reservation is held). `produceMs`
 * accrues on the prefetch producer task and thus overlaps with the consumer's
 * `pushMs`; the others accrue on the reservation-holding consumer loop.
 */
type BackfillTimingStats = {
  start: number;
  lastLogged: number;
  messages: number;
  bytes: number;
  commits: number;
  stalls: number;
  produceMs: number;
  pushMs: number;
  reserveMs: number;
  stallMs: number;
  waitMs: number;
};

type RunningBackfillState = {
  request: BackfillRequest;
  minWatermark: string;
  /**
   * Aborted (with the reason, if any) when this backfill is stopped,
   * e.g. canceled.
   */
  stopped: AbortController;
};

const MIN_BACKOFF_INTERVAL_MS = 2_000;
const MAX_BACKOFF_INTERVAL_MS = 60_000;

type AwaitingStatusWatermark = {
  watermark: string;
  reached: () => void;
};

/**
 * The BackfillManager initiates backfills for BackfillRequests from the
 * change-streamer (i.e. unfinished backfills from previous sessions)
 * or for new backfills signaled by `create-table` or `add-column` messages
 * from the change-source.
 *
 * The BackfillManager registers itself as a change stream listener in order
 * to track necessary backfills, and potentially invalidate the in-progress
 * backfill (e.g. due to a schema change) so that it can be retried at a
 * new snapshot.
 *
 * The manager also handles low priority streaming of the backfill messages
 * using the {@link ChangeStreamMultiplexer}, implementing a policy of always
 * releasing its reservation if another producer (i.e. the main change stream)
 * has messages to stream.
 */
export class BackfillManager implements Cancelable, Listener {
  readonly #lc: LogContext;

  /**
   * Tracks the metadata of required backfills based on schema changes
   * and initial backfill requests.
   */
  readonly #requiredBackfills = new CustomKeyMap<Identifier, BackfillRequest>(
    tableKey,
  );
  readonly #changeStreamer: ChangeStreamMultiplexer;
  readonly #backfillStreamer: BackfillStreamer;
  readonly #jsonFormat: JSONFormat;

  /**
   * The current running backfill. The backfill request is always also in
   * `#requiredBackfills` (technically, it can be a subset of what's in
   * `#requiredBackfills`); the request is removed from `#requiredBackfills`
   * upon completion.
   */
  #runningBackfill: RunningBackfillState | null = null;

  /** The last seen watermark in the change stream. */
  #lastStatusWatermark: string | null = null;

  readonly #awaitingStatusWatermarks: AwaitingStatusWatermark[] = [];

  /** The watermark of the current transaction in the change stream. */
  #currentTxWatermark: string | null = null;

  readonly #commitThresholdBytes: number;

  /**
   * Aborted when the change stream is canceled. No further backfills are run.
   *
   * TODO: Thread this into the backfillStream so that upstream I/O can be
   * aborted.
   */
  readonly #controller = new AbortController();

  get #canceled() {
    return this.#controller.signal.aborted;
  }

  constructor(
    lc: LogContext,
    changeStreamer: ChangeStreamMultiplexer,
    backfillStreamer: BackfillStreamer,
    jsonFormat: JSONFormat = JSON_STRINGIFIED,
    minBackoffMs = MIN_BACKOFF_INTERVAL_MS,
    maxBackoffMs = MAX_BACKOFF_INTERVAL_MS,
    commitThresholdBytes = COMMIT_THRESHOLD_BYTES,
  ) {
    this.#lc = lc.withContext('component', 'backfill-manager');
    this.#changeStreamer = changeStreamer;
    this.#backfillStreamer = backfillStreamer;
    this.#jsonFormat = jsonFormat;
    this.#minBackoffMs = minBackoffMs;
    this.#maxBackoffMs = maxBackoffMs;
    this.#retryDelayMs = minBackoffMs;
    this.#commitThresholdBytes = commitThresholdBytes;
  }

  run(lastWatermark: string, initialRequests: BackfillRequest[]) {
    this.#lc.info?.(
      `starting backfill manager with ${initialRequests.length} initial requests`,
      {requests: initialRequests},
    );
    this.#lastStatusWatermark = lastWatermark;
    initialRequests.forEach(req =>
      this.#setRequiredBackfill('initial-request', req),
    );
    this.#checkAndStartBackfill();
  }

  #setLastStatusWatermark({watermark}: {watermark: string}) {
    // Only allow the watermark to move forward. This prevents a backfill
    // transaction (whose watermark is unrelated to change-stream state)
    // from moving the watermark backwards.
    if ((this.#lastStatusWatermark ?? '') < watermark) {
      this.#lastStatusWatermark = watermark;
      for (let i = this.#awaitingStatusWatermarks.length - 1; i >= 0; i--) {
        const awaiting = this.#awaitingStatusWatermarks[i];
        if (watermark >= awaiting.watermark) {
          awaiting.reached();
          this.#awaitingStatusWatermarks.splice(i, 1);
        }
      }
    }
  }

  #changeStreamReached(
    lc: LogContext,
    watermark: string,
  ): Promise<void> | null {
    if ((this.#lastStatusWatermark ?? '') < watermark) {
      const {promise, resolve: reached} = resolver();
      this.#awaitingStatusWatermarks.push({watermark, reached});
      lc.info?.(
        `waiting for change stream (at ${this.#lastStatusWatermark}) to reach ${watermark}`,
      );
      return promise;
    }
    return null;
  }

  readonly #minBackoffMs: number;
  readonly #maxBackoffMs: number;
  #retryDelayMs: number;
  #backfillRetryTimer: NodeJS.Timeout | undefined;

  #checkAndStartBackfill() {
    if (
      !this.#canceled &&
      !this.#backfillRetryTimer &&
      !this.#runningBackfill &&
      this.#requiredBackfills.size
    ) {
      // Pick a random backfill to avoid head-of-line blocking by a
      // problematic backfill (e.g. awaiting a primary key). This is
      // simpler that adding logic to classify (and declassify)
      // problematic backfills.
      const candidates = [...this.#requiredBackfills.values()];
      const request = candidates[randInt(0, candidates.length - 1)];
      const state = {
        request,
        minWatermark: '',
        stopped: new AbortController(),
      };
      const lc = this.#lc.withContext('table', request.table.name);

      this.#runningBackfill = state;
      void this.#runBackfill(lc, state)
        .then(() => {
          this.#stopRunningBackfill('backfill exited', state);
          this.#retryDelayMs = this.#minBackoffMs; // reset on success
        })
        // For unexpected errors (e.g. upstream replication slot
        // unavailability), retry with exponential backoff.
        .catch(e => {
          this.#stopRunningBackfill(String(e), state);
          this.#retryBackfillWithBackoff(e);
        });
    }
  }

  #retryBackfillWithBackoff(e: unknown) {
    if (this.#canceled) {
      this.#lc.debug?.(`not retrying backfill: change stream canceled`, e);
      return;
    }
    this.#lc.warn?.(
      `Error running backfill. Retrying in ${this.#retryDelayMs} ms`,
      e,
    );
    this.#backfillRetryTimer = setTimeout(() => {
      this.#backfillRetryTimer = undefined;
      this.#checkAndStartBackfill();
    }, this.#retryDelayMs);

    this.#retryDelayMs = Math.min(this.#retryDelayMs * 2, this.#maxBackoffMs);
  }

  async #runBackfill(lc: LogContext, state: RunningBackfillState) {
    const changeStream = this.#changeStreamer; // Purely for readability

    // backfillTx is set if and only if a changeStreamer reservation has been
    // acquired and the backfill stream is inside a transaction.
    let backfillTx: string | null = null;
    let uncommittedBytes = 0;

    const stats: BackfillTimingStats = {
      start: performance.now(),
      lastLogged: performance.now(),
      messages: 0,
      bytes: 0,
      commits: 0,
      stalls: 0,
      produceMs: 0,
      pushMs: 0,
      reserveMs: 0,
      stallMs: 0,
      waitMs: 0,
    };

    /**
     * @returns the new tx watermark, or null if backfill was cancelled
     */
    const beginTxFor = async (
      msg: MessageBackfill | BackfillCompleted,
    ): Promise<string | null> => {
      assert(backfillTx === null, 'Expected no active backfill transaction');
      const lastWatermark = await changeStream.reserve('backfill');
      try {
        // After obtaining the changeStream reservation, check if the stream
        // had changes that resulted in invalidating / canceling this backfill.
        if (
          state.stopped.signal.aborted ||
          (msg.tag === 'backfill' && msg.watermark < state.minWatermark)
        ) {
          if (!state.stopped.signal.aborted) {
            assert(msg.tag === 'backfill', 'Expected backfill message tag'); // TypeScript should have figured this out.
            this.#stopRunningBackfill(
              `row key change at ${state.minWatermark} ` +
                `postdates backfill watermark at ${msg.watermark}`,
              state,
            );
          }
          changeStream.release(lastWatermark);
          return null;
        }

        const {major, minor = 0n} = stateVersionFromString(lastWatermark);
        let tx = stateVersionToString({
          major,
          minor: BigInt(minor) + 1n,
        });

        if (tx < msg.watermark) {
          // At this point it must be the case that the #changeStreamReached()
          // the backfill watermark (possibly via a status message, which does
          // not advance the reservation watermark). Given that guarantee,
          // ensure that the version of the backfill transaction is at least up
          // to the backfill watermark, so that the database state version is
          // never earlier than the version of any backfilled rows.
          tx = msg.watermark;
        }

        void changeStream.push([
          'begin',
          {tag: 'begin', json: this.#jsonFormat, skipAck: true},
          {commitWatermark: tx},
        ]);
        return (backfillTx = tx);
      } catch (e) {
        changeStream.release(lastWatermark);
        throw e;
      }
    };

    const commitTx = () => {
      if (backfillTx) {
        void changeStream.push([
          'commit',
          {tag: 'commit'},
          {watermark: backfillTx},
        ]);
        changeStream.release(backfillTx);
        stats.commits++;
      }
      backfillTx = null;
      uncommittedBytes = 0;
    };

    // === Prefetch producer ===
    //
    // The backfill stream (an upstream Postgres COPY) is drained on a separate
    // task into a bounded queue, so that the reservation-holding consumer loop
    // below never blocks on the upstream read while it holds the change-stream
    // reservation. `credits` bounds how far the producer runs ahead; the
    // consumer returns a credit for every message it takes.
    const ready = new Queue<Pull>();
    const credits = new Queue<1>();
    for (let i = 0; i < BACKFILL_PREFETCH_CREDITS; i++) {
      credits.enqueue(1);
    }
    let stopProducer = false;

    // Wakes a consumer blocked awaiting the next prefetched message so a
    // canceled backfill unwinds promptly.
    const onCancel = () =>
      ready.enqueueRejection(new AbortError('backfill canceled'));
    if (!this.#canceled) {
      this.#controller.signal.addEventListener('abort', onCancel);
    }

    const producer = (async () => {
      try {
        let t0 = performance.now();
        for await (const value of this.#backfillStreamer(state.request)) {
          stats.produceMs += performance.now() - t0;
          await credits.dequeue(); // wait for buffer space (flow control)
          if (stopProducer || this.#canceled) {
            ready.enqueueRejection(new AbortError('backfill canceled'));
            return;
          }
          ready.enqueue(value);
          t0 = performance.now();
        }
        ready.enqueue(DONE);
      } catch (e) {
        ready.enqueueRejection(e);
      }
    })();
    // The producer routes errors through `ready` and never rejects; guard
    // anyway so that leaving it un-awaited on the cancellation path (below)
    // cannot surface as an unhandled rejection.
    void producer.catch(() => {});

    // === Consumer ===

    // Fetches the next item from the prefetch queue. If a transaction is open
    // but the queue is empty (the producer/upstream is momentarily behind),
    // polls so that a replication transaction that begins waiting during the
    // upstream read can preempt the backfill: rather than hold the reservation
    // for the whole read, commit and release, letting replication proceed.
    const nextItem = async (): Promise<BackfillMessage | typeof DONE> => {
      // Fast path: a message is already buffered, or there's no reservation to
      // protect. Take it without altering transaction boundaries. `POLL` is
      // never enqueued (only used as a dequeue timeout value), so the result is
      // always a message or DONE.
      if (backfillTx === null || ready.size() > 0) {
        const n = ready.dequeue();
        const v = n instanceof Promise ? await n : n;
        return v as BackfillMessage | typeof DONE;
      }
      // Slow path: holding a reservation with an empty queue.
      for (;;) {
        if (backfillTx !== null && changeStream.waiterDelay() > 0) {
          commitTx(); // yield the stream to the waiting replication txn
        }
        const n =
          backfillTx !== null
            ? ready.dequeue(POLL, BACKFILL_WAITER_POLL_MS)
            : ready.dequeue(); // released: just wait for the next message
        const t0 = performance.now();
        const v = n instanceof Promise ? await n : n;
        if (v === POLL) {
          stats.stallMs += performance.now() - t0; // timed out; re-check waiter
          continue;
        }
        if (n instanceof Promise) {
          stats.stallMs += performance.now() - t0;
          stats.stalls++;
        }
        return v;
      }
    };

    try {
      for (;;) {
        const item = await nextItem();
        if (item === DONE) {
          break;
        }
        // Allow the producer to fetch the next message concurrently with the
        // processing (and downstream push) of this one.
        credits.enqueue(1);

        if (this.#canceled) {
          // Returning finalizes the backfill stream (and the upstream resources
          // it holds) via the producer's `finally`. The reservation, if held,
          // does not need to be released since the change stream is gone.
          lc.info?.(`backfill stream canceled: change stream canceled`);
          return;
        }
        const {message: msg, byteSize} = item;

        // Before sending any backfill message, the main replication stream
        // must reach the backfill (snapshot) watermark. Otherwise, snapshot
        // rows can constitute "future" state (e.g. phantom rows at keys that
        // the stream has yet to move or insert) that the subsequent
        // replication changes conflict with (e.g. on unique indexes).
        const waitForChangeStream = this.#changeStreamReached(
          lc,
          msg.watermark,
        );

        // Commit (and later reopen) the transaction if the main stream is
        // waiting on the reservation, if we must wait for the main stream, or
        // if the size of current transaction has reached the commit threshold.
        if (
          backfillTx &&
          (changeStream.waiterDelay() > 0 ||
            waitForChangeStream ||
            uncommittedBytes >= this.#commitThresholdBytes)
        ) {
          commitTx();
        }

        if (waitForChangeStream) {
          const t0 = performance.now();
          // Exit promptly (via the error path) if the backfill is canceled
          // while waiting, releasing its upstream resources.
          await promiseOrAbort(waitForChangeStream, state.stopped.signal);
          const elapsed = performance.now() - t0;
          stats.waitMs += elapsed;
          lc.info?.(
            `change stream reached ${msg.watermark} ` +
              `after waiting ${Math.round(elapsed)} ms`,
          );
        }

        if (
          msg.tag === 'backfill' &&
          msg.rowValues.length > 0 &&
          msg.relation.rowKey.columns.length === 0
        ) {
          throw new MissingRowKeyError(state.request);
        }

        // Reserve the changeStreamer if not in a transaction.
        if (backfillTx === null) {
          const t0 = performance.now();
          backfillTx = await beginTxFor(msg);
          stats.reserveMs += performance.now() - t0;
          if (backfillTx === null) {
            lc.info?.(
              `backfill stream canceled: ${state.stopped.signal.reason}`,
              state.request,
            );
            this.#checkAndStartBackfill(); // start the next backfill if present
            return; // this backfill is canceled
          }
        }

        // `await` to allow the change streamer to exert back pressure
        // on backfills.
        const t0 = performance.now();
        await changeStream.push(['data', msg]);
        stats.pushMs += performance.now() - t0;
        uncommittedBytes += byteSize;
        stats.messages++;
        stats.bytes += byteSize;

        this.#maybeLogBackfillStats(lc, stats);
      }

      lc.debug?.(`backfill stream exited`);
    } finally {
      // Flush any open tx and release the stream reservation (including on
      // mid-transaction errors) before awaiting producer cleanup, so other
      // producers (e.g. main replication) are never blocked or wedged.
      if (backfillTx && !this.#canceled) {
        commitTx();
      }
      stopProducer = true;
      credits.enqueue(1);
      // The producer can potentially be hung on upstream I/O.
      // TODO: Thread AbortSignal logic into the backfillStreamer.
      if (!this.#canceled) {
        await producer;
      }
      this.#controller.signal.removeEventListener('abort', onCancel);
      this.#logBackfillStats(lc, stats);
    }
  }

  #maybeLogBackfillStats(lc: LogContext, stats: BackfillTimingStats) {
    const now = performance.now();
    if (now - stats.lastLogged >= BACKFILL_STATS_LOG_INTERVAL_MS) {
      this.#logBackfillStats(lc, stats);
      stats.lastLogged = now;
    }
  }

  /**
   * Logs where the backfill spent its time. `produceMs` (upstream read +
   * parse/decode) accrues on the prefetch producer concurrently with the
   * consumer's `pushMs` (downstream backpressure), so the two can overlap and
   * their sum can exceed `elapsedMs`. `reserveMs` is time spent (re)acquiring
   * the change-stream reservation, and `stallMs` is time the consumer waited on
   * an empty prefetch queue (i.e. blocked on the upstream) — a large `stallMs`
   * indicates an upstream-bound backfill. `waitMs` is time spent waiting
   * (without the reservation) for the change stream to reach the backfill
   * watermark, during which the upstream snapshot is held open.
   */
  #logBackfillStats(lc: LogContext, stats: BackfillTimingStats) {
    const elapsed = performance.now() - stats.start;
    lc.info?.(`backfill timing`, {
      messages: stats.messages,
      bytes: stats.bytes,
      commits: stats.commits,
      stalls: stats.stalls,
      elapsedMs: Math.round(elapsed),
      produceMs: Math.round(stats.produceMs),
      pushMs: Math.round(stats.pushMs),
      reserveMs: Math.round(stats.reserveMs),
      stallMs: Math.round(stats.stallMs),
      waitMs: Math.round(stats.waitMs),
      throughputKBps:
        elapsed > 0 ? Math.round(stats.bytes / 1024 / (elapsed / 1000)) : 0,
    });
  }

  #backfillRunningFor(table: Identifier): RunningBackfillState | null {
    const state = this.#runningBackfill;
    return state?.request.table.schema === table.schema &&
      state.request.table.name === table.name
      ? state
      : null;
  }

  /**
   * Stops the running backfill for the specified `reason`. If `instance` is
   * specified, the running backfill is stopped only if it is that instance.
   * This allows the running backfill itself to clear backfill state without
   * accidentally stopping a different (e.g. subsequent) backfill.
   */
  #stopRunningBackfill(reason?: string, instance?: RunningBackfillState) {
    const backfill = this.#runningBackfill;
    if (backfill && backfill === (instance ?? backfill)) {
      backfill.stopped.abort(reason);
      this.#runningBackfill = null;
      reason && this.#lc.info?.(`canceling backfill:`, reason);
    }
  }

  #setRequiredBackfill(source: string, req: BackfillRequest) {
    const action = this.#requiredBackfills.has(req.table) ? 'updated' : 'added';
    this.#lc.info?.(`Backfill ${action}: ${source}`, {backfill: req});
    this.#requiredBackfills.set(req.table, req);
  }

  #deleteRequiredBackfill(source: string, id: Identifier) {
    const req = this.#requiredBackfills.get(id);
    if (req) {
      const action = source === 'backfill-completed' ? 'completed' : 'dropped';
      this.#lc.info?.(`Backfill ${action}: ${source}`, {backfill: req});
      this.#requiredBackfills.delete(id);
    }
  }

  /**
   * Implements {@link Listener.onChange()}, invoked by the
   * {@link ChangeStreamMultiplexer}.
   */
  onChange(message: ChangeStreamMessage): void {
    if (message[0] === 'begin') {
      this.#currentTxWatermark = message[2].commitWatermark;
      return;
    }
    if (message[0] === 'commit') {
      this.#currentTxWatermark = null;
      this.#setLastStatusWatermark(message[2]);
      // Every commit is a candidate for starting the next backfill
      // (if one is not currently running).
      this.#checkAndStartBackfill();
      return;
    }
    if (message[0] === 'status') {
      this.#setLastStatusWatermark(message[2]);
      return;
    }
    if (message[0] !== 'data') {
      return;
    }
    const change = message[1];
    const {tag} = change;
    switch (tag) {
      case 'update-table-metadata': {
        const {table, new: metadata} = change;
        const backfillRequest = this.#requiredBackfills.get(table);
        if (backfillRequest) {
          this.#setRequiredBackfill(tag, {
            ...backfillRequest,
            table: {...backfillRequest.table, metadata},
          });
          if (this.#backfillRunningFor(table)) {
            this.#stopRunningBackfill(`TableMetadata updated`);
          }
        }
        break;
      }
      case 'create-table': {
        const {
          spec: {schema, name},
          metadata = null,
          backfill,
        } = change;

        if (backfill) {
          this.#setRequiredBackfill(tag, {
            table: {schema, name, metadata},
            columns: Object.fromEntries(
              Object.entries(backfill).map(([col, id]) => [col, {id}]),
            ),
          });
        }
        break;
      }
      case 'rename-table': {
        const {old, new: newTable} = change;
        const backfillRequest = this.#requiredBackfills.get(old);
        if (backfillRequest) {
          const {schema, name} = newTable;
          this.#deleteRequiredBackfill(tag, old);
          this.#setRequiredBackfill(tag, {
            ...backfillRequest,
            table: {...backfillRequest.table, schema, name},
          });
          if (this.#backfillRunningFor(old)) {
            this.#stopRunningBackfill(`table renamed`);
          }
        }
        break;
      }
      case 'drop-table': {
        const {id} = change;
        const backfillRequest = this.#requiredBackfills.get(id);
        if (backfillRequest) {
          this.#deleteRequiredBackfill(tag, id);
          if (this.#backfillRunningFor(id)) {
            this.#stopRunningBackfill(`table dropped`);
          }
        }
        break;
      }
      case 'add-column': {
        const {
          table,
          tableMetadata: metadata = null,
          column,
          backfill,
        } = change;
        if (backfill) {
          const backfillRequest = this.#requiredBackfills.get(table);
          if (!backfillRequest) {
            this.#setRequiredBackfill(tag, {
              table: {...table, metadata},
              columns: {[column.name]: {id: backfill}},
            });
          } else {
            this.#setRequiredBackfill(tag, {
              ...backfillRequest,
              table: {...backfillRequest.table, metadata},
              columns: {
                ...backfillRequest.columns,
                [column.name]: {id: backfill},
              },
            });
            // Note: The running backfill need not be canceled if a
            //   new column is added. The new column will be backfilled
            //   by its own stream after the current backfill completes.
          }
        }
        break;
      }
      case 'update-column': {
        const {
          table,
          old: {name: oldName},
          new: {name: newName},
        } = change;
        if (oldName !== newName) {
          const backfillRequest = this.#requiredBackfills.get(table);
          if (backfillRequest && oldName in backfillRequest.columns) {
            const {[oldName]: colSpec, ...otherCols} = backfillRequest.columns;
            this.#setRequiredBackfill(tag, {
              ...backfillRequest,
              columns: {...otherCols, [newName]: colSpec},
            });
            const backfill = this.#backfillRunningFor(table);
            if (backfill && oldName in backfill.request.columns) {
              this.#stopRunningBackfill(`column renamed`);
            }
          }
        }
        break;
      }
      case 'drop-column': {
        const {table, column} = change;
        const backfillRequest = this.#requiredBackfills.get(table);
        if (backfillRequest && column in backfillRequest.columns) {
          const {[column]: _excluded, ...remaining} = backfillRequest.columns;
          if (Object.keys(remaining).length === 0) {
            this.#deleteRequiredBackfill(tag, table);
          } else {
            this.#setRequiredBackfill(tag, {
              ...backfillRequest,
              columns: remaining,
            });
          }
          const backfill = this.#backfillRunningFor(table);
          if (backfill && column in backfill.request.columns) {
            this.#stopRunningBackfill(`column dropped`);
          }
        }
        break;
      }
      case 'update': {
        const {relation, key, new: row} = change;
        const backfill = this.#backfillRunningFor(relation);
        const txWatermark = must(this.#currentTxWatermark, `not in a tx`);
        if (backfill?.request.table.metadata && key !== null) {
          // A corner case that backfill is unable to correctly handle is
          // when a row's key changes; this is decomposed into a delete
          // of the old key and a set of the new key in the replica change
          // log, at which point the backfill algorithm assumes that the
          // (old) row is deleted but does not know to backfill the new row.
          // In these corner cases, the current backfill is canceled and
          // retried if its version precedes this update.
          for (const col of Object.keys(
            backfill.request.table.metadata.rowKey,
          )) {
            if (key[col] !== row[col]) {
              backfill.minWatermark = txWatermark;
              this.#lc.info?.(
                `key for row as changed (col: ${col}). ` +
                  `backfill data must not predate ${backfill.minWatermark}`,
              );
              break;
            }
          }
        }
        break;
      }
      case 'backfill-completed': {
        const {relation, columns} = change;
        const backfillRequest = this.#requiredBackfills.get(relation);
        assert(
          backfillRequest,
          () => `No BackfillRequest completed backfill ${stringify(change)}`,
        );
        const remaining = Object.entries(backfillRequest.columns).filter(
          ([col]) =>
            !(columns.includes(col) || relation.rowKey.columns.includes(col)),
        );
        if (remaining.length === 0) {
          this.#deleteRequiredBackfill(tag, relation);
        } else {
          this.#setRequiredBackfill(tag, {
            ...backfillRequest,
            columns: Object.fromEntries(remaining),
          });
        }
        // Technically the backfill is already stopping, but this method
        // cleans up the state that tracks it.
        this.#stopRunningBackfill();
        break;
      }
    }
  }

  cancel(): void {
    this.#controller.abort('canceled');
    this.#stopRunningBackfill(`change stream canceled`);
    clearTimeout(this.#backfillRetryTimer);
    this.#backfillRetryTimer = undefined;

    // Wake up a backfill that is waiting for the change stream to reach a
    // watermark. The change stream never will, and the backfill must be
    // allowed to unwind (and release its upstream resources) rather than
    // remain suspended forever.
    for (const {reached} of this.#awaitingStatusWatermarks.splice(0)) {
      reached();
    }
  }
}

abstract class BackfillStreamError extends Error {
  constructor(bf: BackfillRequest, msg: string, cause?: unknown) {
    super(
      `Cannot backfill ${bf.table.schema}.${bf.table.name}` +
        `[${Object.keys(bf.columns).join(',')}]: ${msg}`,
      {cause},
    );
  }
}

/**
 * Background: The zero-cache supports replication of tables without a
 * PRIMARY KEY to facilitate the onboarding process. These rows can be
 * INSERT'ed, but postgres will rightfully prohibit UPDATEs and DELETEs
 * on such tables because the rows cannot be identified by a key. Supporting
 * this mode of replication allows the user to "fix" the setup by adding the
 * primary key, after which the table can be published downstream without
 * requiring a resync of the data.
 *
 * In terms of backfill, however, non-empty tables without a row key **cannot**
 * be backfilled, because backfill retries would result in writing duplicating
 * rows. (Empty tables, on the other hand, are fine because there is no data
 * to be deduped.)
 *
 * The MissingRowKeyError is used to signal that the table cannot be backfilled
 * in its current state. For simplicity, it is handled like runtime errors and
 * retried with backoff, with which it can eventually succeed if (1) a primary
 * key is added or (2) the table is emptied, e.g. via a TRUNCATE.
 */
class MissingRowKeyError extends BackfillStreamError {
  readonly name = 'MissingRowKeyError';

  constructor(bf: BackfillRequest, cause?: unknown) {
    super(bf, `"${bf.table.name}" is missing a PRIMARY KEY`, cause);
  }
}

/**
 * Error type for backfill stream implementations to throw indicating that
 * the backfill request failed due to a schema incompatibility error. This
 * type of error does not need exponential backoff, as the retry happens
 * naturally once the invalidating schema change is processed and committed.
 */
export class SchemaIncompatibilityError extends BackfillStreamError {
  readonly name = 'SchemaIncompatibilityError';

  constructor(bf: BackfillRequest, msg: string, cause?: unknown) {
    super(bf, msg, cause);
  }
}
