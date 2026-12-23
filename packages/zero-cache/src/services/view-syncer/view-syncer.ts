import {Lock} from '@rocicorp/lock';
import type {LogContext} from '@rocicorp/logger';
import type {Row} from 'postgres';
import {
  manualSpan,
  startAsyncSpan,
  startSpan,
} from '../../../../otel/src/span.ts';
import {newArray} from '../../../../shared/src/arrays.ts';
import {assert, unreachable} from '../../../../shared/src/asserts.ts';
import {CustomKeyMap} from '../../../../shared/src/custom-key-map.ts';
import {getOrInsertComputed} from '../../../../shared/src/map.ts';
import {must} from '../../../../shared/src/must.ts';
import {randInt} from '../../../../shared/src/rand.ts';
import {resolver} from '../../../../shared/src/resolver.ts';
import type {AST} from '../../../../zero-protocol/src/ast.ts';
import type {ChangeDesiredQueriesMessage} from '../../../../zero-protocol/src/change-desired-queries.ts';
import {type ClientSchema} from '../../../../zero-protocol/src/client-schema.ts';
import type {
  InitConnectionBody,
  InitConnectionMessage,
} from '../../../../zero-protocol/src/connect.ts';
import type {ErroredQuery} from '../../../../zero-protocol/src/custom-queries.ts';
import type {Row as ZeroRow} from '../../../../zero-protocol/src/data.ts';
import type {DeleteClientsMessage} from '../../../../zero-protocol/src/delete-clients.ts';
import {ErrorKind} from '../../../../zero-protocol/src/error-kind.ts';
import {ErrorOrigin} from '../../../../zero-protocol/src/error-origin.ts';
import {
  isProtocolError,
  ProtocolError,
  type TransformFailedBody,
} from '../../../../zero-protocol/src/error.ts';
import type {UnparsedInspectUpMessage} from '../../../../zero-protocol/src/inspect-up.ts';
import type {UpdateAuthMessage} from '../../../../zero-protocol/src/update-auth.ts';
import {ChangeType} from '../../../../zql/src/ivm/change-type.ts';
import {clampTTL, MAX_TTL_MS} from '../../../../zql/src/query/ttl.ts';
import {isAuthErrorBody, type Auth} from '../../auth/auth.ts';
import {
  transformAndHashQuery,
  type TransformedAndHashed,
} from '../../auth/read-authorizer.ts';
import type {NormalizedZeroConfig} from '../../config/normalize.ts';
import type {
  CustomQueryTransformer,
  HashedTransformResponse,
} from '../../custom-queries/transform-query.ts';
import {LogThrottle} from '../../observability/log-throttle.ts';
import {
  getOrCreateCounter,
  getOrCreateLatencyHistogram,
  getOrCreateNativeHistogram,
  getOrCreateUpDownCounter,
  getOrCreateValueHistogram,
} from '../../observability/metrics.ts';
import type {InspectorDelegate} from '../../server/inspector-delegate.ts';
import {clientGroupLogID} from '../../types/client-group-log-id.ts';
import type {ViewSyncerDownstream} from '../../types/downstream.ts';
import {
  getLogLevel,
  ProtocolErrorWithLevel,
  wrapWithProtocolError,
} from '../../types/error-with-level.ts';
import type {LexiVersion} from '../../types/lexi-version.ts';
import type {PostgresDB} from '../../types/pg.ts';
import {rowIDString, type RowKey} from '../../types/row-key.ts';
import type {ShardID} from '../../types/shards.ts';
import type {Source} from '../../types/streams.ts';
import {Subscription} from '../../types/subscription.ts';
import type {ReplicaState} from '../replicator/replicator.ts';
import {ZERO_VERSION_COLUMN_NAME} from '../replicator/schema/replication-state.ts';
import type {ActivityBasedService} from '../service.ts';
import {
  AdvancementMetrics,
  type AdvancementOutcome,
} from './advancement-metrics.ts';
import type {BatchPacer} from './batch-pacer.ts';
import {
  ClientHandler,
  startPoke,
  type PatchToVersion,
  type MultiPokeHandler,
  type PokeHandler,
  type RowPatch,
} from './client-handler.ts';
import type {
  ConnectionContext,
  ConnectionContextManager,
  ConnectionSelector,
  ConnectionValidation,
} from './connection-context-manager.ts';
import {
  ClientNotFoundError,
  CVRStore,
  PinnedUserMismatchError,
} from './cvr-store.ts';
import {CVRUpdater} from './cvr.ts';
import {
  classifyQueriesForHydration,
  CVRConfigDrivenUpdater,
  CVRQueryDrivenUpdater,
  nextEvictionTime,
  type CVRSnapshot,
  type RowUpdate,
} from './cvr.ts';
import type {DrainCoordinator} from './drain-coordinator.ts';
import {E2EServingLagTracker} from './e2e-serving-lag.ts';
import {HydrationBudget, type MonotonicClock} from './hydration-budget.ts';
import {HydrationCircuitBreaker} from './hydration-circuit-breaker.ts';
import {handleInspect} from './inspect-handler.ts';
import {clientSchemaKey, type OutputRow} from './pipeline-donors.ts';
import type {
  AbandonedQuery,
  CostBasedAdvance,
  PipelineDriver,
  QueryInfo,
  RowChange,
} from './pipeline-driver.ts';
import {planWarningMessage} from './plan-warnings.ts';
import {shouldCutOffPush, type ShouldCutOffPush} from './push-cutoff.ts';
import {QueryCoveringIndex} from './query-covering.ts';
import {queryShape} from './query-shape.ts';
import {
  cmpVersions,
  EMPTY_CVR_VERSION,
  versionFromString,
  versionString,
  versionToCookie,
  type ClientQueryRecord,
  type CustomQueryRecord,
  type CVRVersion,
  type InternalQueryRecord,
  type NullableCVRVersion,
  type QueryRecord,
  type RowID,
} from './schema/types.ts';
import {ResetPipelinesSignal} from './snapshotter.ts';
import {tracer} from './tracer.ts';
import {
  ttlClockAsNumber,
  ttlClockFromNumber,
  type TTLClock,
} from './ttl-clock.ts';

const PROTOCOL_VERSION_ATTR = 'protocol.version';

type QueryCoverageHydrationPath = 'add' | 'hydrate-unchanged';

type QueryCoverageShadowHit = {
  readonly coveredQueryHash: string;
  readonly coveredTransformationHash: string;
  readonly coveredQueryName?: string | undefined;
  readonly coveringQueryHash: string;
  readonly coveringTransformationHash: string;
  readonly coveringQueryName?: string | undefined;
};

export interface ViewSyncer {
  initConnection(
    selector: ConnectionSelector,
    initConnectionMessage: InitConnectionMessage,
  ): Source<ViewSyncerDownstream>;

  changeDesiredQueries(
    selector: ConnectionSelector,
    msg: ChangeDesiredQueriesMessage,
  ): Promise<void>;

  deleteClients(
    selector: ConnectionSelector,
    msg: DeleteClientsMessage,
  ): Promise<string[]>;

  inspect(
    selector: ConnectionSelector,
    msg: UnparsedInspectUpMessage,
  ): Promise<void>;
  updateAuth(
    selector: ConnectionSelector,
    msg: UpdateAuthMessage,
    authRevisionChanged: boolean,
  ): Promise<void>;

  // Connection context management is owned by the view syncer for disconnect cleanup.
  connContextManager: ConnectionContextManager;

  readonly queryCount: number;
  readonly rowCount: number;
  /**
   * The time its queries took to hydrate, which its client group's
   * reconnect costs the view-syncer it lands on.
   */
  readonly hydrationTimeMs: number;
  readonly createdAtMs: number;
  readonly servedVersion: string | null;
  readonly servingLagEligible: boolean;
  /**
   * Whether the client group is waiting for the API server to respond to a
   * transform or validation request, during which it is not sent changes.
   */
  readonly awaitingAPIServer: boolean;

  // Shared-advance eligibility telemetry: which transformed queries this
  // client group runs, and the identity of its client schema. Pipelines with
  // the same (clientSchemaKey, transformationHash) across client groups do
  // identical IVM advance work today; the ratio of total to unique pipelines
  // on a sync worker is the dedup factor available to shared advancement.
  pipelineHashes(): readonly PipelineHashInfo[];
  readonly clientSchemaKey: string | undefined;
}

export type PipelineHashInfo = {
  readonly transformationHash: string;
  // Internal queries (lmids, mutationResults) embed the clientGroupID in
  // their AST, so they can never be shared across client groups.
  readonly internal: boolean;
  readonly queryName: string | undefined;
};

export type SyncContext = ConnectionSelector & {
  readonly profileID: string | null;
  readonly baseCookie: string | null;
  readonly protocolVersion: number;
  readonly httpCookie: string | undefined;
  readonly origin: string | undefined;
  readonly userID: string | undefined;
  readonly auth: Auth | undefined;
};

const DEFAULT_KEEPALIVE_MS = 5_000;

function randomID() {
  return randInt(1, Number.MAX_SAFE_INTEGER).toString(36);
}

function shutdownBeforeInitializationError(): ProtocolErrorWithLevel {
  return new ProtocolErrorWithLevel(
    {
      kind: ErrorKind.Internal,
      message: 'shut down before initialization completed',
      origin: ErrorOrigin.ZeroCache,
    },
    'warn',
  );
}

type SetTimeout = (
  fn: (...args: unknown[]) => void,
  delay?: number,
) => ReturnType<typeof setTimeout>;

/**
 * We update the ttlClock in flush that writes to the CVR but
 * some flushes do not write to the CVR and in those cases we
 * use a timer to update the ttlClock every minute.
 */
export const TTL_CLOCK_INTERVAL = 60_000;

/**
 * This is some extra time we delay the TTL timer to allow for some
 * slack in the timing of the timer. This is to allow multiple evictions
 * to happen in a short period of time without having to wait for the
 * next tick of the timer.
 */
export const TTL_TIMER_HYSTERESIS = 50; // ms

/**
 * A slow query is typically slow for every client group that runs it, so
 * slow hydrations are logged at most once per query shape per this window,
 * per process. See {@link LogThrottle}.
 */
const SLOW_HYDRATION_LOG_WINDOW_MS = 5 * 60_000;

/** See `ViewSyncerService.#logRebuilds()`. */
const REBUILD_LOG_INTERVAL_MS = 60_000;
const REBUILD_LOG_MIN_MS = 1000;

function newRebuildLog() {
  return {
    /** The batches that hydrated queries again. */
    batches: 0,
    /** How many of them were not read, which hydrates every query again. */
    batchesNotRead: 0,
    /** The queries that they abandoned, and why. */
    queries: 0,
    estimate: 0,
    read: 0,
    cutoff: 0,
    /** How many of those were hydrated again, and how long that took. */
    hydrated: 0,
    hydrationTimeMs: 0,
    /** How many were removed instead. */
    timedOut: 0,
    rejectedByCircuitBreaker: 0,
    evictedForHydrationBudget: 0,
  };
}

// Shared by all ViewSyncers in the process, so that a query shape is
// throttled across client groups.
const slowHydrationLogThrottle = new LogThrottle({
  windowMs: SLOW_HYDRATION_LOG_WINDOW_MS,
});

type CustomQueryTransformMode = 'all' | 'missing';

type HydrationQuery = {
  id: string;
  ast: AST;
  transformationHash: string;
  name?: string | undefined;
};

type HydrationPassStats = {
  activeHydratedQueries: number;
  inactiveHydratedQueries: number;
};

export class ViewSyncerService implements ViewSyncer, ActivityBasedService {
  readonly id: string;
  readonly createdAtMs = Date.now();
  // Centralized connection/group auth bookkeeping plus maintenance policy.
  // Network validation still happens in ViewSyncerService.
  readonly connContextManager: ConnectionContextManager;

  readonly #shard: ShardID;
  readonly #lc: LogContext;
  readonly #pipelines: PipelineDriver;
  readonly #stateChanges: Subscription<ReplicaState>;
  readonly #drainCoordinator: DrainCoordinator;
  readonly #keepaliveMs: number;
  readonly #slowHydrateThreshold: number;
  readonly #hydrationCircuitBreaker: HydrationCircuitBreaker;

  // The ViewSyncerService is only started in response to a connection,
  // so #lastConnectTime is always initialized to now(). This is necessary
  // to handle race conditions in which, e.g. the replica is ready and the
  // CVR is accessed before the first connection sends a request.
  //
  // Note: It is fine to update this variable outside of the lock.
  #lastConnectTime = Date.now();

  /**
   * The TTL clock is used to determine the time at which queries are considered
   * expired.
   */
  #ttlClock: TTLClock | undefined;

  /**
   * The base time for the TTL clock. This is used to compute the current TTL
   * clock value. The first time a connection is made, this is set to the
   * current time. On subsequent connections, the TTL clock is computed as the
   * difference between the current time and this base time.
   *
   * Every time we write the ttlClock this is update to the current time. That
   * way we can compute how much time has passed since the last time we set the
   * ttlClock. When we set the ttlClock we just increment it by the amount of
   * time that has passed since the last time we set it.
   */
  #ttlClockBase = Date.now();

  /**
   * We update the ttlClock every minute to ensure that it is not too much
   * out of sync with the current time.
   */
  #ttlClockInterval: ReturnType<SetTimeout> | 0 = 0;

  // Note: It is okay to add/remove clients without acquiring the lock.
  readonly #clients = new Map<string, ClientHandler>();

  // Serialize on this lock for:
  // (1) storage or database-dependent operations
  // (2) updating member variables.
  readonly #lock = new Lock();
  #lockHeld = false;
  readonly #cvrStore: CVRStore;
  readonly #stopped = resolver();

  /**
   * Set when {@link #cleanup} begins. Lock tasks that were in flight when the
   * view-syncer was stopped may still complete after the timers have been
   * cleared; this flag prevents them from scheduling new timers, which would
   * otherwise outlive the service (and retain everything it references).
   */
  #shuttingDown = false;
  readonly #initialized = resolver<'initialized'>();
  // Whether an initConnection has resolved #initialized, i.e. the CVR has
  // been given its client schema.
  #hasInitialized = false;

  #cvr: CVRSnapshot | undefined;
  /**
   * Indicates whether the query pipelines have completed initial catch-up and
   * hydration with the CVR snapshot, and are ready for steady-state operation.
   *
   * - When `false`: The syncer is in its initial catch-up phase. The replica
   *   advances without diffs until it reaches `cvr.version.stateVersion`,
   *   after which `#maybeHydratePipelines` hydrates queries.
   * - When `true`: Pipelines are fully populated and in steady-state; replica
   *   changes advance incrementally via `#advancePipelines`, and client query
   *   updates are processed via `#syncQueryPipelineSet`.
   *
   * Resets to `false` if `#advancePipelines` returns a `ResetPipelinesSignal`
   * and pipelines must be reset and rehydrated, or if the CVR is reloaded
   * (see `#resetPipelinesForReloadedCVR`).
   */
  #pipelinesHydrated = false;
  #servedVersion: LexiVersion | null = null;
  readonly #e2eServingLagTracker = new E2EServingLagTracker();

  #expiredQueriesTimer: ReturnType<SetTimeout> | 0 = 0;
  #authMaintenanceTimer: ReturnType<SetTimeout> | 0 = 0;
  readonly #setTimeout: SetTimeout;
  readonly #now: MonotonicClock;
  readonly #customQueryTransformer: CustomQueryTransformer | undefined;

  // Track query replacements for thrashing detection
  readonly #queryReplacements = new Map<
    string,
    {count: number; windowStart: number}
  >();

  readonly #activeClients = getOrCreateUpDownCounter(
    'sync',
    'active-clients',
    'Number of active sync clients',
  );
  readonly #hydrations = getOrCreateCounter(
    'sync',
    'hydration',
    'Number of query hydrations',
  );
  readonly #hydrationTime = getOrCreateLatencyHistogram(
    'sync',
    'hydration-time',
    'Time to hydrate a query.',
  );
  readonly #viewSyncerHydration = getOrCreateNativeHistogram(
    'sync',
    'view_syncer_hydration',
    {
      description:
        'Time from ViewSyncer query sync requiring hydration to output for a ' +
        'client group. Includes query transformation, query materialization, ' +
        'CVR flush, catchup, and pokeEnd.',
      unit: 's',
    },
  );
  readonly #e2eServingLag = getOrCreateNativeHistogram(
    'sync',
    'e2e_serving_lag',
    {
      description:
        'End-to-end lag from upstream commit to ViewSyncer output. Spans the ' +
        'whole pipeline: the upstream transaction commit, replication to the ' +
        'replica, IVM advancement, CVR flush, and pokeEnd. Recorded once per ' +
        'advancement, not sampled, so each observation is the completion ' +
        'latency of real replicated work. An advancement that produced no ' +
        'changes for this client group still counts: the group is genuinely ' +
        'current as of that commit, and excluding it would make the metric ' +
        'measure the time since the group last received data instead of the ' +
        'pipeline latency.',
      unit: 's',
    },
  );
  readonly #e2eServingLagClamps = getOrCreateCounter(
    'sync',
    'e2e_serving_lag_clamps',
    {
      description:
        'Observations of sync.e2e_serving_lag that came out negative and were ' +
        'clamped to zero. Non-zero means the upstream database clock is ' +
        'running ahead of this pod by more than the entire pipeline latency, ' +
        'so sync.e2e_serving_lag is biased low and reads healthier than ' +
        'reality. See replication.upstream_clock_skew for the magnitude.',
      unit: '{observation}',
    },
  );
  readonly #advancementMetrics = new AdvancementMetrics();
  readonly #transactionAdvanceTime = getOrCreateLatencyHistogram(
    'sync',
    'advance-time',
    'Time to advance all queries for a given client group after applying a new transaction to the replica.',
  );
  readonly #queryTransformations = getOrCreateCounter(
    'sync',
    'query.transformations',
    'Number of query transformations performed',
  );
  readonly #queryTransformationTime = getOrCreateLatencyHistogram(
    'sync',
    'query.transformation-time',
    'Time to transform custom queries via API server.',
  );
  readonly #queryTransformationHashChanges = getOrCreateCounter(
    'sync',
    'query.transformation-hash-changes',
    'Number of times query transformation hash changed',
  );
  readonly #queryTransformationNoOps = getOrCreateCounter(
    'sync',
    'query.transformation-no-ops',
    'Number of times query transformation resulted in no-op (hash unchanged)',
  );
  readonly #lockWaitTime = getOrCreateLatencyHistogram(
    'sync',
    'lock-wait-time',
    'Time spent waiting to acquire the ViewSyncer lock.',
  );
  readonly #pipelineResets = getOrCreateCounter(
    'sync',
    'pipeline-resets',
    'Number of pipeline resets',
  );
  readonly #rowSetSignatureDrifts = getOrCreateCounter(
    'sync',
    'query.row-set-signature-drifts',
    'Number of times re-hydration of an unchanged query produced a different ' +
      'row-set signature than what is stored in the CVR (forcing a configVersion ' +
      'bump and full re-execution). Expected to be near-zero in steady state; ' +
      'persistent non-zero values indicate non-deterministic query execution ' +
      '(e.g. Cap operator picking different N-row subsets).',
  );
  readonly #sameHashRehydrationVersionBumps = getOrCreateCounter(
    'sync',
    'query.same-hash-rehydrations-forced-bump',
    'Number of times query-set reconciliation forced a configVersion bump ' +
      'for already-gotten same-transformation-hash query rehydration because ' +
      'trackQueries would not otherwise bump. Expected to be near-zero; ' +
      'non-zero values indicate ' +
      'pipeline/CVR row-set drift reached query-set reconciliation.',
  );
  readonly #hydrationBudgetExhaustions = getOrCreateCounter(
    'sync',
    'hydration_budget_exhaustions',
    {
      description: 'Number of hydration passes that exhaust their budget.',
      unit: '{pass}',
    },
  );
  readonly #hydrationBudgetEvictions = getOrCreateCounter(
    'sync',
    'hydration_budget_evictions',
    {
      description:
        'Number of inactive queries removed after hydration budget exhaustion.',
      unit: '{query}',
    },
  );
  readonly #hydrationBudgetElapsed = getOrCreateValueHistogram(
    'sync',
    'hydration_budget_elapsed',
    {
      description:
        'Elapsed milliseconds when optional query hydration stopped.',
      unit: 'ms',
      bucketBoundaries: [1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 5_000],
    },
  );
  readonly #hydrationBudgetOvershoot = getOrCreateValueHistogram(
    'sync',
    'hydration_budget_overshoot',
    {
      description:
        'Milliseconds elapsed beyond the configured hydration budget.',
      unit: 'ms',
      bucketBoundaries: [0, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000],
    },
  );
  readonly #queryEvictions = getOrCreateCounter('sync', 'query_evictions', {
    description:
      'Number of queries evicted from the CVR ahead of their removal by the ' +
      'client, grouped by reason. Inactive queries are evicted by ttl and ' +
      'hydration-budget; hydration-timeout and hydration-circuit-breaker ' +
      'evict active queries as well.',
    unit: '{query}',
  });
  readonly #hydrationTimeouts = getOrCreateCounter(
    'sync',
    'hydration_timeouts',
    {
      description:
        'Number of query hydrations aborted for exceeding the query hydration timeout.',
      unit: '{query}',
    },
  );
  readonly #hydrationCircuitBreakerRejections = getOrCreateCounter(
    'sync',
    'hydration_circuit_breaker_rejections',
    {
      description:
        'Number of queries rejected without hydration because their hydration circuit breaker was open.',
      unit: '{query}',
    },
  );

  readonly #inspectorDelegate: InspectorDelegate;

  readonly #config: NormalizedZeroConfig;
  /**
   * Set when `costBasedSyncEnabled`: advancements are then bounded by
   * cutting off the queries this says to and hydrating them again in the
   * same poke, instead of by the advancement time limit that resets every
   * pipeline of the client group.
   */
  readonly #pushCutoff: ShouldCutOffPush | undefined;
  /**
   * Shared by the client groups of the sync worker. Set when
   * `costBasedSyncEnabled`.
   */
  readonly #pacer: BatchPacer | undefined;
  /**
   * The time that the pipelines took for the batch being processed, if the
   * pipelines were advanced: reading the changes, pushing them, and
   * hydrating queries again. Unlike the processing time of the advancement,
   * this leaves out the time spent awaiting I/O (e.g. the CVR flush), during
   * which other client groups run.
   */
  #batchTimeMs: number | undefined;
  readonly #pipelineTime = {ms: 0};
  /** What the client group's batches have been taking, for pacing. */
  #smoothedBatchTimeMs: number | undefined;
  /** Ends the wait between batches, if the client group is in one. */
  #endBatchWait: (() => void) | undefined;
  /** The waits between batches since the last time they were logged. */
  #batchWaitLog = {loggedAt: -Infinity, waits: 0, waitedMs: 0};

  /** What batches have hydrated again since that was last logged. */
  #rebuildLog = newRebuildLog();
  #rebuildsLoggedAt = -Infinity;
  readonly #queryRebuilds = getOrCreateCounter('sync', 'query-rebuilds', {
    description:
      'Number of queries hydrated again by an advancement instead of ' +
      'being pushed (all of) its changes, by reason: "estimate" if pushing ' +
      'them to it was estimated to cost more, "read" if reading them was, ' +
      'for the queries that were left to push them to, or "cutoff" if the ' +
      'pushes had taken as long as hydrating the query did',
    unit: '{query}',
  });
  readonly #queryRebuildTime = getOrCreateLatencyHistogram(
    'sync',
    'query-rebuild-time',
    'Time to hydrate a query again in an advancement.',
  );
  readonly #pushEstimateRatio = getOrCreateValueHistogram(
    'sync',
    'push-estimate-ratio',
    {
      description:
        'The estimated time to push the changes of an advancement to a ' +
        'query, divided by the time it took, for queries that were pushed ' +
        'all of the changes',
      unit: '1',
      bucketBoundaries: [0.1, 0.25, 0.5, 0.8, 1.25, 2, 4, 10],
    },
  );
  readonly #batchWaitTime = getOrCreateLatencyHistogram(
    'sync',
    'batch-wait-time',
    'Time a client group is made to wait between advancements by pacing.',
  );
  #runPriorityOp: <T>(
    lc: LogContext,
    description: string,
    op: () => Promise<T>,
  ) => Promise<T>;

  constructor(
    config: NormalizedZeroConfig,
    lc: LogContext,
    shard: ShardID,
    taskID: string,
    clientGroupID: string,
    cvrDb: PostgresDB,
    pipelineDriver: PipelineDriver,
    versionChanges: Subscription<ReplicaState>,
    drainCoordinator: DrainCoordinator,
    slowHydrateThreshold: number,
    inspectorDelegate: InspectorDelegate,
    connContextManager: ConnectionContextManager,
    customQueryTransformer: CustomQueryTransformer | undefined,
    runPriorityOp: <T>(
      lc: LogContext,
      description: string,
      op: () => Promise<T>,
    ) => Promise<T>,
    keepaliveMs = DEFAULT_KEEPALIVE_MS,
    setTimeoutFn: SetTimeout = setTimeout.bind(globalThis),
    now: MonotonicClock = performance.now.bind(performance),
    // Overridden by tests, as push times are measured with the real clock.
    pushCutoff: ShouldCutOffPush = shouldCutOffPush,
    pacer?: BatchPacer,
  ) {
    this.#config = config;
    this.#pushCutoff = config.costBasedSyncEnabled ? pushCutoff : undefined;
    this.#pacer = config.costBasedSyncEnabled ? pacer : undefined;
    this.id = clientGroupID;
    this.connContextManager = connContextManager;
    this.#shard = shard;
    this.#lc = lc;
    this.#pipelines = pipelineDriver;
    this.#pipelines.setDonorRows(queryID => this.#donorRows(queryID));
    this.#stateChanges = versionChanges;
    this.#drainCoordinator = drainCoordinator;
    this.#keepaliveMs = keepaliveMs;
    this.#slowHydrateThreshold = slowHydrateThreshold;
    this.#inspectorDelegate = inspectorDelegate;
    this.#customQueryTransformer = customQueryTransformer;
    this.#cvrStore = new CVRStore(
      lc,
      cvrDb,
      shard,
      taskID,
      clientGroupID,
      // On failure, cancel the #stateChanges subscription. The run()
      // loop will then await #cvrStore.flushed() which rejects if necessary.
      // A run() that is still waiting for initialization is stopped with
      // the error instead.
      e => {
        this.#initialized.reject(e);
        this.#stateChanges.cancel();
      },
    );
    this.#setTimeout = setTimeoutFn;
    this.#now = now;
    this.#hydrationCircuitBreaker = new HydrationCircuitBreaker(
      config.viewSyncerQueryHydrationTimeoutMs ?? 0,
      undefined,
      now,
    );
    this.#runPriorityOp = runPriorityOp;
    // Wait for the first connection to init.
    this.keepalive();
  }

  /**
   * The rows a query's pipeline has output, from the CVR's row records. Not while
   * the lock is held: the pipelines may have moved on from the CVR by then, and
   * they are caught up with each other by the time it is released.
   */
  #donorRows(queryID: string): readonly OutputRow[] | 'pending' {
    const records = this.#cvrStore.loadedRowRecords();
    if (!records) {
      // A group with no rows has never had a reason to load them, and it may be
      // the most valuable donor: a query that reads a lot and returns nothing.
      void this.#cvrStore.getRowRecords().catch(() => {});
      return 'pending';
    }
    if (this.#lockHeld) {
      return 'pending';
    }
    const rows: OutputRow[] = [];
    for (const {id, refCounts} of records.values()) {
      const count = refCounts?.[queryID] ?? 0;
      if (count > 0) {
        rows.push({table: id.table, rowKey: id.rowKey as ZeroRow, count});
      }
    }
    return rows;
  }

  #withLock(fn: () => Promise<void>): Promise<void> {
    return this.#lock.withLock(async () => {
      this.#lockHeld = true;
      try {
        await fn();
      } finally {
        this.#lockHeld = false;
      }
    });
  }

  #runInLockWithCVR(
    fn: (lc: LogContext, cvr: CVRSnapshot) => Promise<void> | void,
  ): Promise<void> {
    const rid = randomID();
    this.#lc.debug?.('about to acquire lock for cvr ', rid);
    const lockWaitStart = performance.now();
    return this.#withLock(async () => {
      this.#lockWaitTime.recordMs(performance.now() - lockWaitStart);
      this.#lc.debug?.('acquired lock in #runInLockWithCVR ', rid);
      const lc = this.#lc.withContext('lock', rid);
      if (!this.#stateChanges.active) {
        // view-syncer has been shutdown. this can be a backlog of tasks
        // queued on the lock, or it can be a race condition in which a
        // client connects before the ViewSyncer has been deleted from the
        // ServiceRunner.
        this.#lc.debug?.('state changes are inactive');
        clearTimeout(this.#expiredQueriesTimer);
        throw new ProtocolErrorWithLevel(
          {
            kind: ErrorKind.Rehome,
            message: 'Reconnect required',
            origin: ErrorOrigin.ZeroCache,
          },
          'info',
        );
      }
      // If all clients have disconnected, cancel all pending work.
      if (await this.#checkForShutdownConditionsInLock()) {
        this.#lc.info?.(`closing clientGroupID=${clientGroupLogID(this.id)}`);
        // Reject #initialized so that run() unblocks if it is still
        // waiting on readyState(). This is a no-op if already resolved.
        this.#initialized.reject(shutdownBeforeInitializationError());
        this.#stateChanges.cancel(); // Note: #stateChanges.active becomes false.
        return;
      }
      let reloaded = false;
      if (!this.#cvr) {
        this.#lc.debug?.('loading cvr');
        this.#cvr = await this.#runPriorityOp(lc, 'loading cvr', () =>
          this.#cvrStore.load(lc, this.#lastConnectTime),
        );
        this.#ttlClock = this.#cvr.ttlClock;
        this.#ttlClockBase = Date.now();
        reloaded = true;
      } else {
        // Make sure the CVR ttlClock is up to date.
        const now = Date.now();
        this.#cvr = {
          ...this.#cvr,
          ttlClock: this.#getTTLClock(now),
        };
      }

      try {
        if (
          reloaded &&
          this.#hasInitialized &&
          this.#cvr.clientSchema === null
        ) {
          // The store no longer has the CVR this view-syncer initialized.
          // No client of this instance can be reconciled with the reloaded
          // one: stop so that all of them, not only the one whose operation
          // reloaded the CVR, start over.
          const e = clientSchemaMissingError(this.#cvr);
          this.#failRun(e);
          throw e;
        }
        if (reloaded && this.#cvr.pinnedUser !== null) {
          // Validation of every connection to this instance must agree with
          // the user the group was pinned to before it was (re)loaded.
          try {
            this.connContextManager.restorePinnedUser(this.#cvr.pinnedUser);
          } catch (e) {
            // Another view-syncer pinned the group to a different user than
            // the one validated here. The connection state of this instance
            // cannot be trusted: stop it so that every client reconnects to
            // a fresh instance, which validates them against the stored pin.
            this.#failRun(e);
            throw e;
          }
        }
        if (reloaded && this.#resetPipelinesForReloadedCVR(lc, this.#cvr)) {
          // Not every locked operation rehydrates (e.g. auth maintenance), and
          // if the replica has already caught up to the CVR there may be no
          // further version-ready signal to do it, so rehydrate here.
          const connCtx =
            this.connContextManager.getBackgroundConnectionContext();
          if (connCtx) {
            await this.#maybeHydratePipelines(lc, this.#cvr, connCtx);
          }
        }
        await fn(lc, this.#cvr);
      } catch (e) {
        // Clear cached state if an error is encountered.
        this.#cvr = undefined;
        if (e instanceof PinnedUserMismatchError) {
          // Another view-syncer pinned the group to a different user than the
          // one validated here. Stop so that every client, not only the one
          // whose operation failed, reconnects to a fresh instance that
          // validates it against the stored pin.
          this.#failRun(e);
        }
        throw e;
      } finally {
        // Lock-scoped work is where validated connections gain or lose
        // schedulable auth-maintenance deadlines. Recompute the single wakeup
        // after every locked operation; out-of-lock fail/close transitions only
        // clear or relax deadlines, so a stale earlier wakeup is harmless.
        this.#scheduleAuthMaintenance(lc);
      }
    });
  }

  /**
   * The CVR is reloaded after an error clears the cached copy. The pipelines
   * may no longer correspond to it:
   *
   * - Another view-syncer may have taken over the client group and flushed
   *   the CVR, adding or removing queries (e.g. evicting them when its
   *   hydration budget ran out), or at a version ahead of the pipelines.
   * - The failed operation may have changed the pipelines before the CVR
   *   flush that would have recorded the change, e.g. a hydration that failed
   *   after some of its queries were added.
   *
   * Rather than reconcile them, reset the pipelines and let
   * `#maybeHydratePipelines` rehydrate them from the reloaded CVR once the
   * replica has caught up to it, as when a view-syncer takes over a client
   * group.
   *
   * Returns whether the pipelines were reset.
   *
   * Must be called from within the #lock.
   */
  #resetPipelinesForReloadedCVR(lc: LogContext, cvr: CVRSnapshot): boolean {
    if (!this.#pipelinesHydrated) {
      return false;
    }
    lc.info?.(
      `resetting pipelines@${this.#pipelines.currentVersion()} for ` +
        `reloaded cvr@${versionString(cvr.version)}`,
    );
    this.#pipelineResets.add(1, {reason: 'cvr-reloaded'});
    // Clear the hydrated state first: reset() can throw (e.g. on an
    // incompatible schema) after it has already destroyed the pipelines.
    this.#pipelinesHydrated = false;
    this.connContextManager.setSharedRetransformReady(false);
    this.#pipelines.reset(requireClientSchema(cvr));
    return true;
  }

  readyState(): Promise<'initialized' | 'draining'> {
    return new Promise((resolve, reject) => {
      // Subscribe to the drain rather than racing against a Promise for it:
      // the coordinator outlives every view-syncer, and a race reaction on a
      // promise that may never settle would keep this closure alive for the
      // lifetime of the server. Unsubscribe once initialization settles.
      const unsubscribe = this.#drainCoordinator.onDraining(() =>
        resolve('draining'),
      );
      this.#initialized.promise.then(
        state => {
          unsubscribe();
          resolve(state);
        },
        err => {
          unsubscribe();
          reject(err);
        },
      );
    });
  }

  async run(): Promise<void> {
    try {
      // The service is created when a client connects to its client group,
      // but it is only initialized by that client's `initConnection`
      // message. If the message never arrives (e.g. the socket closed during
      // connection setup, or the protocol version was rejected), nothing
      // else schedules the idle-shutdown check, and the service would wait
      // for initialization forever. Schedule the check up front so that the
      // service shuts down after the keepalive window if no client
      // initializes it.
      this.#scheduleShutdown(this.#keepaliveMs);

      // Wait for initialization if we need to process queries.
      // This ensures authData and cvr.clientSchema are available before
      // transforming custom queries (dependency on authData) and building
      // pipelines (dependency on cvr.clientSchema).
      if ((await this.readyState()) === 'draining') {
        this.#lc.debug?.(
          `draining view-syncer ${clientGroupLogID(this.id)} before running`,
        );
        void this.stop();
      }
      for await (const replicaState of this.#stateChanges) {
        const {state} = replicaState;
        if (this.#drainCoordinator.shouldDrain()) {
          this.#lc.debug?.(
            `draining view-syncer ${clientGroupLogID(this.id)} (elective)`,
          );
          break;
        }
        assert(state === 'version-ready', 'state should be version-ready'); // This is the only state change used.
        this.#e2eServingLagTracker.onVersionReady(replicaState);
        this.#batchTimeMs = undefined;

        await this.#runInLockWithCVR(async (lc, cvr) => {
          const clientSchema = requireClientSchema(cvr);
          if (!this.#pipelines.initialized()) {
            // On the first version-ready signal, connect to the replica.
            this.#pipelines.init(clientSchema);
          }
          if (
            cvr.replicaVersion !== null &&
            cvr.version.stateVersion !== '00' &&
            this.#pipelines.replicaVersion < cvr.replicaVersion
          ) {
            const message = `Cannot sync from older replica: CVR=${
              cvr.replicaVersion
            }, DB=${this.#pipelines.replicaVersion}`;
            lc.info?.(`resetting CVR: ${message}`);
            throw new ClientNotFoundError(message);
          }

          let previousQueries: ReadonlyMap<string, QueryInfo> | undefined;
          if (this.#pipelinesHydrated) {
            const result = await this.#advancePipelines(lc, cvr);
            if (result === 'success') {
              return;
            }
            lc.info?.(
              `resetting pipelines: ${result.message}${result.breakdown ? ` (${result.breakdown})` : ''}`,
            );
            this.#pipelineResets.add(1, {reason: result.reason});
            switch (result.reason) {
              case 'advancement-timeout':
              case 'scalar-subquery':
              case 'truncation':
              case 'schema-change': {
                // Non-custom client queries (ZQL) are deprecated and derive ASTs from
                // local permissions; if any exist, do a full wipe reset. Otherwise,
                // custom queries are safe to reuse since their ASTs from ZERO_QUERY_URL
                // are independent of replica state and type-checked against tableSpecs at HEAD.
                const hasClientQueries = Object.values(cvr.queries).some(
                  q => q.type === 'client',
                );
                if (!hasClientQueries) {
                  previousQueries = new Map<string, QueryInfo>([
                    ...this.#pipelines.queries(),
                    // The queries that the advancement was going to hydrate
                    // again have no pipeline at this point.
                    ...this.#pipelines.abandonedQueries(),
                  ]);
                }
                break;
              }
              case 'permissions-change':
                // Full wipe reset: updated permissions must be applied to recalculate
                // the ASTs for non-custom queries. While custom queries could theoretically
                // be reused here, non-custom queries are deprecated so we avoid
                // complicating the reset logic.
                break;
              default:
                unreachable(result.reason);
            }
            this.#pipelines.reset(clientSchema);
            this.#pipelinesHydrated = false;
            this.connContextManager.setSharedRetransformReady(false);
          }

          const backgroundConnCtx =
            this.connContextManager.getBackgroundConnectionContext();
          if (backgroundConnCtx) {
            await this.#maybeHydratePipelines(
              lc,
              cvr,
              backgroundConnCtx,
              previousQueries,
            );
          } else {
            lc.info?.(
              'No validated background connection; deferring pipeline init',
            );
          }
          if (this.#batchTimeMs !== undefined) {
            // The advancement was abandoned for hydrating every query again.
            this.#batchTimeMs += this.#totalHydrationTimeMs();
          }
        });

        if (this.#pacer && this.#batchTimeMs !== undefined) {
          await this.#paceBatches(this.#pacer, this.#batchTimeMs);
        }
      }

      // If this view-syncer exited due to an elective or forced drain,
      // set the next drain timeout.
      if (this.#drainCoordinator.shouldDrain()) {
        this.#drainCoordinator.drainNextIn(this.#totalHydrationTimeMs());
      }
      await this.#cleanup();
    } catch (e) {
      this.#lc[getLogLevel(e)]?.(
        `stopping view-syncer ${clientGroupLogID(this.id)}: ${String(e)}`,
        e,
      );
      await this.#cleanup(e);
    } finally {
      // Always wait for the cvrStore to flush, regardless of how the service
      // was stopped.
      await this.#cvrStore
        .flushed(this.#lc)
        .catch(e => this.#lc[getLogLevel(e)]?.(e));
      this.#lc.info?.(`view-syncer ${clientGroupLogID(this.id)} finished`);
      this.#stopped.resolve();
    }
  }

  /**
   * Ensures that query pipelines are hydrated and ready for steady-state
   * operation.
   *
   * Preconditions:
   * 1. Must be called from within the `#lock`.
   * 2. The caller must provide an active, validated `ConnectionContext` for
   *    evaluating custom query transforms and permissions.
   *
   * Readiness prerequisites:
   * - The underlying `QueryPipelineDriver` must be initialized with the schema
   *   (i.e. `this.#pipelines.initialized()` is true).
   * - The SQLite replica must have caught up to at least the CVR's
   *   `stateVersion` (`version >= cvr.version.stateVersion`).
   *
   * If either prerequisite is not met, this method returns early as a no-op,
   * waiting for the replica to catch up or the driver to initialize.
   *
   * Once ready:
   * - Hydrates unchanged queries from the CVR snapshot without full row diffing.
   * - Syncs missing, errored, or drifted queries via `#syncQueryPipelineSet`.
   * - Sets `#pipelinesHydrated = true` and enables shared retransformations.
   */
  async #maybeHydratePipelines(
    lc: LogContext,
    cvr: CVRSnapshot,
    connCtx: ConnectionContext,
    previousQueries?: ReadonlyMap<string, QueryInfo>,
  ): Promise<void> {
    if (!this.#pipelines.initialized()) {
      return;
    }

    let version: string;
    try {
      version = this.#pipelines.advanceWithoutDiff(
        // A paced client group may not advance again for a while.
        this.#pushCutoff !== undefined,
      );
    } catch (e) {
      if (!(e instanceof ResetPipelinesSignal)) {
        throw e;
      }
      // A schema change landed after the table specs were computed (i.e.
      // while waiting to hydrate). Recompute them at the new head. Nothing
      // is hydrated at this point, so there is nothing else to tear down,
      // and `previousQueries` remain reusable for the same reason they were
      // for the reset that produced them.
      lc.info?.(
        `resetting pipelines: ${e.message}${e.breakdown ? ` (${e.breakdown})` : ''}`,
      );
      this.#pipelineResets.add(1, {reason: e.reason});
      this.#pipelines.reset(requireClientSchema(cvr));
      version = this.#pipelines.currentVersion();
    }
    const cvrVer = versionString(cvr.version);

    if (version < cvr.version.stateVersion) {
      lc.debug?.(`replica@${version} is behind cvr@${cvrVer}`);
      return; // Wait for the next advancement.
    }

    lc.info?.(`init pipelines@${version} (cvr@${cvrVer})`);

    const hydrationBudget = new HydrationBudget(
      this.#config.viewSyncerHydrationBudgetMs ?? 0,
      this.#now,
    );
    const hydrationPassStats: HydrationPassStats = {
      activeHydratedQueries: 0,
      inactiveHydratedQueries: 0,
    };
    // Note: the budget is constructed before this call, so the hydration
    // performed here counts against it -- deliberately, since a pass that has
    // already spent its budget on active queries should not go on to hydrate
    // inactive ones. The transform round trip it makes is discounted via
    // excluding(). Only required queries are hydrated here, so none of them
    // are evictable; the budget takes effect in the #syncQueryPipelineSet
    // call below.
    const driftedQueryIDs = await this.#hydrateUnchangedQueries(
      lc,
      cvr,
      connCtx,
      hydrationPassStats,
      hydrationBudget,
      previousQueries,
    );
    // hydrateUnchangedQueries just transformed all the custom queries;
    // this #syncQueryPipelineSet call should retransform those that are
    // missing from #pipelines (errored, changed transform hash, or drifted).
    await this.#syncQueryPipelineSet(
      lc,
      cvr,
      'missing',
      connCtx,
      driftedQueryIDs,
      hydrationBudget,
      hydrationPassStats,
      previousQueries,
    );

    this.#pipelinesHydrated = true;
    this.connContextManager.setSharedRetransformReady(true);
  }

  // must be called from within #lock
  #removeExpiredQueries = async (
    lc: LogContext,
    cvr: CVRSnapshot,
  ): Promise<void> => {
    if (hasExpiredQueries(cvr)) {
      lc = lc.withContext('method', '#removeExpiredQueries');
      lc.debug?.('Queries have expired');
      // #syncQueryPipelineSet() will remove the expired queries.
      if (this.#pipelinesHydrated) {
        const connCtx =
          this.connContextManager.getBackgroundConnectionContext();
        if (connCtx) {
          await this.#syncQueryPipelineSet(lc, cvr, 'missing', connCtx);
        } else {
          lc.info?.(
            'No validated background connection to remove expired queries; deferring',
          );
        }
      }
    }

    // Even if we have expired queries, we still need to schedule next eviction
    // since there might be inactivated queries that need to be expired queries
    // in the future.
    this.#scheduleExpireEviction(lc, cvr);
  };

  #totalHydrationTimeMs(): number {
    return this.#pipelines.totalHydrationTimeMs();
  }

  get queryCount(): number {
    return this.#pipelines.initialized() ? this.#pipelines.queries().size : 0;
  }

  get hydrationTimeMs(): number {
    return this.#totalHydrationTimeMs();
  }

  pipelineHashes(): readonly PipelineHashInfo[] {
    if (!this.#pipelines.initialized()) {
      return [];
    }
    const cvrQueries = this.#cvr?.queries;
    if (cvrQueries === undefined) {
      // Without CVR query metadata we can't distinguish internal queries from
      // client queries; report nothing rather than misclassify every query as
      // client (which would inflate the client dedup factor).
      return [];
    }
    const hashes: PipelineHashInfo[] = [];
    for (const [queryID, {transformationHash, queryName}] of this.#pipelines
      .queries()
      .entries()) {
      hashes.push({
        transformationHash,
        internal: cvrQueries[queryID]?.type === 'internal',
        queryName,
      });
    }
    return hashes;
  }

  // The clientSchema object survives CVR snapshot updates by reference, so
  // cache the derived key on it.
  #clientSchemaKeyCache:
    | {readonly schema: ClientSchema; readonly key: string}
    | undefined;

  get clientSchemaKey(): string | undefined {
    const schema = this.#cvr?.clientSchema;
    if (!schema) {
      return undefined;
    }
    if (this.#clientSchemaKeyCache?.schema !== schema) {
      this.#clientSchemaKeyCache = {
        schema,
        key: clientSchemaKey(schema),
      };
    }
    return this.#clientSchemaKeyCache.key;
  }

  get rowCount(): number {
    return this.#cvrStore.rowCount;
  }

  get servedVersion(): LexiVersion | null {
    return this.#servedVersion;
  }

  get servingLagEligible(): boolean {
    return (
      this.#clients.size > 0 &&
      this.connContextManager.getBackgroundConnectionContext() !== undefined
    );
  }

  #apiServerRequestsInFlight = 0;

  get awaitingAPIServer(): boolean {
    return this.#apiServerRequestsInFlight > 0;
  }

  /**
   * Runs a request to the API server, during which {@link awaitingAPIServer}
   * says that the client group is waiting for it.
   */
  async #awaitAPIServer<T>(request: () => Promise<T>): Promise<T> {
    this.#apiServerRequestsInFlight++;
    try {
      return await request();
    } finally {
      this.#apiServerRequestsInFlight--;
    }
  }

  /**
   * Records that this client group is caught up through `stateVersion`, i.e.
   * everything the replica had at that version has been poked to clients.
   *
   * This is the *replica* state version that was processed, not the CVR
   * version. The two diverge whenever an advancement produces no writes for
   * this client group: `CVRUpdater.flush()` returns the pre-update snapshot on
   * a no-op flush, so the CVR version stays where it was even though the group
   * is fully current with the replica. Marking the CVR version here would
   * leave every client group that did not happen to match a transaction
   * looking permanently unserved, and both `sync.serving_lag_stats` and
   * `sync.e2e_serving_lag` would then report the time since the group's last
   * *data* change as though it were lag.
   *
   * Monotonic: `#catchupClients` may pass a CVR that is not the current one.
   */
  #markVersionServed(stateVersion: LexiVersion) {
    if (this.#servedVersion !== null && stateVersion <= this.#servedVersion) {
      return;
    }
    this.#servedVersion = stateVersion;
    const observation = this.#e2eServingLagTracker.onVersionServed(
      stateVersion,
      Date.now(),
    );
    if (observation !== null) {
      this.#e2eServingLag.recordMs(observation.lagMs);
      if (observation.clamped) {
        this.#e2eServingLagClamps.add(1);
      }
    }
  }

  #keepAliveUntil: number = 0;

  /**
   * Guarantees that the ViewSyncer will remain running for at least
   * its configured `keepaliveMs`. This is called when establishing a
   * new connection to ensure that its associated ViewSyncer isn't
   * shutdown before it receives the connection.
   *
   * @return `true` if the ViewSyncer will stay alive, `false` if the
   *         ViewSyncer is shutting down.
   */
  keepalive(): boolean {
    if (!this.#stateChanges.active) {
      return false;
    }
    this.#keepAliveUntil = Date.now() + this.#keepaliveMs;
    return true;
  }

  #shutdownTimer: NodeJS.Timeout | null = null;

  #stopShutdownTimer() {
    if (this.#shutdownTimer !== null) {
      clearTimeout(this.#shutdownTimer);
      this.#shutdownTimer = null;
    }
  }

  /**
   * Stops run() with `e`. run() iterates #stateChanges once the service is
   * initialized, but awaits #initialized (via readyState()) until then, so
   * both are failed. Failing only #stateChanges left a service whose
   * initialization never completed (e.g. its CVR was purged) waiting on
   * readyState() forever: every later idle-shutdown check threw "Reconnect
   * required" before reaching the shutdown path, and the ServiceRunner kept
   * the service for the life of the process.
   */
  #failRun(e: unknown) {
    const err = e instanceof Error ? e : new Error(String(e));
    this.#initialized.reject(err); // A no-op once initialized.
    this.#stateChanges.fail(err);
  }

  #scheduleShutdown(delayMs = 0) {
    if (this.#shuttingDown) {
      return;
    }
    this.#shutdownTimer ??= this.#setTimeout(() => {
      this.#shutdownTimer = null;

      // All lock tasks check for shutdown so that queued work is immediately
      // canceled when clients disconnect. Queue an empty task to ensure that
      // this check happens.
      void this.#runInLockWithCVR(() => {}).catch(e =>
        // If an error occurs (e.g. ownership change), propagate the error
        // to the main run() loop (see #failRun).
        this.#failRun(e),
      );
    }, delayMs);
  }

  async #checkForShutdownConditionsInLock(): Promise<boolean> {
    if (this.#clients.size > 0) {
      return false; // common case.
    }

    // Keep the view-syncer alive if there are pending rows being flushed.
    // It's better to do this before shutting down since it may take a
    // while, during which new connections may come in.
    await this.#cvrStore.flushed(this.#lc);

    if (Date.now() <= this.#keepAliveUntil) {
      this.#scheduleShutdown(this.#keepaliveMs); // check again later
      return false;
    }

    // If no clients have connected while waiting for the row flush, shutdown.
    return this.#clients.size === 0;
  }

  #deleteClientDueToDisconnect(clientID: string, client: ClientHandler) {
    const c = this.#clients.get(clientID);

    // A replacement connection with the same wsID shares this connection's
    // context key, so closing it would unregister the replacement's context.
    if (c === client || c?.wsID !== client.wsID) {
      this.connContextManager.closeConnection({
        clientID,
        wsID: client.wsID,
      });
    }

    // Note: It is okay to delete / cleanup clients without acquiring the lock.
    // In fact, it is important to do so in order to guarantee that idle cleanup
    // is performed in a timely manner, regardless of the amount of work
    // queued on the lock.
    if (c === client) {
      this.#clients.delete(clientID);

      if (this.#clients.size === 0) {
        // It is possible to delete a client before we read the ttl clock from
        // the CVR.
        if (this.#ttlClock !== undefined) {
          this.#updateTTLClockInCVRWithoutLock(this.#lc);
        }
        this.#stopExpireTimer();
        this.#scheduleShutdown();
      }
    }
  }

  #stopExpireTimer() {
    this.#lc.debug?.('Stopping expired queries timer');
    clearTimeout(this.#expiredQueriesTimer);
    this.#expiredQueriesTimer = 0;
  }

  #stopAuthMaintenanceTimer() {
    if (this.#authMaintenanceTimer !== 0) {
      this.#lc.debug?.('Stopping auth maintenance timer');
    }
    clearTimeout(this.#authMaintenanceTimer);
    this.#authMaintenanceTimer = 0;
  }

  /**
   * Schedules the auth maintenance wakeup from coordinator-derived
   * deadlines. The timer plumbing is intentionally separate from the actual
   * revalidation/retransform work so future policy changes only need to update
   * the maintenance workers, not the wakeup logic.
   */
  #scheduleAuthMaintenance(lc: LogContext) {
    this.#stopAuthMaintenanceTimer();
    if (this.#shuttingDown) {
      return;
    }

    const plan = this.connContextManager.planMaintenance();
    if (plan.earliestDeadlineAt === undefined) {
      lc.debug?.('No auth maintenance wakeup scheduled');
      return;
    }

    const delay = Math.max(0, plan.earliestDeadlineAt - Date.now());
    lc.debug?.(
      `Scheduling auth maintenance timer at ${new Date(plan.earliestDeadlineAt).toISOString()}`,
      {
        delay,
        earliestDeadlineAt: plan.earliestDeadlineAt,
      },
    );
    this.#authMaintenanceTimer = this.#setTimeout(async () => {
      try {
        this.#authMaintenanceTimer = 0;
        await this.#runInLockWithCVR((lc, cvr) =>
          this.#runAuthMaintenance(lc, cvr),
        );
      } catch (e) {
        // If an error occurs (e.g. ownership change), propagate the error
        // to the main run() loop (see #failRun).
        this.#failRun(e);
      }
    }, delay);
  }

  async #runAuthMaintenance(lc: LogContext, _cvr: CVRSnapshot): Promise<void> {
    const plan = this.connContextManager.planMaintenance();
    if (plan.dueRevalidations.length === 0 && !plan.dueRetransform) {
      lc.debug?.('Auth maintenance woke up with no due work');
      return;
    }

    lc.debug?.('Auth maintenance woke up with pending work', {
      dueRevalidations: plan.dueRevalidations.length,
      dueRetransform: plan.dueRetransform,
    });

    for (const connCtx of plan.dueRevalidations) {
      try {
        await this.#validateConnection(connCtx);
      } catch (e) {
        if (isProtocolError(e) && isTransformFailedError(e)) {
          lc.warn?.(
            'Scheduled auth revalidation failed; deferring auth maintenance',
            {
              clientID: connCtx.clientID,
              wsID: connCtx.wsID,
              message: e.message,
            },
          );
          this.connContextManager.deferMaintenance('revalidate');
          return;
        }
        throw e;
      }
    }

    // Revalidation can change which connection is safe for shared background work.
    // Replan before deciding whether to run the group retransform.
    const refreshedPlan = this.connContextManager.planMaintenance();
    if (refreshedPlan.dueRetransform) {
      await this.#runBackgroundRetransform(lc);
    }
  }

  initConnection(
    selector: ConnectionSelector,
    initConnectionMessage: InitConnectionMessage,
  ): Source<ViewSyncerDownstream> {
    this.#lc.debug?.('viewSyncer.initConnection');
    return startSpan(tracer, 'vs.initConnection', () => {
      const connCtx =
        this.connContextManager.mustGetConnectionContext(selector);

      const lc = this.#lc
        .withContext('clientID', connCtx.clientID)
        .withContext('wsID', connCtx.wsID);

      // Setup the downstream connection.
      const downstream = Subscription.create<ViewSyncerDownstream>({
        cleanup: (_, err) => {
          err
            ? lc[getLogLevel(err)]?.(`client closed with error`, err)
            : lc.info?.('client closed');
          this.#deleteClientDueToDisconnect(connCtx.clientID, newClient);
          this.#activeClients.add(-1, {
            [PROTOCOL_VERSION_ATTR]: connCtx.protocolVersion,
          });
        },
      });
      // Constructed before any bookkeeping: it throws for a malformed
      // baseCookie.
      const newClient = new ClientHandler(
        lc,
        this.id,
        connCtx.clientID,
        connCtx.wsID,
        this.#shard,
        connCtx.baseCookie,
        downstream,
      );
      this.#activeClients.add(1, {
        [PROTOCOL_VERSION_ATTR]: connCtx.protocolVersion,
      });

      if (this.#clients.size === 0) {
        // First connection to this ViewSyncerService.

        // initConnection must be synchronous so that the downstream
        // subscription is returned immediately.
        const now = Date.now();
        this.#ttlClockBase = now;
      }

      const replaced = this.#clients.get(connCtx.clientID);
      this.#clients.set(connCtx.clientID, newClient);
      replaced?.close(`replaced by wsID: ${connCtx.wsID}`);

      // Note: initConnection() must be synchronous so that `downstream` is
      // immediately returned to the caller (connection.ts). This ensures
      // that if the connection is subsequently closed, the `downstream`
      // subscription can be properly canceled even if #runInLockForClient()
      // has not had a chance to run.
      void startAsyncSpan(tracer, 'vs.initConnection.async', () =>
        this.#runInLockForClient(
          connCtx,
          initConnectionMessage,
          async (lc, clientID, msg: InitConnectionBody, cvr) => {
            if (cvr.clientSchema === null && !msg.clientSchema) {
              throw new ProtocolErrorWithLevel(
                {
                  kind: ErrorKind.InvalidConnectionRequest,
                  message:
                    'The initConnection message for a new client group must include client schema.',
                  origin: ErrorOrigin.ZeroCache,
                },
                'warn',
              );
            }
            // Validate auth before sending any data is sent to this connection.
            // the #handleConfigUpdate call below will also transform
            // queries, but that may hit the transform cache so do not rely on
            // it for validation. This also ensures shared maintenance always has
            // a validated connection to fall back to.
            const validatedConnCtx =
              await this.#validateCurrentConnection(connCtx);
            if (!validatedConnCtx) {
              return;
            }
            // From here on the client takes part in pokes and catch-up. The
            // #handleConfigUpdate call below catches it up from its baseCookie.
            newClient.markValidated();
            await this.#handleConfigUpdate(
              lc,
              clientID,
              msg,
              cvr,
              'all', // re transform all on new connections
              // Until the profileID is required in the URL, default it to
              // `cg${clientGroupID}`, as is done in the schema migration.
              // As clients update to the zero version with the profileID logic,
              // the value will be correspondingly in the CVR db.
              validatedConnCtx.profileID ?? `cg${this.id}`,
              validatedConnCtx,
            );
            // this.#authData  and cvr (in particular cvr.clientSchema) have been
            // initialized, signal the run loop to run.
            this.#hasInitialized = true;
            this.#initialized.resolve('initialized');
          },
          newClient,
        ),
      ).catch(e => newClient.fail(e));

      return downstream;
    });
  }

  async changeDesiredQueries(
    selector: ConnectionSelector,
    msg: ChangeDesiredQueriesMessage,
  ): Promise<void> {
    await this.#runInLockForClient(
      selector,
      msg,
      (lc, clientID, msg: Partial<InitConnectionBody>, cvr) =>
        this.#handleConfigUpdate(
          lc,
          clientID,
          msg,
          cvr,
          'missing',
          undefined,
          this.connContextManager.mustGetConnectionContext(selector),
        ),
    );
  }

  async updateAuth(
    selector: ConnectionSelector,
    msg: UpdateAuthMessage,
    authRevisionChanged: boolean,
  ): Promise<void> {
    await this.#runInLockForClient(
      selector,
      msg,
      async (lc, clientID, _, cvr) => {
        // Avoid revalidation and query re-transformation if the revision is the same
        if (!authRevisionChanged) {
          lc.debug?.('Auth unchanged, skipping query re-transformation');
          return;
        }
        lc.debug?.('Auth changed, re-validating and re-transforming queries');

        // Validate the new credential before anything else. The re-transform
        // below cannot stand in for this: it is skipped when there are no
        // custom queries, and it only validates when the response was not
        // served from the transform cache. As in initConnection, a credential
        // that changes again while this validation is in flight is validated
        // in its place and is the one re-transformed with.
        const validatedConnCtx =
          await this.#validateCurrentConnection(selector);
        if (!validatedConnCtx) {
          return;
        }

        // Re-transform all queries so auth-sensitive query expansion matches
        // the newly validated credential.
        return await this.#handleConfigUpdate(
          lc,
          clientID,
          {}, // no config updates, but we want to trigger re-transformation of custom queries if auth changed
          cvr,
          'all',
          undefined,
          validatedConnCtx,
        );
      },
    );
  }

  async deleteClients(
    selector: ConnectionSelector,
    msg: DeleteClientsMessage,
  ): Promise<string[]> {
    const deletedClientIDs = await this.#runInLockForClient(
      selector,
      [msg[0], {deleted: msg[1]}],
      (lc, clientID, msg: Partial<InitConnectionBody>, cvr) =>
        this.#handleConfigUpdate(
          lc,
          clientID,
          msg,
          cvr,
          'missing',
          undefined,
          this.connContextManager.mustGetConnectionContext(selector),
        ),
    );
    return deletedClientIDs ?? [];
  }

  #getTTLClock(now: number): TTLClock {
    // We will update ttlClock with delta from the ttlClockBase to the current time.
    const delta = now - this.#ttlClockBase;
    assert(this.#ttlClock !== undefined, 'ttlClock should be defined');
    const ttlClock = ttlClockFromNumber(
      ttlClockAsNumber(this.#ttlClock) + delta,
    );
    assert(
      ttlClockAsNumber(ttlClock) <= now,
      'ttlClock should be less than or equal to now',
    );
    this.#ttlClock = ttlClock;
    this.#ttlClockBase = now;
    return ttlClock;
  }

  /**
   * @param patchesPoked Whether patches computed against the updater's CVR
   *     have already been poked to clients. If so, the CVR is checked to be
   *     current even when the flush has nothing to write: another
   *     view-syncer may have already committed identical rows at a newer
   *     version, which would otherwise leave this one poking from a stale
   *     CVR whose version it cannot advance.
   */
  #flushUpdater(
    lc: LogContext,
    updater: CVRUpdater,
    patchesPoked = false,
  ): Promise<CVRSnapshot> {
    return startAsyncSpan(tracer, 'vs.#flushUpdater', () =>
      this.#runPriorityOp(lc, 'flushing cvr', async () => {
        // Persist the user the group was pinned to by connection validation
        // so that it survives view-syncer eviction and process restarts.
        const {pinnedUser} = this.connContextManager.getGroupState();
        if (pinnedUser !== undefined) {
          updater.setPinnedUser(pinnedUser);
        }
        const now = Date.now();
        const ttlClock = this.#getTTLClock(now);
        const {cvr, flushed} = await updater.flush(
          lc,
          this.#lastConnectTime,
          now,
          ttlClock,
          patchesPoked,
        );

        if (flushed) {
          // If the CVR was flushed, we restart the ttlClock interval.
          this.#startTTLClockInterval(lc);
        }

        return cvr;
      }),
    );
  }

  /**
   * Flushes an updater whose changes have already been poked. If the flush
   * fails (e.g. the CVR was concurrently modified), the poke is cancelled
   * before the error propagates. The error may only fail the client that
   * initiated the operation, and any other client left mid-poke would fail
   * its next pokeStart.
   */
  async #flushPoked(
    lc: LogContext,
    updater: CVRUpdater,
    pokers: MultiPokeHandler,
  ): Promise<CVRSnapshot> {
    try {
      return await this.#flushUpdater(lc, updater, pokers.patchesSent);
    } catch (e) {
      await pokers.cancel();
      throw e;
    }
  }

  #startTTLClockInterval(lc: LogContext): void {
    this.#stopTTLClockInterval();
    if (this.#shuttingDown) {
      return;
    }
    this.#ttlClockInterval = this.#setTimeout(() => {
      this.#updateTTLClockInCVRWithoutLock(lc);
      this.#startTTLClockInterval(lc);
    }, TTL_CLOCK_INTERVAL);
  }

  #stopTTLClockInterval(): void {
    clearTimeout(this.#ttlClockInterval);
    this.#ttlClockInterval = 0;
  }

  #updateTTLClockInCVRWithoutLock(lc: LogContext): void {
    const rid = randomID();
    lc.debug?.('Syncing ttlClock', rid);
    const start = Date.now();
    const ttlClock = this.#getTTLClock(start);
    this.#cvrStore
      .updateTTLClock(ttlClock, start)
      .then(() => {
        lc.debug?.('Synced ttlClock', rid, `in ${Date.now() - start} ms`);
      })
      .catch(e => {
        lc.warn?.(
          'failed to update TTL clock',
          rid,
          `after ${Date.now() - start} ms`,
          e,
        );
      });
  }

  async #updateCVRConfig(
    lc: LogContext,
    cvr: CVRSnapshot,
    clientID: string,
    customQueryTransformMode: CustomQueryTransformMode,
    connCtx: ConnectionContext,
    fn: (updater: CVRConfigDrivenUpdater) => PatchToVersion[],
  ): Promise<CVRSnapshot> {
    const updater = new CVRConfigDrivenUpdater(
      this.#cvrStore,
      cvr,
      this.#shard,
    );
    let patches: PatchToVersion[];
    try {
      updater.ensureClient(clientID);
      patches = fn(updater);
    } catch (e) {
      // The updater is abandoned, e.g. on a rejected client message. The
      // writes it has queued must not reach the next flush.
      this.#cvrStore.discardPending();
      throw e;
    }

    this.#cvr = await this.#flushUpdater(lc, updater);

    if (cmpVersions(cvr.version, this.#cvr.version) < 0) {
      // Send pokes to catch up clients that are up to date.
      // (Clients that are behind the cvr.version need to be caught up in
      //  #syncQueryPipelineSet(), as row data may be needed for catchup)
      const newCVR = this.#cvr;
      await startAsyncSpan(
        tracer,
        'vs.#updateCVRConfig.pokeClients',
        async () => {
          const pokers = startPoke(
            lc,
            this.#getClients(cvr.version),
            newCVR.version,
          );
          for (const patch of patches) {
            await pokers.addPatch(patch);
          }
          await pokers.end(newCVR.version);
        },
      );
    }

    if (!this.#pipelinesHydrated) {
      await this.#maybeHydratePipelines(lc, this.#cvr, connCtx);
    } else {
      await this.#syncQueryPipelineSet(
        lc,
        this.#cvr,
        customQueryTransformMode,
        connCtx,
      );
    }

    return this.#cvr;
  }

  /**
   * Runs the given `fn` to process the `msg` from within the `#lock`,
   * optionally adding the `newClient` if supplied.
   */
  #runInLockForClient<B, R = void, M extends [cmd: string, B] = [string, B]>(
    selector: ConnectionSelector,
    msg: M,
    fn: (
      lc: LogContext,
      clientID: string,
      body: B,
      cvr: CVRSnapshot,
    ) => Promise<R>,
    newClient?: ClientHandler,
  ): Promise<R | undefined> {
    this.#lc.debug?.('viewSyncer.#runInLockForClient');
    const {clientID, wsID} = selector;
    const [cmd, body] = msg;

    if (newClient || !this.#clients.has(clientID)) {
      this.#lastConnectTime = Date.now();
    }

    return startAsyncSpan(
      tracer,
      `vs.#runInLockForClient(${cmd})`,
      async span => {
        span.setAttribute('clientGroupID', clientGroupLogID(this.id));
        span.setAttribute('clientID', clientID);
        let client: ClientHandler | undefined;
        let result: R | undefined;
        let connCtx: ConnectionContext | undefined;
        try {
          await this.#runInLockWithCVR(async (lc, cvr) => {
            lc = lc
              .withContext('clientID', clientID)
              .withContext('wsID', wsID)
              .withContext('cmd', cmd);
            lc.debug?.('acquired lock for cvr');

            client = this.#clients.get(clientID);
            if (client?.wsID !== wsID || (newClient && client !== newClient)) {
              lc.debug?.('mismatched or superseded client', client?.wsID, wsID);
              // Only respond to messages of the currently connected client.
              // Connections may have been drained or dropped due to an error,
              // or replaced by another connection with the same wsID.
              return;
            }

            connCtx = this.connContextManager.getConnectionContext(selector);

            if (newClient) {
              checkClientAndCVRVersions(client.version(), cvr.version);
            } else if (!this.#clients.has(clientID)) {
              lc.warn?.(`Processing ${cmd} before initConnection was received`);
            }

            lc.debug?.(cmd, body);
            result = await fn(lc, clientID, body, cvr);
          });
        } catch (e) {
          const lc = this.#lc
            .withContext('clientID', clientID)
            .withContext('wsID', wsID)
            .withContext('cmd', cmd);
          lc[getLogLevel(e)]?.(`closing connection with error`, e);
          // The client is failed below, so its context must go even if an
          // auth update advanced the revision while `fn` was running. If
          // the socket was replaced by one reusing the selector meanwhile,
          // the replacement's context is not ours to fail.
          const current = connCtx && this.#currentRegistration(connCtx);
          if (current) {
            this.connContextManager.failConnection(selector, current.revision);
          }
          if (client) {
            // Ideally, propagate the exception to the client's downstream subscription ...
            client.fail(e);
          } else {
            // unless the exception happened before the client could be looked up.
            throw e;
          }
        }
        return result;
      },
    );
  }

  /**
   * The clients that pokes and catch-up are sent to. A client whose
   * connection has not been validated yet is left out: its `initConnection`
   * validates it and then catches it up from its baseCookie, so lock-held
   * work for other clients that runs in the meantime must not send it data.
   */
  #getClients(atVersion?: CVRVersion): ClientHandler[] {
    const clients = [...this.#clients.values()].filter(c => c.validated());
    return atVersion
      ? clients.filter(
          c => cmpVersions(c.version() ?? EMPTY_CVR_VERSION, atVersion) === 0,
        )
      : clients;
  }

  /**
   * The client to send a targeted message (e.g. a query error) to, or
   * `undefined` while its connection is still unvalidated; see #getClients().
   */
  #getValidatedClient(clientID: string): ClientHandler | undefined {
    const client = this.#clients.get(clientID);
    return client?.validated() ? client : undefined;
  }

  // Must be called from within #lock.
  readonly #handleConfigUpdate = (
    lc: LogContext,
    clientID: string,

    {
      clientSchema,
      deleted,
      desiredQueriesPatch,
      activeClients,
    }: Partial<InitConnectionBody>,
    cvr: CVRSnapshot,
    customQueryTransformMode: CustomQueryTransformMode,
    profileID: string | undefined,
    connCtx: ConnectionContext,
  ) =>
    startAsyncSpan(tracer, 'vs.#handleConfigUpdate', async () => {
      const deletedClientIDs: string[] = [];
      const deletedClientGroupIDs: string[] = [];

      cvr = await this.#updateCVRConfig(
        lc,
        cvr,
        clientID,
        customQueryTransformMode,
        connCtx,
        updater => {
          const {ttlClock} = cvr;
          const patches: PatchToVersion[] = [];

          if (clientSchema) {
            updater.setClientSchema(lc, clientSchema);
          }
          if (profileID) {
            updater.setProfileID(lc, profileID);
          }

          // Apply requested patches.
          lc.debug?.(
            `applying ${desiredQueriesPatch?.length ?? 0} query patches`,
          );
          if (desiredQueriesPatch?.length) {
            for (const patch of desiredQueriesPatch) {
              switch (patch.op) {
                case 'put':
                  patches.push(...updater.putDesiredQueries(clientID, [patch]));
                  break;
                case 'del':
                  patches.push(
                    ...updater.markDesiredQueriesAsInactive(
                      clientID,
                      [patch.hash],
                      ttlClock,
                    ),
                  );
                  break;
                case 'clear':
                  patches.push(...updater.clearDesiredQueries(clientID));
                  break;
              }
            }
          }

          const clientIDsToDelete: Set<string> = new Set();

          if (activeClients) {
            // We find all the clients in this client group that are not active.
            const allClientIDs = Object.keys(cvr.clients);
            const activeClientsSet = new Set(activeClients);
            for (const id of allClientIDs) {
              if (!activeClientsSet.has(id)) {
                clientIDsToDelete.add(id);
              }
            }
          }

          if (deleted?.clientIDs?.length) {
            for (const cid of deleted.clientIDs) {
              assert(cid !== clientID, 'cannot delete self');
              clientIDsToDelete.add(cid);
            }
          }

          for (const cid of clientIDsToDelete) {
            const patchesDueToClient = updater.deleteClient(cid, ttlClock);
            patches.push(...patchesDueToClient);
            deletedClientIDs.push(cid);
          }

          if (deleted?.clientGroupIDs?.length) {
            lc.debug?.(
              `ignoring ${deleted.clientGroupIDs.length} deprecated client group deletes`,
            );
          }

          return patches;
        },
      );

      // Send 'deleteClients' ack to the clients.
      if (
        (deletedClientIDs.length && deleted?.clientIDs?.length) ||
        deletedClientGroupIDs.length
      ) {
        const clients = this.#getClients();
        await startAsyncSpan(
          tracer,
          'vs.#handleConfigUpdate.sendDeleteClients',
          () =>
            Promise.allSettled(
              clients.map(client =>
                client.sendDeleteClients(
                  lc,
                  deletedClientIDs,
                  deletedClientGroupIDs,
                ),
              ),
            ),
        );
      }

      this.#scheduleExpireEviction(lc, cvr);
      return deletedClientIDs;
    });

  #scheduleExpireEviction(lc: LogContext, cvr: CVRSnapshot): void {
    const {ttlClock} = cvr;
    this.#stopExpireTimer();
    if (this.#shuttingDown) {
      return;
    }

    // first see if there is any inactive query with a ttl.
    const next = nextEvictionTime(cvr);

    if (next === undefined) {
      lc.debug?.('no inactive queries with ttl');
      // no inactive queries with a ttl. Cancel existing timeout if any.
      return;
    }

    // It is common for many queries to be evicted close to the same time, so
    // we add a small delay so we can collapse multiple evictions into a
    // single timer. However, don't add the delay if we're already at the
    // maximum timer limit, as that's not about collapsing.
    const delay = Math.max(
      TTL_TIMER_HYSTERESIS,
      Math.min(
        ttlClockAsNumber(next) -
          ttlClockAsNumber(ttlClock) +
          TTL_TIMER_HYSTERESIS,
        MAX_TTL_MS,
      ),
    );

    lc.debug?.('Scheduling eviction timer to run in ', delay, 'ms');
    this.#expiredQueriesTimer = this.#setTimeout(() => {
      this.#expiredQueriesTimer = 0;
      this.#runInLockWithCVR((lc, cvr) =>
        this.#removeExpiredQueries(lc, cvr),
      ).catch(e =>
        // If an error occurs (e.g. ownership change), propagate the error
        // to the main run() loop (see #failRun).
        this.#failRun(e),
      );
    }, delay);
  }

  /**
   * Adds and hydrates pipelines for queries whose results are already
   * recorded in the CVR. Namely:
   *
   * 1. The CVR state version and database version are the same.
   * 2. The transformation hash of the queries equal those in the CVR.
   *
   * Note that by definition, only "got" queries can satisfy condition (2),
   * as desired queries do not have a transformation hash.
   *
   * This is an initialization step that sets up pipeline state without
   * the expensive of loading and diffing CVR row state.
   *
   * This must be called from within the #lock.
   */
  async #hydrateUnchangedQueries(
    lc: LogContext,
    cvr: CVRSnapshot,
    connCtx: ConnectionContext,
    hydrationPassStats: HydrationPassStats,
    hydrationBudget: HydrationBudget,
    previousQueries?: ReadonlyMap<string, QueryInfo>,
  ): Promise<Set<string>> {
    assert(this.#pipelines.initialized(), 'pipelines must be initialized');

    const dbVersion = this.#pipelines.currentVersion();
    const cvrVersion = cvr.version;

    if (cvrVersion.stateVersion !== dbVersion) {
      lc.info?.(
        `CVR (${versionToCookie(cvrVersion)}) is behind db ${dbVersion}`,
      );
      return new Set(); // hydration needs to be run with the CVR updater.
    }

    const gotQueries = Object.entries(cvr.queries).filter(
      ([_, state]) => state.transformationHash !== undefined,
    );

    const {required: requiredGotQueries} = classifyQueriesForHydration(
      gotQueries.map(([, query]) => query),
    );
    const customQueries: Map<string, CustomQueryRecord> = new Map();
    const otherQueries: (ClientQueryRecord | InternalQueryRecord)[] = [];
    const inactivatedCount = gotQueries.length - requiredGotQueries.length;

    const transformedQueries: TransformedAndHashed[] = [];

    for (const query of requiredGotQueries) {
      if (query.type === 'custom') {
        const previous = previousQueries?.get(query.id);
        if (
          previous &&
          previous.transformationHash === query.transformationHash
        ) {
          transformedQueries.push({
            id: query.id,
            transformationHash: previous.transformationHash,
            transformedAst: previous.originalAst ?? previous.transformedAst,
          });
        } else {
          customQueries.set(query.id, query);
        }
      } else {
        otherQueries.push(query);
      }
    }

    let customErrorCount = 0;
    let customHashMismatchCount = 0;
    let otherHashMismatchCount = 0;
    if (customQueries.size > 0 && !this.#customQueryTransformer) {
      lc.warn?.(
        'Custom/named queries were requested but no `ZERO_QUERY_URL` is configured for Zero Cache.',
      );
    }
    const customQueryTransformer = this.#customQueryTransformer;
    if (customQueryTransformer && customQueries.size > 0) {
      // Always transform custom queries during initialization to ensure
      // authorization validation with current auth context.
      // The round trip is remote latency, not hydration, so it must not spend
      // the budget. See HydrationBudget.excluding.
      const transformedCustomQueries = await hydrationBudget.excluding(() =>
        this.#runPriorityOp(
          lc,
          '#hydrateUnchangedQueries transforming custom queries',
          () =>
            this.#awaitAPIServer(() =>
              customQueryTransformer.transform(connCtx, customQueries.values()),
            ),
        ),
      );
      // Uncached results can also return the authoritative server userID
      // for that snapshot.
      if (
        transformedCustomQueries.kind === 'success' &&
        !transformedCustomQueries.cached
      ) {
        this.connContextManager.validateConnection(
          connCtx,
          connCtx.revision,
          transformedCustomQueries.validation,
        );
      }

      // Only process queries that successfully transformed and transformed to
      // the same transformationHash as in the CVR here.
      // Queries that failed to transform will be retransformed by
      // #syncQueryPipelineSet, if they fail again errors will be sent to
      // the client.
      if (Array.isArray(transformedCustomQueries.result)) {
        for (const q of transformedCustomQueries.result) {
          if ('error' in q) {
            customErrorCount++;
          } else if (
            q.transformationHash !== customQueries.get(q.id)?.transformationHash
          ) {
            customHashMismatchCount++;
          } else {
            transformedQueries.push(q);
          }
        }
      }
    }

    for (const q of otherQueries) {
      const transformed = transformAndHashQuery(
        lc,
        q.id,
        q.ast,
        must(this.#pipelines.currentPermissions()).permissions ?? {
          tables: {},
        },
        connCtx.auth?.type === 'jwt' ? connCtx.auth : undefined,
        q.type === 'internal',
      );
      if (transformed.transformationHash === q.transformationHash) {
        // only process queries that transformed to the same
        // transformationHash as in the CVR here
        transformedQueries.push(transformed);
      } else {
        otherHashMismatchCount++;
      }
    }

    lc.info?.(
      `hydrateUnchangedQueries: ${gotQueries.length} got queries, ` +
        `${inactivatedCount} inactivated, ` +
        `${customErrorCount} custom transform errors, ` +
        `${customHashMismatchCount} custom hash mismatches, ` +
        `${otherHashMismatchCount} other hash mismatches, ` +
        `${transformedQueries.length} hydrated`,
    );

    const driftedQueryIDs = new Set<string>();
    const queryCoveringIndex = this.#config.enableQueryCovering
      ? new QueryCoveringIndex(this.#pipelines.queries())
      : undefined;
    let totalHydratedQueries = 0;
    let coveredHydratedQueries = 0;
    let firstCoveredQuery: QueryCoverageShadowHit | undefined;

    for (const {
      id: queryID,
      transformationHash,
      transformedAst,
    } of transformedQueries) {
      const query = cvr.queries[queryID];
      const queryName = query.type === 'custom' ? query.name : undefined;
      if (
        query.type !== 'internal' &&
        this.#hydrationCircuitBreaker.isOpen(transformationHash)
      ) {
        // The breaker is open for this transformation (typically tripped by a
        // query earlier in this loop that shares it). Not hydrating leaves the
        // pipeline missing, so #syncQueryPipelineSet removes and errors the
        // query like any circuit-broken query, without burning a timeout.
        lc.info?.(
          `skipping hydration of ${queryID}: hydration circuit breaker open`,
        );
        continue;
      }
      const covered = queryCoveringIndex
        ? this.#findQueryCoverageShadowHit(
            queryCoveringIndex,
            queryID,
            transformationHash,
            transformedAst,
            queryName,
          )
        : undefined;
      totalHydratedQueries++;
      if (covered) {
        coveredHydratedQueries++;
        firstCoveredQuery ??= covered;
      }
      const timer = this.#timer(lc, 'hydration');
      let count = 0;
      let timedOut = false;
      await startAsyncSpan(
        tracer,
        'vs.#hydrateUnchangedQueries.addQuery',
        async span => {
          span.setAttribute('queryHash', queryID);
          span.setAttribute('transformationHash', transformationHash);
          span.setAttribute('table', transformedAst.table);
          if (queryName !== undefined) {
            span.setAttribute('queryName', queryName);
          }
          for (const change of this.#pipelines.addQuery(
            transformationHash,
            queryID,
            transformedAst,
            await timer.start(),
            queryName,
            'unchanged-query-rehydrate',
          )) {
            if (change === 'yield') {
              if (
                query.type !== 'internal' &&
                this.#hydrationCircuitBreaker.exceeded(timer.totalElapsed())
              ) {
                // Breaking out returns the addQuery generator, which tears
                // down the partially built pipeline. The time slice that
                // exposed the timeout still ends with a yield.
                timedOut = true;
                await timer.yieldProcess('yield in hydrateUnchangedQueries');
                break;
              }
              await timer.yieldProcess('yield in hydrateUnchangedQueries');
            } else {
              count++;
            }
          }
        },
      );

      const elapsed = timer.totalElapsed();
      if (timedOut) {
        // No pipeline was registered, so #syncQueryPipelineSet sees the query
        // as missing. The breaker is now open for it, so that pass removes
        // the query and errors it to the client instead of hydrating it again.
        this.#recordHydrationTimeout(
          lc,
          {
            id: queryID,
            ast: transformedAst,
            transformationHash,
            name: queryName,
          },
          elapsed,
          count,
        );
        continue;
      }
      hydrationPassStats.activeHydratedQueries++;
      this.#hydrations.add(1);
      this.#hydrationTime.recordMs(elapsed);
      // Keyed by query id like the other hydration path: the inspector looks
      // metrics and ASTs up by query id, and removeQuery() is keyed by it too.
      this.#addQueryMaterializationServerMetric(queryID, elapsed);
      this.#inspectorDelegate.addQuery(queryID, transformedAst);
      lc.debug?.(`hydrated ${count} rows for ${queryID} (${elapsed} ms)`);
      if (elapsed > this.#slowHydrateThreshold) {
        this.#logSlowHydration(
          lc,
          {
            id: queryID,
            ast: transformedAst,
            transformationHash,
            name: queryName,
          },
          elapsed,
        );
      }

      let drifted = false;
      // Drift detection: compare the just-computed candidate signature against
      // the signature stored in the CVR. They should match for a deterministic
      // query at the same db state. A mismatch indicates a query containing
      // the Cap operator picked a different N-row subset on re-execution.
      // Remove the query from pipelines so #syncQueryPipelineSet 'missing'
      // re-executes it via the CVRQueryDrivenUpdater path, where the row diff
      // will be properly emitted to the client.
      //
      // Skip when the stored signature is absent — legacy queries from before
      // this feature was deployed have no signature to compare against, and a
      // forced re-execution would needlessly resend rows to the client. Such
      // queries get their signature initialized whenever they next re-execute
      // via the normal path (transformation hash change, etc.), at which
      // point drift detection becomes effective for subsequent cycles.
      const priorSig = this.#cvrStore.rowSetSignature(queryID);
      if (priorSig !== undefined) {
        const candidateSig = this.#pipelines.rowSetSignature(queryID) ?? 0n;
        if (priorSig !== candidateSig) {
          lc.warn?.(
            `rowSetSignature drift for query ${queryID}: ` +
              `prior=${priorSig.toString(16)} new=${candidateSig.toString(16)} ` +
              `(${count} rows). Removing from pipelines for full re-execution.`,
          );
          this.#rowSetSignatureDrifts.add(1);
          this.#pipelines.removeQuery(queryID);
          driftedQueryIDs.add(queryID);
          drifted = true;
        }
      }

      if (!drifted && queryCoveringIndex) {
        queryCoveringIndex.add(queryID, {
          transformedAst,
          transformationHash,
          ...(queryName !== undefined && {queryName}),
        });
      }
    }

    this.#logQueryCoverageShadowSummary(
      lc,
      'hydrate-unchanged',
      totalHydratedQueries,
      coveredHydratedQueries,
      firstCoveredQuery,
    );

    return driftedQueryIDs;
  }

  #processTransformedCustomQueries(
    lc: LogContext,
    transformedCustomQueries:
      | (TransformedAndHashed | ErroredQuery)[]
      | TransformFailedBody,
    cb: (q: TransformedAndHashed) => void,
    customQueryMap: Map<string, CustomQueryRecord>,
  ): string[] {
    if ('kind' in transformedCustomQueries) {
      this.#sendQueryTransformErrorToClients(
        customQueryMap,
        transformedCustomQueries,
      );
      return transformedCustomQueries.queryIDs;
    }

    const appQueryErrors: ErroredQuery[] = [];

    for (const q of transformedCustomQueries) {
      if ('error' in q) {
        // `q.message` and `q.details` are app-supplied and can carry
        // arbitrary data, so they stay out of the log. The client still
        // receives the whole error, including both, via
        // `#sendQueryTransformErrorToClients` below.
        lc.warn?.('Error transforming custom query', {
          id: q.id,
          name: q.name,
          error: q.error,
          hasDetails: q.details !== undefined,
        });
        appQueryErrors.push(q);
        continue;
      }
      cb(q);
    }

    this.#sendQueryTransformErrorToClients(customQueryMap, appQueryErrors);
    return appQueryErrors.map(q => q.id);
  }

  #sendQueryTransformErrorToClients(
    customQueryMap: Map<string, CustomQueryRecord>,
    errorOrErrors: ErroredQuery[] | TransformFailedBody,
  ) {
    const getAffectedClientIDs = (queryIDs: string[]): Set<string> => {
      const clientIds = new Set<string>();
      for (const queryID of queryIDs) {
        const q = customQueryMap.get(queryID);
        assert(
          q,
          `got an error for query ${queryID} that does not map back to a custom query`,
        );
        Object.keys(q.clientState).forEach(id => clientIds.add(id));
      }
      return clientIds;
    };

    // send the transform failed error to each affected client
    if ('queryIDs' in errorOrErrors) {
      for (const clientId of getAffectedClientIDs(errorOrErrors.queryIDs)) {
        this.#getValidatedClient(clientId)?.sendQueryTransformFailedError(
          errorOrErrors,
        );
      }

      return;
    }

    // Group and send application errors to each affected client
    const appErrorGroups = new Map<string, ErroredQuery[]>();

    for (const err of errorOrErrors) {
      // Application errors need to be grouped by client
      for (const clientId of getAffectedClientIDs([err.id])) {
        getOrInsertComputed(appErrorGroups, clientId, newArray).push(err);
      }
    }

    for (const [clientId, errors] of appErrorGroups) {
      this.#getValidatedClient(clientId)?.sendQueryTransformApplicationErrors(
        errors,
      );
    }
  }

  #addQueryMaterializationServerMetric(queryID: string, elapsed: number) {
    this.#inspectorDelegate.addMetric(
      'query-materialization-server',
      elapsed,
      queryID,
    );
  }

  #findQueryCoverageShadowHit(
    queryCoveringIndex: QueryCoveringIndex,
    queryID: string,
    transformationHash: string,
    ast: AST,
    queryName?: string | undefined,
  ): QueryCoverageShadowHit | undefined {
    const covering = queryCoveringIndex.findCoveringQuery(queryID, ast);
    if (!covering) {
      return undefined;
    }

    return {
      coveredQueryHash: queryID,
      coveredTransformationHash: transformationHash,
      ...(queryName !== undefined && {coveredQueryName: queryName}),
      coveringQueryHash: covering.queryID,
      coveringTransformationHash: covering.transformationHash,
      ...(covering.queryName !== undefined && {
        coveringQueryName: covering.queryName,
      }),
    };
  }

  #logQueryCoverageShadowSummary(
    lc: LogContext,
    hydrationPath: QueryCoverageHydrationPath,
    totalHydratedQueries: number,
    coveredHydratedQueries: number,
    firstCoveredQuery: QueryCoverageShadowHit | undefined,
  ) {
    if (!this.#config.enableQueryCovering || totalHydratedQueries === 0) {
      return;
    }

    let coverageLC = lc
      .withContext('appID', this.#shard.appID)
      .withContext('shardNum', this.#shard.shardNum)
      .withContext('clientGroupID', clientGroupLogID(this.id))
      .withContext('queryCoverageMode', 'shadow')
      .withContext('hydrationPath', hydrationPath)
      .withContext('totalHydratedQueries', totalHydratedQueries)
      .withContext('coveredHydratedQueries', coveredHydratedQueries)
      .withContext(
        'uncoveredHydratedQueries',
        totalHydratedQueries - coveredHydratedQueries,
      );

    if (firstCoveredQuery) {
      coverageLC = coverageLC
        .withContext(
          'firstCoveredQueryHash',
          firstCoveredQuery.coveredQueryHash,
        )
        .withContext(
          'firstCoveredTransformationHash',
          firstCoveredQuery.coveredTransformationHash,
        )
        .withContext(
          'firstCoveringQueryHash',
          firstCoveredQuery.coveringQueryHash,
        )
        .withContext(
          'firstCoveringTransformationHash',
          firstCoveredQuery.coveringTransformationHash,
        );
      if (firstCoveredQuery.coveredQueryName !== undefined) {
        coverageLC = coverageLC.withContext(
          'firstCoveredQueryName',
          firstCoveredQuery.coveredQueryName,
        );
      }
      if (firstCoveredQuery.coveringQueryName !== undefined) {
        coverageLC = coverageLC.withContext(
          'firstCoveringQueryName',
          firstCoveredQuery.coveringQueryName,
        );
      }
    }

    coverageLC.info?.('query coverage shadow summary');
  }

  /**
   * Adds and/or removes queries to/from the PipelineDriver to bring it
   * in sync with the set of queries in the CVR (both got and desired).
   * If queries are added, removed, or queried due to a new state version,
   * a new CVR version is created and pokes sent to connected clients.
   *
   * This must be called from within the #lock.
   */
  #syncQueryPipelineSet(
    lc: LogContext,
    cvr: CVRSnapshot,
    customQueryTransformMode: CustomQueryTransformMode,
    connCtx: ConnectionContext,
    driftedQueryIDs: Set<string> = new Set(),
    hydrationBudget = new HydrationBudget(
      this.#config.viewSyncerHydrationBudgetMs ?? 0,
      this.#now,
    ),
    hydrationPassStats: HydrationPassStats = {
      activeHydratedQueries: 0,
      inactiveHydratedQueries: 0,
    },
    previousQueries?: ReadonlyMap<string, QueryInfo>,
  ) {
    return startAsyncSpan(tracer, 'vs.#syncQueryPipelineSet', async span => {
      const start = performance.now();
      span.setAttribute('clientGroupID', clientGroupLogID(this.id));
      assert(
        this.#pipelines.initialized(),
        'pipelines must be initialized (syncQueryPipelineSet)',
      );

      if (this.#ttlClock === undefined) {
        // Get it from the CVR or initialize it to now.
        this.#ttlClock = cvr.ttlClock;
      }
      const now = Date.now();
      const ttlClock = this.#getTTLClock(now);

      const cvrQueryEntires = Object.entries(cvr.queries);
      const transformedQueries: {
        id: string;
        origQuery: QueryRecord;
        transformed: TransformedAndHashed;
      }[] = [];
      const naturallyExpiredQueryIDs = new Set(
        cvrQueryEntires
          .map(([, query]) => query)
          .filter(query => expired(ttlClock, query))
          .map(query => query.id),
      );
      if (naturallyExpiredQueryIDs.size > 0) {
        this.#queryEvictions.add(naturallyExpiredQueryIDs.size, {
          reason: 'ttl',
        });
      }
      const hydrationCandidates = cvrQueryEntires
        .map(([, query]) => query)
        .filter(query => !naturallyExpiredQueryIDs.has(query.id));
      const {required, optional} =
        classifyQueriesForHydration(hydrationCandidates);
      const requiredQueryIDs = new Set(required.map(query => query.id));
      // A budget-evicted query is converted to a removal after trackQueries(),
      // so an optional candidate must already be gotten: otherwise
      // #trackExecuted would announce it with a 'put' that the eviction's 'del'
      // would have to retract within the same poke. See the assertion in
      // #addAndRemoveQueries. Never-gotten inactive queries are therefore left
      // untouched while the budget is enabled -- not hydrated, but not removed
      // either, so their remaining TTL and desired state survive.
      const optionalToHydrate =
        hydrationBudget.limitMs === 0
          ? optional
          : optional.filter(query => query.patchVersion !== undefined);

      if (
        !this.#customQueryTransformer &&
        hydrationCandidates.some(query => query.type === 'custom')
      ) {
        lc.warn?.(
          'Custom/named queries were requested but no `ZERO_QUERY_URL` is configured for Zero Cache.',
        );
      }

      const customQueryTransformer = this.#customQueryTransformer;
      const erroredQueryIDs: string[] = [];
      let transformedCustomQueryCount = 0;

      const transformOtherQueries = (queries: readonly QueryRecord[]): void => {
        for (const origQuery of queries) {
          if (origQuery.type === 'custom') {
            continue;
          }
          const transformed = transformAndHashQuery(
            lc,
            origQuery.id,
            origQuery.ast,
            must(this.#pipelines.currentPermissions()).permissions ?? {
              tables: {},
            },
            connCtx.auth?.type === 'jwt' ? connCtx.auth : undefined,
            origQuery.type === 'internal',
          );
          transformedQueries.push({
            id: origQuery.id,
            origQuery,
            transformed,
          });
        }
      };

      const shouldTransformCustomQuery = (query: CustomQueryRecord) => {
        if (customQueryTransformMode === 'all') {
          return true;
        }
        if (this.#pipelines.queries().has(query.id)) {
          return false;
        }
        const previous = previousQueries?.get(query.id);
        if (
          previous &&
          previous.transformationHash === query.transformationHash
        ) {
          return false;
        }
        return true;
      };

      const transformCustomQueries = async (
        queries: readonly CustomQueryRecord[],
      ): Promise<void> => {
        if (!customQueryTransformer || queries.length === 0) {
          return;
        }
        transformedCustomQueryCount += queries.length;
        // Always re-transform custom queries on client connection for security.
        // This ensures the user's API server validates authorization with the
        // current auth context.
        const transformStart = performance.now();
        let transformedCustomQueries: HashedTransformResponse;
        try {
          // Remote latency, not hydration. See HydrationBudget.excluding.
          transformedCustomQueries = await hydrationBudget.excluding(() =>
            this.#runPriorityOp(
              lc,
              '#syncQueryPipelineSet transforming custom queries',
              () =>
                this.#awaitAPIServer(() =>
                  customQueryTransformer.transform(connCtx, queries),
                ),
            ),
          );

          // Check if transform failed entirely (HTTP error or server-side failure).
          // This should disconnect the client and keep existing pipelines intact.
          if (transformedCustomQueries.kind === 'failed') {
            throw new ProtocolErrorWithLevel(
              transformedCustomQueries.result,
              'warn',
            );
          } else {
            // If the transform wasn't cached, we mark the connection as validated.
            // This also threads the authoritative server userID through the
            // revision check so auth races do not validate stale credentials.
            if (!transformedCustomQueries.cached) {
              this.connContextManager.validateConnection(
                connCtx,
                connCtx.revision,
                transformedCustomQueries.validation,
              );
            }
            this.#queryTransformations.add(1, {result: 'success'});
          }
        } catch (e) {
          this.#queryTransformations.add(1, {result: 'error'});
          throw e;
        } finally {
          const transformDuration = performance.now() - transformStart;
          this.#queryTransformationTime.recordMs(transformDuration);
        }

        // Process the transformed queries and track which ones succeeded.
        const successfullyTransformedCustomQueries = new Map<
          string,
          TransformedAndHashed
        >();
        const customQueryMap = new Map(queries.map(query => [query.id, query]));
        erroredQueryIDs.push(
          ...this.#processTransformedCustomQueries(
            lc,
            transformedCustomQueries.result,
            (q: TransformedAndHashed) => {
              const origQuery = customQueryMap.get(q.id);
              if (origQuery) {
                successfullyTransformedCustomQueries.set(q.id, q);
                transformedQueries.push({
                  id: q.id,
                  origQuery,
                  transformed: q,
                });
              }
            },
            customQueryMap,
          ),
        );

        // Check for queries whose transformation hash changed and log for debugging.
        // The old pipelines will be removed and destroyed when
        // PipelineManager.addQuery is called with an existing query id and
        // different transformation hash.
        for (const [
          queryID,
          newTransform,
        ] of successfullyTransformedCustomQueries) {
          const existingTransformHash =
            cvr.queries[queryID]?.transformationHash;
          if (existingTransformHash) {
            const oldHash = existingTransformHash;
            const newHash = newTransform.transformationHash;

            if (oldHash !== newHash) {
              // Transformation changed - log and check for thrashing.
              // The unhydrateQueries mechanism below will remove the old pipeline,
              // and addQueries will add the new one.
              lc.info?.(
                `Query ${queryID} transformation changed: ${oldHash} -> ${newHash}`,
              );
              this.#checkForThrashing(queryID);
              this.#queryTransformationHashChanges.add(1);
            } else {
              // hash is the same (no re-hydration needed)
              this.#queryTransformationNoOps.add(1);
            }
          }
          // else: new query, will be added normally
        }
      };

      // Required and optional queries are transformed together in a single
      // batch. A transform is a cheap AST build and the custom-query remote
      // round trip dominates its cost, so splitting the batch to save optional
      // transforms would cost more than it saves. The budget gates hydration,
      // which is the expensive part, at query boundaries below.
      const queriesToTransform = [...required, ...optionalToHydrate];
      transformOtherQueries(queriesToTransform);

      if (customQueryTransformMode === 'missing' && previousQueries) {
        for (const query of queriesToTransform) {
          if (
            query.type === 'custom' &&
            !this.#pipelines.queries().has(query.id)
          ) {
            const previous = previousQueries.get(query.id);
            if (
              previous &&
              previous.transformationHash === query.transformationHash
            ) {
              this.#queryTransformationNoOps.add(1);
              transformedQueries.push({
                id: query.id,
                origQuery: query,
                transformed: {
                  id: query.id,
                  transformationHash: previous.transformationHash,
                  transformedAst:
                    previous.originalAst ?? previous.transformedAst,
                },
              });
            }
          }
        }
      }

      await transformCustomQueries(
        queriesToTransform.filter(
          (query): query is CustomQueryRecord =>
            query.type === 'custom' && shouldTransformCustomQuery(query),
        ),
      );

      // Queries whose hydration circuit breaker is open are not hydrated.
      // They are removed from the CVR like transform-errored queries, and the
      // affected clients receive an error for them.
      // Only queries that would otherwise be hydrated are subject to the
      // breaker; a query whose pipeline is already running with this
      // transformation needs no hydration and is left alone.
      const circuitBrokenQueries = transformedQueries
        .filter(
          ({id, origQuery, transformed}) =>
            origQuery.type !== 'internal' &&
            this.#pipelines.queries().get(id)?.transformationHash !==
              transformed.transformationHash &&
            this.#hydrationCircuitBreaker.isOpen(
              transformed.transformationHash,
            ),
        )
        .map(({id, origQuery, transformed}) => ({
          id,
          transformationHash: transformed.transformationHash,
          name: origQuery.type === 'custom' ? origQuery.name : undefined,
        }));
      if (circuitBrokenQueries.length > 0) {
        this.#rejectCircuitBrokenQueries(lc, cvr, circuitBrokenQueries);
      }

      const removeQueriesQueryIds: Set<string> = new Set([
        ...naturallyExpiredQueryIDs,
        ...erroredQueryIDs,
        ...circuitBrokenQueries.map(({id}) => id),
      ]);
      const addQueries = transformedQueries
        .map(({id, origQuery, transformed}) => ({
          id,
          ast: transformed.transformedAst,
          transformationHash: transformed.transformationHash,
          name: origQuery.type === 'custom' ? origQuery.name : undefined,
        }))
        .filter(
          q =>
            !removeQueriesQueryIds.has(q.id) &&
            this.#pipelines.queries().get(q.id)?.transformationHash !==
              q.transformationHash,
        );
      const hydrationOrder = new Map(
        [...required, ...optional].map((query, index) => [query.id, index]),
      );
      addQueries.sort(
        (a, b) =>
          must(hydrationOrder.get(a.id)) - must(hydrationOrder.get(b.id)),
      );
      const requiredAddQueries = addQueries.filter(query =>
        requiredQueryIDs.has(query.id),
      );
      const optionalAddQueries = addQueries.filter(
        query => !requiredQueryIDs.has(query.id),
      );

      lc.info?.(
        `syncQueryPipelineSet: ${cvrQueryEntires.length} CVR queries, ` +
          `${transformedCustomQueryCount} custom re-transformed, ` +
          `${erroredQueryIDs.length} errored, ` +
          `${circuitBrokenQueries.length} circuit-broken, ` +
          `${removeQueriesQueryIds.size} to remove, ` +
          `${addQueries.length} to add`,
      );

      for (const q of addQueries) {
        const orig = cvr.queries[q.id];
        lc.debug?.(
          'ViewSyncer adding query',
          q.ast,
          'transformed from',
          orig.type === 'custom' ? orig.name : orig.ast,
        );
      }

      if (addQueries.length > 0 || removeQueriesQueryIds.size > 0) {
        await this.#addAndRemoveQueries(
          lc,
          cvr,
          requiredAddQueries,
          optionalAddQueries,
          Array.from(removeQueriesQueryIds, id => ({id})),
          hydrationBudget,
          hydrationPassStats,
          driftedQueryIDs,
        );
        if (addQueries.length > 0) {
          this.#viewSyncerHydration.recordMs(performance.now() - start);
        }
      } else {
        // Nothing to hydrate, so nothing could have been evicted. Reporting an
        // exhausted pass here would log and count a budget "exhaustion" that
        // had no queries at stake.
        await this.#catchupClients(lc, cvr);
      }
    });
  }

  /**
   * Check if a query is being replaced too frequently (thrashing).
   * Logs a warning if the query has been replaced more than 3 times in 60 seconds.
   */
  #checkForThrashing(queryID: string) {
    const THRASH_WINDOW_MS = 60_000; // 60 seconds
    const THRASH_THRESHOLD = 3;
    const now = Date.now();

    let record = this.#queryReplacements.get(queryID);
    if (!record) {
      record = {count: 1, windowStart: now};
      this.#queryReplacements.set(queryID, record);
      return;
    }

    // If outside the time window, delete the old entry and create a new one
    if (now - record.windowStart > THRASH_WINDOW_MS) {
      this.#queryReplacements.delete(queryID);
      this.#queryReplacements.set(queryID, {count: 1, windowStart: now});
      return;
    }

    // Increment count within the window
    record.count++;

    if (record.count >= THRASH_THRESHOLD) {
      this.#lc.warn?.(
        `Query thrashing detected for query ${queryID}. ${record.count} replacements in 60s. This may indicate clients with different auth contexts connecting to the same client group.`,
      );
    }
  }

  /**
   * Records that hydrating `query` was aborted for exceeding the query
   * hydration timeout, and opens its circuit breaker.
   */
  #recordHydrationTimeout(
    lc: LogContext,
    query: HydrationQuery,
    elapsedMs: number,
    rowCount?: number,
  ): void {
    this.#hydrationCircuitBreaker.trip(query.transformationHash);
    this.#hydrationTimeouts.add(1);
    if (!lc.warn) {
      return;
    }
    // The aborted hydration has torn its pipeline down, so the shape is
    // computed again. A timeout opens the query's circuit breaker, so this is
    // at most once per query per breaker window.
    const shape = queryShape(query.ast);
    lc.warn('Query hydration aborted for exceeding the hydration timeout', {
      clientGroupID: clientGroupLogID(this.id),
      queryHash: query.id,
      transformationHash: query.transformationHash,
      ...(query.name !== undefined && {queryName: query.name}),
      queryShape: shape.hash,
      hydrationTimeoutMs: this.#hydrationCircuitBreaker.timeoutMs,
      hydrationElapsedMs: elapsedMs,
      ...(rowCount !== undefined && {hydrationRowCount: rowCount}),
      circuitBreakerOpenMs: this.#hydrationCircuitBreaker.openMs,
      zql: shape.zql,
    });
  }

  /**
   * Logs a hydration that exceeded the slow hydration threshold.
   *
   * The query is logged as its {@link queryShape}, with literal values
   * redacted, and each shape is logged at most once per
   * {@link SLOW_HYDRATION_LOG_WINDOW_MS}. The next log of a shape reports how
   * many slow hydrations of it were suppressed in the meantime.
   */
  #logSlowHydration(
    lc: LogContext,
    query: HydrationQuery,
    elapsedMs: number,
  ): void {
    if (!lc.warn) {
      return;
    }
    // The pipeline computed the shape when it hydrated the query.
    const stats = this.#pipelines.hydrationStats(query.id);
    const shape = stats?.shape ?? queryShape(query.ast);
    const suppressed = slowHydrationLogThrottle.admit(
      `${query.name ?? ''}:${shape.hash}`,
    );
    if (suppressed === undefined) {
      return;
    }
    lc.warn('Slow query materialization', {
      zeroEvent: 'query-slow-hydration',
      clientGroupID: clientGroupLogID(this.id),
      queryHash: query.id,
      transformationHash: query.transformationHash,
      ...(query.name !== undefined && {queryName: query.name}),
      queryShape: shape.hash,
      hydrationTimeMs: elapsedMs,
      ...(stats && {
        hydrationRowCount: stats.rowCount,
        hydrationRowsRead: stats.rowsRead,
      }),
      ...(stats !== undefined &&
        stats.planWarnings.length > 0 && {
          planWarnings: stats.planWarnings.map(planWarningMessage),
        }),
      ...(suppressed > 0 && {suppressedSinceLastLog: suppressed}),
      zql: shape.zql,
    });
  }

  /** Records that `query` was rejected without hydration by its open breaker. */
  #recordCircuitBreakerRejection(
    lc: LogContext,
    query: {id: string; transformationHash: string; name?: string | undefined},
  ): void {
    this.#hydrationCircuitBreakerRejections.add(1);
    lc.warn?.('Query rejected by its open hydration circuit breaker', {
      clientGroupID: clientGroupLogID(this.id),
      queryHash: query.id,
      transformationHash: query.transformationHash,
      ...(query.name !== undefined && {queryName: query.name}),
      hydrationTimeoutMs: this.#hydrationCircuitBreaker.timeoutMs,
      circuitBreakerOpenMs: this.#hydrationCircuitBreaker.openMs,
    });
  }

  /**
   * Handles queries whose hydration circuit breaker is open: they are counted,
   * logged, and errored to the affected clients. The caller removes them from
   * the CVR.
   */
  #rejectCircuitBrokenQueries(
    lc: LogContext,
    cvr: CVRSnapshot,
    queries: readonly {
      id: string;
      transformationHash: string;
      name?: string | undefined;
    }[],
  ): void {
    for (const query of queries) {
      this.#recordCircuitBreakerRejection(lc, query);
    }
    this.#queryEvictions.add(queries.length, {
      reason: 'hydration-circuit-breaker',
    });
    this.#sendHydrationTimeoutErrors(cvr, queries);
  }

  /**
   * Sends a per-query error to every client that desires one of `queries`.
   * The error goes out as a `transformError` application error, which every
   * client understands as "this query errored" without affecting the
   * connection or the client's other queries.
   */
  #sendHydrationTimeoutErrors(
    cvr: CVRSnapshot,
    queries: readonly {id: string; name?: string | undefined}[],
  ): void {
    const timeoutMs = this.#hydrationCircuitBreaker.timeoutMs;
    const errorsByClient = new Map<string, ErroredQuery[]>();
    for (const {id, name} of queries) {
      const query = cvr.queries[id];
      if (query === undefined || query.type === 'internal') {
        continue;
      }
      const error: ErroredQuery = {
        error: 'app',
        id,
        name: name ?? (query.type === 'custom' ? query.name : 'legacy'),
        message:
          `Query hydration exceeded the ${timeoutMs}ms limit ` +
          `(ZERO_VIEW_SYNCER_QUERY_HYDRATION_TIMEOUT_MS) and was aborted`,
        details: {kind: 'HydrationTimeout', timeoutMs},
      };
      for (const clientID of Object.keys(query.clientState)) {
        getOrInsertComputed(errorsByClient, clientID, newArray).push(error);
      }
    }
    for (const [clientID, errors] of errorsByClient) {
      this.#getValidatedClient(clientID)?.sendQueryTransformApplicationErrors(
        errors,
      );
    }
  }

  #recordHydrationBudgetExhaustion(
    lc: LogContext,
    hydrationBudget: HydrationBudget,
    activeHydratedQueries: number,
    inactiveHydratedQueries: number,
    inactiveEvictedQueryIDs: readonly string[],
  ): void {
    const elapsedMs = hydrationBudget.exhaustedAtMs;
    if (elapsedMs === undefined) {
      return;
    }

    this.#hydrationBudgetExhaustions.add(1);
    this.#hydrationBudgetEvictions.add(inactiveEvictedQueryIDs.length);
    this.#hydrationBudgetElapsed.record(elapsedMs);
    this.#hydrationBudgetOvershoot.record(
      Math.max(0, elapsedMs - hydrationBudget.limitMs),
    );
    if (inactiveEvictedQueryIDs.length > 0) {
      this.#queryEvictions.add(inactiveEvictedQueryIDs.length, {
        reason: 'hydration-budget',
      });
    }
    lc.info?.('view-syncer hydration budget exhausted', {
      clientGroupID: clientGroupLogID(this.id),
      hydrationBudgetMs: hydrationBudget.limitMs,
      hydrationElapsedMs: elapsedMs,
      activeHydratedQueries,
      inactiveHydratedQueries,
      inactiveEvictedQueries: inactiveEvictedQueryIDs.length,
      firstEvictedQueryHash: inactiveEvictedQueryIDs[0] ?? null,
    });
  }

  // This must be called from within the #lock.
  #addAndRemoveQueries(
    lc: LogContext,
    cvr: CVRSnapshot,
    requiredQueries: HydrationQuery[],
    optionalQueries: HydrationQuery[],
    removeQueries: {id: string}[],
    hydrationBudget: HydrationBudget,
    hydrationPassStats: HydrationPassStats,
    driftedQueryIDs: Set<string> = new Set(),
  ): Promise<void> {
    return startAsyncSpan(tracer, 'vs.#addAndRemoveQueries', async () => {
      const addQueries = [...requiredQueries, ...optionalQueries];
      assert(
        addQueries.length > 0 || removeQueries.length > 0,
        'Must have queries to add or remove',
      );
      const start = performance.now();

      const stateVersion = this.#pipelines.currentVersion();
      lc = lc.withContext('stateVersion', stateVersion);
      lc.info?.(`hydrating ${addQueries.length} queries`);

      const updater = new CVRQueryDrivenUpdater(
        this.#cvrStore,
        cvr,
        stateVersion,
        this.#pipelines.replicaVersion,
        this.#pipelines,
      );

      const sameHashRehydratedQueryIDs = addQueries
        .filter(
          q => cvr.queries[q.id]?.transformationHash === q.transformationHash,
        )
        .map(q => q.id);
      const trackQueriesWillBumpVersion =
        stateVersion > cvr.version.stateVersion ||
        removeQueries.length > 0 ||
        addQueries.some(
          q => cvr.queries[q.id]?.transformationHash !== q.transformationHash,
        );

      // For already-gotten queries being re-executed without a stateVersion
      // or transformationHash change, trackQueries does not bump configVersion.
      // Force a bump so any row diff produced by received() gets propagated to
      // the client via a poke. Must happen before startPoke so the pokers see
      // the final cookie version.
      if (
        sameHashRehydratedQueryIDs.length > 0 &&
        !trackQueriesWillBumpVersion
      ) {
        const drifted = sameHashRehydratedQueryIDs.filter(id =>
          driftedQueryIDs.has(id),
        ).length;
        const missing = sameHashRehydratedQueryIDs.length - drifted;
        const reason =
          drifted && missing
            ? 'mixed'
            : drifted
              ? 'row-set-signature-drift'
              : 'missing-pipeline';
        this.#sameHashRehydrationVersionBumps.add(1, {reason});
        updater.ensureNewVersion();
      }

      // Note: This kicks off background PG queries for CVR data associated with the
      // executed and removed queries.
      const {queryPatches, newVersion} = updater.trackQueries(
        lc,
        addQueries,
        removeQueries,
      );
      if (hydrationBudget.limitMs !== 0 && optionalQueries.length > 0) {
        // An optional query can still be converted to a removal after
        // trackQueries(), so the poke version must already be final and the
        // query must not have been announced with a 'put' patch that a later
        // 'del' in the same poke would have to retract.
        assert(
          cmpVersions(cvr.version, newVersion) < 0,
          'Optional hydration requires a final poke version before row processing so a removal is actually poked',
        );
      }

      const clients = this.#getClients();
      const pokers = startPoke(lc, clients, newVersion);
      for (const patch of queryPatches) {
        // Bump patches' toVersion to the post-drift-bump version so that
        // pokers don't see them as belonging to a stale cookie.
        await pokers.addPatch(patch);
      }

      // Removing queries is easy. The pipelines are dropped, and the CVR
      // updater handles the updates and pokes.
      for (const q of removeQueries) {
        this.#pipelines.removeQuery(q.id);
        // Remove per-query server metrics when query is deleted
        this.#inspectorDelegate.removeQuery(q.id);
        // Clean up thrashing detection for removed queries
        this.#queryReplacements.delete(q.id);
      }

      let totalProcessTime = 0;
      const timer = this.#timer(lc, 'hydration');
      const pipelines = this.#pipelines;
      const hydrations = this.#hydrations;
      const hydrationTime = this.#hydrationTime;
      const queryCoveringIndex = this.#config.enableQueryCovering
        ? new QueryCoveringIndex(this.#pipelines.queries())
        : undefined;
      let totalHydratedQueries = 0;
      let coveredHydratedQueries = 0;
      let firstCoveredQuery: QueryCoverageShadowHit | undefined;
      const hydratedQueryIDs: string[] = [];
      const budgetEvictedQueryIDs: string[] = [];
      const timedOutQueries: HydrationQuery[] = [];
      const rejectedQueries: HydrationQuery[] = [];
      const circuitBreaker = this.#hydrationCircuitBreaker;
      // oxlint-disable-next-line @typescript-eslint/no-this-alias
      const self = this;

      // yield at the very beginning so that the first time slice
      // is properly processed by the time-slice queue.
      await (this.#pacer
        ? this.#pacer.yieldSlice('hydration')
        : yieldProcess(lc));

      function* hydrateQueries(
        queries: readonly HydrationQuery[],
        optional: boolean,
        slowHydrateThreshold: number,
      ) {
        for (let i = 0; i < queries.length; i++) {
          // The budget is soft: it is only consulted between queries, so a
          // query that starts before the limit always runs to completion.
          if (optional && hydrationBudget.exhausted()) {
            budgetEvictedQueryIDs.push(
              ...queries.slice(i).map(query => query.id),
            );
            return;
          }
          const q = must(queries[i]);
          let queryLC = lc
            .withContext('hash', q.id)
            .withContext('queryHash', q.id)
            .withContext('transformationHash', q.transformationHash);
          if (q.name !== undefined) {
            queryLC = queryLC.withContext('queryName', q.name);
          }
          queryLC.debug?.(`adding pipeline for query`, q.ast);

          // Internal queries are never aborted.
          const breakable = cvr.queries[q.id]?.type !== 'internal';
          if (breakable && circuitBreaker.isOpen(q.transformationHash)) {
            // The breaker was opened by a query earlier in this pass that
            // shares this transformation. The query is aborted without
            // hydrating, so one transformation burns at most one timeout.
            rejectedQueries.push(q);
            self.#recordCircuitBreakerRejection(queryLC, q);
            continue;
          }

          const covered = queryCoveringIndex
            ? self.#findQueryCoverageShadowHit(
                queryCoveringIndex,
                q.id,
                q.transformationHash,
                q.ast,
                q.name,
              )
            : undefined;
          totalHydratedQueries++;
          if (covered) {
            coveredHydratedQueries++;
            firstCoveredQuery ??= covered;
          }
          let timedOut = false;
          for (const change of pipelines.addQuery(
            q.transformationHash,
            q.id,
            q.ast,
            timer.startWithoutYielding(),
            q.name,
            'query-set-sync',
          )) {
            if (
              change === 'yield' &&
              breakable &&
              circuitBreaker.exceeded(timer.totalElapsed())
            ) {
              // Breaking out returns the addQuery generator, which tears down
              // the partially built pipeline. The rows already streamed for
              // the query are unreferenced after #processChanges. The time
              // slice that exposed the timeout still ends with a yield.
              timedOut = true;
              yield change;
              break;
            }
            yield change;
          }
          const elapsed = timer.stop();
          totalProcessTime += elapsed;
          if (timedOut) {
            timedOutQueries.push(q);
            self.#recordHydrationTimeout(queryLC, q, elapsed);
            continue;
          }
          hydratedQueryIDs.push(q.id);
          if (optional) {
            hydrationPassStats.inactiveHydratedQueries++;
          } else {
            hydrationPassStats.activeHydratedQueries++;
          }

          self.#addQueryMaterializationServerMetric(q.id, elapsed);
          self.#inspectorDelegate.addQuery(q.id, q.ast);
          queryCoveringIndex?.add(q.id, {
            transformedAst: q.ast,
            transformationHash: q.transformationHash,
            ...(q.name !== undefined && {queryName: q.name}),
          });

          if (elapsed > slowHydrateThreshold) {
            self.#logSlowHydration(queryLC, q, elapsed);
          }
          manualSpan(tracer, 'vs.addAndConsumeQuery', elapsed, {
            hash: q.id,
            transformationHash: q.transformationHash,
            ...(q.name !== undefined && {name: q.name}),
          });
          hydrations.add(1);
          hydrationTime.recordMs(elapsed);
        }
      }

      function* generateRowChanges(slowHydrateThreshold: number) {
        yield* hydrateQueries(requiredQueries, false, slowHydrateThreshold);
        yield* hydrateQueries(optionalQueries, true, slowHydrateThreshold);
      }
      // #processChanges does batched de-duping of rows. Wrap all pipelines in
      // a single generator in order to maximize de-duping.
      await this.#processChanges(
        lc,
        timer,
        generateRowChanges(this.#slowHydrateThreshold),
        rows => updater.received(lc, rows),
        pokers,
      );

      const abortedQueries = [...timedOutQueries, ...rejectedQueries];
      if (abortedQueries.length > 0) {
        const abortedQueryIDs = abortedQueries.map(({id}) => id);
        for (const patch of await updater.abortExecutedQueries(
          lc,
          abortedQueryIDs,
        )) {
          await pokers.addPatch(patch);
        }
        for (const queryID of abortedQueryIDs) {
          this.#pipelines.removeQuery(queryID);
          this.#inspectorDelegate.removeQuery(queryID);
          this.#queryReplacements.delete(queryID);
        }
        if (timedOutQueries.length > 0) {
          this.#queryEvictions.add(timedOutQueries.length, {
            reason: 'hydration-timeout',
          });
        }
        if (rejectedQueries.length > 0) {
          this.#queryEvictions.add(rejectedQueries.length, {
            reason: 'hydration-circuit-breaker',
          });
        }
        this.#sendHydrationTimeoutErrors(cvr, abortedQueries);
      }

      for (const patch of updater.removeTrackedQueries(budgetEvictedQueryIDs)) {
        await pokers.addPatch(patch);
      }
      for (const queryID of budgetEvictedQueryIDs) {
        this.#pipelines.removeQuery(queryID);
        this.#inspectorDelegate.removeQuery(queryID);
        this.#queryReplacements.delete(queryID);
      }
      this.#recordHydrationBudgetExhaustion(
        lc,
        hydrationBudget,
        hydrationPassStats.activeHydratedQueries,
        hydrationPassStats.inactiveHydratedQueries,
        budgetEvictedQueryIDs,
      );
      this.#logQueryCoverageShadowSummary(
        lc,
        'add',
        totalHydratedQueries,
        coveredHydratedQueries,
        firstCoveredQuery,
      );

      await startAsyncSpan(
        tracer,
        'vs.#syncQueryPipelineSet.deleteUnreferencedRows',
        async () => {
          for (const patch of await updater.deleteUnreferencedRows(lc)) {
            await pokers.addPatch(patch);
          }
        },
      );

      // Commit the changes and update the CVR snapshot.
      this.#cvr = await this.#flushPoked(lc, updater, pokers);
      if (budgetEvictedQueryIDs.length > 0) {
        this.#scheduleExpireEviction(lc, this.#cvr);
      }

      const finalVersion = this.#cvr.version;

      // Before ending the poke, catch up clients that were behind the old CVR.
      await this.#catchupClients(
        lc,
        cvr,
        finalVersion,
        hydratedQueryIDs,
        pokers,
      );

      // Signal clients to commit.
      await startAsyncSpan(tracer, 'vs.#syncQueryPipelineSet.pokeEnd', () =>
        pokers.end(finalVersion),
      );
      // `stateVersion` is the replica version the queries were hydrated at,
      // which is what the CVR was advanced to. See #markVersionServed.
      this.#markVersionServed(stateVersion);

      const wallTime = performance.now() - start;
      lc.info?.(
        `finished processing queries (process: ${totalProcessTime} ms, wall: ${wallTime} ms)`,
      );
    });
  }

  /**
   * @param cvr The CVR to which clients should be caught up to. This does
   *     not necessarily need to be the current CVR.
   * @param current The expected current CVR version. Before performing
   *     catchup, the snapshot read will verify that the CVR has not been
   *     concurrently modified. Note that this only needs to be done for
   *     catchup because it is the only time data from the CVR DB is
   *     "exported" without being gated by a CVR flush (which provides
   *     concurrency protection in all other cases).
   *
   *     If unspecified, the version of the `cvr` is used.
   * @param excludeQueryHashes Exclude patches from rows associated with
   *     the specified queries.
   * @param usePokers If specified, sends pokes on existing PokeHandlers,
   *     in which case the caller is responsible for sending the `pokeEnd`
   *     messages. If unspecified, the pokes will be started and ended
   *     using the version from the supplied `cvr`.
   */
  // Must be called within #lock
  #catchupClients(
    lc: LogContext,
    cvr: CVRSnapshot,
    current?: CVRVersion,
    excludeQueryHashes: string[] = [],
    usePokers?: PokeHandler,
  ) {
    return startAsyncSpan(tracer, 'vs.#catchupClients', async span => {
      current ??= cvr.version;
      const clients = this.#getClients();
      const pokers = usePokers ?? startPoke(lc, clients, cvr.version);
      span.setAttribute('numClients', clients.length);

      const catchupFrom = clients
        .map(c => c.version())
        .reduce((a, b) => (cmpVersions(a, b) < 0 ? a : b), cvr.version);

      // This is an AsyncGenerator which won't execute until awaited.
      const rowPatches = this.#cvrStore.catchupRowPatches(
        lc,
        catchupFrom,
        cvr,
        current,
        excludeQueryHashes,
      );

      // This is a plain async function that kicks off immediately.
      const configPatches = this.#cvrStore.catchupConfigPatches(
        lc,
        catchupFrom,
        cvr,
        current,
      );

      // The configPatches Promise will be awaited, and exceptions propagated,
      // after the rowPatches are processed. However, a catch handler must be
      // installed on the Promise in the meantime in order to avoid Node
      // crashing with an unhandled rejection error.
      configPatches.catch(() => {});

      // await the rowPatches first so that the AsyncGenerator kicks off.
      let rowPatchCount = 0;
      for await (const rows of rowPatches) {
        for (const row of rows) {
          const {schema, table} = row;
          const rowKey = row.rowKey as RowKey;
          const toVersion = versionFromString(row.patchVersion);

          const id: RowID = {schema, table, rowKey};
          let patch: RowPatch;
          if (!row.refCounts) {
            patch = {type: 'row', op: 'del', id, catchup: true};
          } else {
            const row = must(
              this.#pipelines.getRow(table, rowKey),
              `Missing row in ${table} keyed by ${Object.keys(rowKey).join()}`,
            );
            const {contents} = contentsAndVersion(row);
            patch = {type: 'row', op: 'put', id, contents};
          }
          const patchToVersion = {patch, toVersion};
          await pokers.addPatch(patchToVersion);
          rowPatchCount++;
        }
      }
      span.setAttribute('rowPatchCount', rowPatchCount);
      if (rowPatchCount) {
        lc.debug?.(`sent ${rowPatchCount} row patches`);
      }

      // Then await the config patches which were fetched in parallel.
      for (const patch of await configPatches) {
        await pokers.addPatch(patch);
      }

      if (!usePokers) {
        await pokers.end(cvr.version);
        this.#markVersionServed(cvr.version.stateVersion);
      }
    });
  }

  #processChanges(
    lc: LogContext,
    timer: TimeSliceTimer,
    changes: Iterable<RowChange | 'yield'>,
    onBatch: (
      rows: CustomKeyMap<RowID, RowUpdate>,
    ) => Promise<PatchToVersion[]>,
    pokers: PokeHandler,
  ) {
    return startAsyncSpan(tracer, 'vs.#processChanges', async () => {
      const start = performance.now();

      const rows = new CustomKeyMap<RowID, RowUpdate>(rowIDString);
      let total = 0;

      const processBatch = () =>
        startAsyncSpan(tracer, 'processBatch', async () => {
          const wallElapsed = performance.now() - start;
          total += rows.size;
          lc.debug?.(
            `processing ${rows.size} (of ${total}) rows (${wallElapsed} ms)`,
          );
          const patches = await onBatch(rows);

          await startAsyncSpan(
            tracer,
            'processBatch.flushToClient',
            async span => {
              span.setAttribute('patches', patches.length);
              for (const patch of patches) {
                await pokers.addPatch(patch);
              }
            },
          );
          rows.clear();
        });

      await startAsyncSpan(tracer, 'loopingChanges', async span => {
        for (const change of changes) {
          if (change === 'yield') {
            await timer.yieldProcess('yield in processChanges');
            continue;
          }
          const {type, queryID, table, rowKey, row} = change;
          const rowID: RowID = {schema: '', table, rowKey: rowKey as RowKey};

          let parsedRow = rows.get(rowID);
          if (!parsedRow) {
            parsedRow = {refCounts: {}};
            rows.set(rowID, parsedRow);
          }
          parsedRow.refCounts[queryID] ??= 0;

          const updateVersion = (row: Row) => {
            // IVM can output multiple versions of a row as it goes through its
            // intermediate stages. Always update the version and contents;
            // the last version will reflect the final state.
            const {version, contents} = contentsAndVersion(row);
            parsedRow.version = version;
            parsedRow.contents = contents;
          };
          switch (type) {
            case ChangeType.ADD:
              updateVersion(row);
              parsedRow.refCounts[queryID]++;
              break;
            case ChangeType.EDIT:
              updateVersion(row);
              // No update to refCounts.
              break;
            case ChangeType.REMOVE:
              parsedRow.refCounts[queryID]--;
              break;
            default:
              unreachable(type);
          }

          if (rows.size % CURSOR_PAGE_SIZE === 0) {
            await processBatch();
          }
        }
        if (rows.size) {
          await processBatch();
        }
        span.setAttribute('totalRows', total);
      });
    });
  }

  /**
   * Advance to the current snapshot of the replica and apply / send
   * changes.
   *
   * Must be called from within the #lock.
   *
   * Returns 'success' if changes were successfully processed and poked,
   * or a `ResetPipelinesSignal` if advancement aborted (e.g. schema change,
   * timeout) and pipelines need to be reset and rehydrated.
   */
  #advancePipelines(
    lc: LogContext,
    cvr: CVRSnapshot,
  ): Promise<'success' | ResetPipelinesSignal> {
    return startAsyncSpan(tracer, 'vs.#advancePipelines', async span => {
      span.setAttribute('clientGroupID', clientGroupLogID(this.id));
      assert(
        this.#pipelines.initialized(),
        'pipelines must be initialized (advancePipelines',
      );
      const start = performance.now();
      const timer = this.#timer(lc, 'batch');
      let outcome: AdvancementOutcome = {outcome: 'error'};
      let setupTimeMs: number | undefined;
      let rebuildTimeMs = 0;
      let evictedQueries = false;
      this.#pipelineTime.ms = 0;
      try {
        let pokers: ReturnType<typeof startPoke> | undefined;
        let updater: CVRQueryDrivenUpdater | undefined;
        let version: string | undefined;
        let numChanges = 0;
        try {
          const advancement = this.#pipelines.advance(
            timer,
            this.#costBasedAdvance(cvr),
          );
          version = advancement.version;
          numChanges = advancement.numChanges;
          lc = lc.withContext('newVersion', version);

          // Advance poke version if we're advancing beyond the CVR's current stateVersion.
          const targetVersion: CVRVersion =
            cmpVersions(cvr.version, {stateVersion: version}) < 0
              ? {stateVersion: version}
              : cvr.version;

          // Only poke clients that are at the cvr.version. New clients that
          // are behind need to first be caught up when their initConnection
          // message is processed (and #syncQueryPipelines is called).
          pokers = startPoke(lc, this.#getClients(cvr.version), targetVersion);
          lc.debug?.(`applying ${numChanges} to advance to ${version}`);
          setupTimeMs = performance.now() - start;

          // Lazily construct the updater only if row changes actually affect
          // queries in this client group. While copy-on-write makes instantiation
          // cheap, remaining lazy ensures that advancements with zero observable
          // row changes skip CVR flushing (#flushPoked) and priority lock acquisition
          // entirely.
          await this.#processChanges(
            lc,
            await timer.start(),
            this.#timed(advancement.changes),
            rows => {
              updater ??= new CVRQueryDrivenUpdater(
                this.#cvrStore,
                cvr,
                version!,
                this.#pipelines.replicaVersion,
                this.#pipelines,
              );
              return updater.received(lc, rows);
            },
            pokers,
          );

          for (const {estimatedPushMs, pushTimeMs} of advancement.estimates()) {
            if (pushTimeMs > 0) {
              this.#pushEstimateRatio.record(estimatedPushMs / pushTimeMs);
            }
          }

          const abandoned = advancement.abandoned();
          if (abandoned.length > 0) {
            updater ??= new CVRQueryDrivenUpdater(
              this.#cvrStore,
              cvr,
              version,
              this.#pipelines.replicaVersion,
              this.#pipelines,
            );
            // The rebuild is timed separately, per query.
            timer.stop();
            ({rebuildTimeMs, evictedQueries} =
              await this.#rebuildAbandonedQueries(
                lc,
                cvr,
                abandoned,
                updater,
                pokers,
              ));
          }
        } catch (e) {
          setupTimeMs ??= performance.now() - start;
          if (e instanceof ResetPipelinesSignal) {
            await pokers?.cancel();
            // The updater is abandoned with the poke. The row records it has
            // queued describe patches that the clients never received, so they
            // must not reach the next flush.
            this.#cvrStore.discardPending();
            outcome = {outcome: 'reset', reason: e.reason};
            return e;
          }
          throw e;
        }

        assert(pokers && version !== undefined, 'advancement state missing');
        if (updater) {
          // Commit the changes and update the CVR snapshot.
          this.#cvr = await this.#flushPoked(lc, updater, pokers);
          if (evictedQueries) {
            this.#scheduleExpireEviction(lc, this.#cvr);
          }
        }
        const finalVersion = (this.#cvr ?? cvr).version;

        // Signal clients to commit.
        await startAsyncSpan(tracer, 'vs.#advancePipelines.pokeEnd', () =>
          pokers.end(finalVersion),
        );
        // `version`, not `finalVersion`: the pipelines advanced to the replica's
        // `version` and every resulting change has now been poked. `finalVersion`
        // lags it whenever the CVR flush was a no-op. See #markVersionServed.
        this.#markVersionServed(version);

        const wallTime = performance.now() - start;
        const totalProcessTime = timer.totalElapsed() + rebuildTimeMs;
        lc.debug?.(
          `finished processing advancement of ${numChanges} changes ((process: ${totalProcessTime} ms, wall: ${wallTime} ms))`,
        );
        this.#transactionAdvanceTime.recordMs(totalProcessTime);
        outcome = {outcome: 'success'};
        return 'success';
      } finally {
        // Setup is synchronous. The running timer excludes time-slice waits
        // but includes asynchronous I/O such as the CVR flush.
        const setupMs = must(setupTimeMs);
        const processingTimeMs = setupMs + timer.totalElapsed() + rebuildTimeMs;
        this.#batchTimeMs = setupMs + this.#pipelineTime.ms;
        const wallTimeMs = performance.now() - start;
        this.#advancementMetrics.record(
          {
            processingTimeMs,
            setupTimeMs: setupMs,
            wallTimeMs,
          },
          outcome,
        );
      }
    });
  }

  /**
   * What a cost-based advancement needs, or `undefined` if advancements are
   * bounded by the advancement time limit.
   */
  #costBasedAdvance(cvr: CVRSnapshot): CostBasedAdvance | undefined {
    const shouldCutOff = this.#pushCutoff;
    if (shouldCutOff === undefined) {
      return undefined;
    }
    // Hydrating a query again in an advancement needs a new CVR version,
    // which an advancement that is catching up to the CVR does not have. It
    // is bounded by the advancement time limit instead.
    if (this.#pipelines.currentVersion() < cvr.version.stateVersion) {
      return undefined;
    }
    return {shouldCutOff, rebuildMargin: this.#config.syncRebuildMargin ?? 2};
  }

  /**
   * Hydrates the queries whose pipelines an advancement abandoned, at the
   * snapshot it advanced to, within the advancement's CVR update and poke.
   * What the queries contributed to the update before they were abandoned
   * is retracted first.
   *
   * The hydrations are protected as they are in a hydration pass (see
   * {@link #addAndRemoveQueries}). A query that exceeds the query hydration
   * timeout, or whose circuit breaker is open, is removed and errored to its
   * clients. Inactive queries are hydrated last, and those not reached
   * before the hydration budget is spent are evicted.
   *
   * @returns the time spent hydrating, and whether inactive queries were
   *          evicted.
   */
  async #rebuildAbandonedQueries(
    lc: LogContext,
    cvr: CVRSnapshot,
    abandoned: readonly AbandonedQuery[],
    updater: CVRQueryDrivenUpdater,
    pokers: PokeHandler,
  ): Promise<{rebuildTimeMs: number; evictedQueries: boolean}> {
    for (const patch of await updater.retractQueries(
      lc,
      abandoned.map(q => q.queryID),
    )) {
      await pokers.addPatch(patch);
    }
    // The budget is for the hydrations of this advancement, as it is for
    // those of a hydration pass. The retraction is not hydration: evicting
    // queries does not make it any shorter.
    const hydrationBudget = new HydrationBudget(
      this.#config.viewSyncerHydrationBudgetMs ?? 0,
      this.#now,
    );

    const abandonedByID = new Map(abandoned.map(q => [q.queryID, q]));
    const {required, optional} = classifyQueriesForHydration(
      abandoned.map(q => must(cvr.queries[q.queryID])),
    );
    const byRecord = (queries: readonly QueryRecord[]) =>
      queries.map(({id}) => must(abandonedByID.get(id)));

    const timer = this.#timer(lc, 'batch');
    const pipelines = this.#pipelines;
    const circuitBreaker = this.#hydrationCircuitBreaker;
    const budgetEvicted: AbandonedQuery[] = [];
    const timedOut: AbandonedQuery[] = [];
    const rejected: AbandonedQuery[] = [];
    const rebuilt = {active: 0, inactive: 0};
    // oxlint-disable-next-line @typescript-eslint/no-this-alias
    const self = this;
    let total = 0;
    function* rebuild(queries: readonly AbandonedQuery[], inactive: boolean) {
      for (let i = 0; i < queries.length; i++) {
        // The budget is soft: it is only consulted between queries.
        if (inactive && hydrationBudget.exhausted()) {
          budgetEvicted.push(...queries.slice(i));
          return;
        }
        const q = must(queries[i]);
        const hydrationQuery = {
          id: q.queryID,
          ast: q.originalAst,
          transformationHash: q.transformationHash,
          name: q.queryName,
        };
        // Internal queries are never aborted.
        const breakable = cvr.queries[q.queryID]?.type !== 'internal';
        if (breakable && circuitBreaker.isOpen(q.transformationHash)) {
          rejected.push(q);
          self.#recordCircuitBreakerRejection(lc, hydrationQuery);
          continue;
        }
        let aborted = false;
        for (const change of pipelines.addQuery(
          q.transformationHash,
          q.queryID,
          q.originalAst,
          timer.startWithoutYielding(),
          q.queryName,
          'unchanged-query-rehydrate',
        )) {
          if (
            change === 'yield' &&
            breakable &&
            circuitBreaker.exceeded(timer.totalElapsed())
          ) {
            // Breaking out returns the addQuery generator, which tears down
            // the partially built pipeline. The time slice that exposed the
            // timeout still ends with a yield.
            aborted = true;
            yield change;
            break;
          }
          yield change;
        }
        const elapsed = timer.stop();
        total += elapsed;
        if (aborted) {
          timedOut.push(q);
          self.#recordHydrationTimeout(lc, hydrationQuery, elapsed);
          continue;
        }
        if (inactive) {
          rebuilt.inactive++;
        } else {
          rebuilt.active++;
        }
        self.#queryRebuilds.add(1, {reason: q.reason});
        self.#queryRebuildTime.recordMs(elapsed);
        self.#addQueryMaterializationServerMetric(q.queryID, elapsed);
        if (elapsed > self.#slowHydrateThreshold) {
          self.#logSlowHydration(lc, hydrationQuery, elapsed);
        }
      }
    }
    function* rebuildAll() {
      yield* rebuild(byRecord(required), false);
      yield* rebuild(byRecord(optional), true);
    }
    await this.#processChanges(
      lc,
      timer,
      this.#timed(rebuildAll()),
      rows => updater.received(lc, rows),
      pokers,
    );

    const abortedQueries = [...timedOut, ...rejected];
    if (abortedQueries.length > 0) {
      for (const patch of await updater.abortExecutedQueries(
        lc,
        abortedQueries.map(q => q.queryID),
      )) {
        await pokers.addPatch(patch);
      }
      if (timedOut.length > 0) {
        this.#queryEvictions.add(timedOut.length, {
          reason: 'hydration-timeout',
        });
      }
      if (rejected.length > 0) {
        this.#queryEvictions.add(rejected.length, {
          reason: 'hydration-circuit-breaker',
        });
      }
      this.#sendHydrationTimeoutErrors(
        cvr,
        abortedQueries.map(q => ({id: q.queryID, name: q.queryName})),
      );
    }
    const evictedQueryIDs = budgetEvicted.map(q => q.queryID);
    for (const patch of updater.removeTrackedQueries(evictedQueryIDs)) {
      await pokers.addPatch(patch);
    }
    for (const {queryID} of [...abortedQueries, ...budgetEvicted]) {
      // Their pipelines are gone. This is for the driver to forget that they
      // were abandoned.
      this.#pipelines.removeQuery(queryID);
      this.#inspectorDelegate.removeQuery(queryID);
      this.#queryReplacements.delete(queryID);
    }
    this.#recordHydrationBudgetExhaustion(
      lc,
      hydrationBudget,
      rebuilt.active,
      rebuilt.inactive,
      evictedQueryIDs,
    );

    for (const patch of await updater.deleteUnreferencedRows(lc)) {
      await pokers.addPatch(patch);
    }

    this.#logRebuilds(lc, abandoned, {
      hydrated: rebuilt.active + rebuilt.inactive,
      hydrationTimeMs: total,
      timedOut: timedOut.length,
      rejectedByCircuitBreaker: rejected.length,
      evictedForHydrationBudget: budgetEvicted.length,
    });
    return {rebuildTimeMs: total, evictedQueries: evictedQueryIDs.length > 0};
  }

  /**
   * Says in the log that this client group's batches hydrate queries again,
   * which can be every batch. Nothing else is logged at `info` for a batch,
   * so this is at most once a minute, for the batches since the last time,
   * and not before their hydrations add up to a second. Which queries they
   * were is in the query stats, by query shape (see `QueryStats`).
   */
  #logRebuilds(
    lc: LogContext,
    abandoned: readonly AbandonedQuery[],
    batch: {
      hydrated: number;
      hydrationTimeMs: number;
      timedOut: number;
      rejectedByCircuitBreaker: number;
      evictedForHydrationBudget: number;
    },
  ): void {
    const log = this.#rebuildLog;
    log.batches++;
    log.queries += abandoned.length;
    for (const {reason} of abandoned) {
      log[reason]++;
    }
    // A batch that is not read abandons every query for that.
    if (abandoned.some(q => q.reason === 'read')) {
      log.batchesNotRead++;
    }
    log.hydrated += batch.hydrated;
    log.hydrationTimeMs += batch.hydrationTimeMs;
    log.timedOut += batch.timedOut;
    log.rejectedByCircuitBreaker += batch.rejectedByCircuitBreaker;
    log.evictedForHydrationBudget += batch.evictedForHydrationBudget;

    const now = this.#now();
    if (
      log.hydrationTimeMs < REBUILD_LOG_MIN_MS ||
      now - this.#rebuildsLoggedAt < REBUILD_LOG_INTERVAL_MS
    ) {
      return;
    }
    lc.info?.(
      'Client group hydrated queries again in its batches of changes instead of pushing the changes to them',
      {clientGroupID: clientGroupLogID(this.id), ...log},
    );
    this.#rebuildsLoggedAt = now;
    this.#rebuildLog = newRebuildLog();
  }

  /**
   * Adds the time that the pipelines take to produce `values` to the time
   * of the batch being processed (see {@link #batchTimeMs}).
   */
  #timed<T>(values: Iterable<T>): Iterable<T> {
    return this.#pacer ? timeIteration(values, this.#pipelineTime) : values;
  }

  /**
   * A timer for a batch, or for the hydration of new queries, which has
   * priority over batches for the worker's time slices (see
   * `BatchPacer.yieldSlice()`).
   */
  #timer(lc: LogContext, kind: 'hydration' | 'batch'): TimeSliceTimer {
    const pacer = this.#pacer;
    return new TimeSliceTimer(lc, pacer && (() => pacer.yieldSlice(kind)));
  }

  /**
   * Waits as long as the worker's pacer says before the next batch, after
   * one that took `batchTimeMs`. The wait is outside of the
   * lock, so connections and query changes are served as usual, at the
   * pipelines' current snapshot. `version-ready` notifications received in
   * the meantime are coalesced by the subscription, so the next batch covers
   * all of them.
   */
  async #paceBatches(pacer: BatchPacer, batchTimeMs: number): Promise<void> {
    // One slow batch (e.g. one that a garbage collection landed in) should
    // not make the client group wait several times as long as it usually
    // does, so the wait is for what its batches have been taking.
    this.#smoothedBatchTimeMs =
      this.#smoothedBatchTimeMs === undefined
        ? batchTimeMs
        : this.#smoothedBatchTimeMs +
          BATCH_TIME_SMOOTHING * (batchTimeMs - this.#smoothedBatchTimeMs);
    // Client groups whose batches take about as long would otherwise wait
    // about as long, and all start their next batches together.
    const processingMs =
      this.#smoothedBatchTimeMs *
      (1 + BATCH_WAIT_JITTER * (Math.random() * 2 - 1));

    const start = performance.now();
    let waited = false;
    // The pacer's multiplier changes as the load on the worker does, so the
    // wait is taken in steps, and is as long as the pacer last said.
    for (;;) {
      const remaining =
        pacer.waitMs(processingMs) - (performance.now() - start);
      if (remaining <= 0 || !this.#stateChanges.active) {
        break;
      }
      waited = true;
      await new Promise<void>(resolve => {
        const timer = setTimeout(
          resolve,
          Math.min(remaining, BATCH_WAIT_STEP_MS),
        );
        // Ended early by stop().
        this.#endBatchWait = () => {
          clearTimeout(timer);
          resolve();
        };
      });
      this.#endBatchWait = undefined;
    }
    // Only the batches that are held back: a client group that is not made
    // to wait would otherwise report a wait of no time for every batch.
    if (waited) {
      const waitedMs = performance.now() - start;
      this.#batchWaitTime.recordMs(waitedMs);
      this.#logBatchWait(pacer, waitedMs);
    }
  }

  /**
   * Says in the log that this client group is being held back, which the
   * worker's metrics do not tell one client group from another by. A client
   * group that is held back is after every batch, so this is at most once
   * a minute, for the waits since the last time, and not for waits that add
   * up to less than a second.
   */
  #logBatchWait(pacer: BatchPacer, waitedMs: number): void {
    const log = this.#batchWaitLog;
    log.waits++;
    log.waitedMs += waitedMs;
    const now = this.#now();
    if (
      log.waitedMs < BATCH_WAIT_LOG_MIN_MS ||
      now - log.loggedAt < BATCH_WAIT_LOG_INTERVAL_MS
    ) {
      return;
    }
    this.#lc.info?.(
      'Client group is waiting between batches: its sync worker is over its share target',
      {
        clientGroupID: clientGroupLogID(this.id),
        waits: log.waits,
        waitedMs: log.waitedMs,
        lastWaitMs: waitedMs,
        batchTimeMs: this.#smoothedBatchTimeMs,
        waitMultiplier: pacer.multiplier,
      },
    );
    this.#batchWaitLog = {loggedAt: now, waits: 0, waitedMs: 0};
  }

  async inspect(
    selector: ConnectionSelector,
    msg: UnparsedInspectUpMessage,
  ): Promise<void> {
    await this.#runInLockForClient(selector, msg, this.#handleInspect);
  }

  // oxlint-disable-next-line require-await
  #handleInspect = async (
    lc: LogContext,
    clientID: string,
    body: UnparsedInspectUpMessage[1],
    cvr: CVRSnapshot,
  ): Promise<void> => {
    const client = must(this.#clients.get(clientID));
    const connCtx = this.connContextManager.mustGetConnectionContext({
      clientID,
      wsID: client.wsID,
    });
    return handleInspect(
      lc,
      body,
      cvr,
      client,
      this.#inspectorDelegate,
      this.id,
      this.#cvrStore,
      this.#config,
      connCtx,
    );
  };

  async #runBackgroundRetransform(lc: LogContext): Promise<void> {
    const attemptRetransform = async (connCtx: ConnectionContext) => {
      await this.#syncQueryPipelineSet(
        lc,
        must(this.#cvr, 'cvr missing during auth maintenance retransform'),
        'all',
        connCtx,
      );
      this.connContextManager.markBackgroundRetransformSuccess(
        {
          clientID: connCtx.clientID,
          wsID: connCtx.wsID,
        },
        connCtx.revision,
      );
    };

    let backgroundConnCtx =
      this.connContextManager.getBackgroundConnectionContext();
    if (!backgroundConnCtx) {
      // The timer may have fired using an old deadline. If there is no longer a
      // selected validated connection, shared background retransform is simply
      // unschedulable until one exists again.
      lc.debug?.('Skipping background retransform with no selected connection');
      return;
    }

    for (;;) {
      try {
        await attemptRetransform(backgroundConnCtx);
        return;
      } catch (e) {
        // Only an auth failure can be recovered by selecting another connection.
        // In particular, a CVR version mismatch must escape the group lock.
        if (isProtocolError(e) && isAuthErrorBody(e.errorBody)) {
          lc.warn?.(
            'Background retransform auth failed; failing connection and searching for replacement',
            {
              clientID: backgroundConnCtx.clientID,
              message: e.message,
            },
          );
          this.#failMaintenanceConnection(backgroundConnCtx, e);
        } else if (isProtocolError(e) && isTransformFailedError(e)) {
          lc.warn?.(
            'Background retransform failed; deferring auth maintenance',
            {
              clientID: backgroundConnCtx.clientID,
              message: e.message,
            },
          );
          this.connContextManager.deferMaintenance('retransform');
          return;
        } else {
          throw e;
        }
      }

      const replacementConnCtx =
        this.connContextManager.getBackgroundConnectionContext();
      if (!replacementConnCtx) {
        // The selected connection failed and nothing valid replaced it, so
        // there is no credential left that can safely drive shared background
        // reads.
        lc.debug?.(
          'No replacement connection available for background retransform',
        );
        return;
      }

      lc.debug?.(
        'Retrying background retransform with replacement connection',
        {
          clientID: replacementConnCtx.clientID,
          wsID: replacementConnCtx.wsID,
        },
      );
      backgroundConnCtx = replacementConnCtx;
    }
  }

  async #validateConnection(connCtx: ConnectionContext): Promise<boolean> {
    try {
      let validation: ConnectionValidation | undefined = undefined;
      if (this.#customQueryTransformer) {
        const transformer = this.#customQueryTransformer;
        const response = await this.#awaitAPIServer(() =>
          transformer.validate(connCtx),
        );
        if (response.kind === 'TransformFailed') {
          throw new ProtocolErrorWithLevel(response, 'warn');
        }
        validation = response.validation;
      } else {
        validation = {kind: 'client-fallback'};
      }

      if (!this.#currentRegistration(connCtx)) {
        // Replaced by a socket reusing the selector while the request was in
        // flight. That connection validates on its own.
        return false;
      }
      const validated = this.connContextManager.validateConnection(
        connCtx,
        connCtx.revision,
        validation,
      );
      if (validated && this.#cvr?.pinnedUser === null) {
        // Persist the pin now rather than with the next flush, which the
        // rest of this operation may still abandon (e.g. a rejected client
        // message); until then a restart would leave the group unpinned.
        this.#cvr = await this.#flushUpdater(
          this.#lc,
          new CVRUpdater(this.#cvrStore, this.#cvr, this.#cvr.replicaVersion),
        );
      }
      return true;
    } catch (e) {
      if (isProtocolError(e) && isAuthErrorBody(e.errorBody)) {
        this.#lc.warn?.(
          'Connection auth validation failed; invalidating connection',
          {
            clientID: connCtx.clientID,
            wsID: connCtx.wsID,
            revision: connCtx.revision,
            message: e.message,
          },
        );
        if (this.#currentRegistration(connCtx)) {
          this.#failMaintenanceConnection(connCtx, e);
        }
        return false;
      }
      throw e;
    }
  }

  /**
   * The live context registered for `connCtx`'s selector, or `undefined` if
   * that socket is gone or has been replaced by one reusing the selector
   * (which starts over at revision 0, so revisions alone cannot tell).
   */
  #currentRegistration(
    connCtx: ConnectionContext,
  ): ConnectionContext | undefined {
    const current = this.connContextManager.getConnectionContext(connCtx);
    return current?.insertionOrder === connCtx.insertionOrder
      ? current
      : undefined;
  }

  /**
   * Validates the connection's credential as it stands once validation ends.
   * An `updateAuth` handled while a validation is in flight moves the
   * connection to a newer revision, which makes a failure of the older one
   * stale, as is its success; the newer credential is then validated in its
   * place, so the `initConnection` waiting on it is not dropped.
   */
  async #validateCurrentConnection(
    selector: ConnectionSelector,
  ): Promise<ConnectionContext | undefined> {
    let connCtx = this.connContextManager.getConnectionContext(selector);
    while (connCtx) {
      const valid = await this.#validateConnection(connCtx);
      const current = this.#currentRegistration(connCtx);
      if (!current) {
        // Gone, or replaced by a socket reusing the selector, whose own
        // initConnection validates it.
        return undefined;
      }
      if (current.revision === connCtx.revision) {
        return valid ? connCtx : undefined;
      }
      connCtx = current;
    }
    return undefined;
  }

  #failMaintenanceConnection(connCtx: ConnectionContext, error: ProtocolError) {
    const failed = this.connContextManager.failConnection(
      connCtx,
      connCtx.revision,
    );
    if (!failed) {
      return;
    }

    const wrapped = wrapWithProtocolError(error);
    const client = this.#clients.get(connCtx.clientID);
    if (client?.wsID === connCtx.wsID) {
      client.fail(wrapped);
    }
  }

  stop(): Promise<void> {
    this.#lc.info?.('stopping view syncer');
    this.connContextManager.setSharedRetransformReady(false);
    this.#initialized.reject(shutdownBeforeInitializationError());
    this.#stateChanges.cancel();
    this.#endBatchWait?.();
    return this.#stopped.promise;
  }

  async #cleanup(err?: unknown) {
    this.#shuttingDown = true;
    this.connContextManager.setSharedRetransformReady(false);
    this.#stopTTLClockInterval();
    this.#stopExpireTimer();
    this.#stopAuthMaintenanceTimer();
    this.#stopShutdownTimer();
    // The InspectorDelegate shares this transformer and may still use it
    // after cleanup; a destroyed transformer is safe to use (it just stops
    // caching and never restarts its cleanup interval).
    this.#customQueryTransformer?.destroy();

    for (const client of this.#clients.values()) {
      if (err) {
        client.fail(err);
      } else {
        client.close(`closed clientGroupID=${clientGroupLogID(this.id)}`);
      }
    }

    // Wait for existing lock logic to complete before
    // cleaning up the pipelines and closing db connections.
    await this.#lock.withLock(() => {});
    this.#pipelines.destroy();
  }

  /**
   * Test helper: Manually mark initialization as complete.
   * This should only be used in tests that don't call initConnection().
   */
  markInitialized() {
    this.#initialized.resolve('initialized');
  }
}

// Update CVR after every 10000 rows.
const CURSOR_PAGE_SIZE = 10000;

// A global Lock acts as a queue to run a single IVM time slice per iteration
// of the node event loop, thus bounding I/O delay to the duration of a single
// time slice.
//
// Refresher:
// https://nodejs.org/en/learn/asynchronous-work/event-loop-timers-and-nexttick#phases-overview
//
// Note that recursive use of setImmediate() (i.e. calling setImmediate() from
// within a setImmediate() callback), results in enqueuing the latter
// callback in the *next* event loop iteration, as documented in:
// https://nodejs.org/api/timers.html#setimmediatecallback-args
//
// This effectively achieves the desired one-per-event-loop-iteration behavior.
const timeSliceQueue = new Lock();

function yieldProcess(_lc: LogContext) {
  return timeSliceQueue.withLock(() => new Promise(setImmediate));
}

function contentsAndVersion(row: Row) {
  const {[ZERO_VERSION_COLUMN_NAME]: version, ...contents} = row;
  if (typeof version !== 'string' || version.length === 0) {
    // log-leak-ignore -- _0_version is Zero's own column, not customer data
    throw new Error(`Invalid _0_version: ${String(version)}`);
  }
  return {contents, version};
}

const NEW_CVR_VERSION = {stateVersion: '00'};

function checkClientAndCVRVersions(
  client: NullableCVRVersion,
  cvr: CVRVersion,
) {
  if (
    cmpVersions(cvr, NEW_CVR_VERSION) === 0 &&
    cmpVersions(client, NEW_CVR_VERSION) > 0
  ) {
    // CVR is empty but client is not.
    throw new ClientNotFoundError('Client not found');
  }

  if (cmpVersions(client, cvr) > 0) {
    // Client is ahead of a non-empty CVR.
    throw new ProtocolError({
      kind: ErrorKind.InvalidConnectionRequestBaseCookie,
      message: `CVR is at version ${versionString(cvr)}`,
      origin: ErrorOrigin.ZeroCache,
    });
  }
}

/**
 * Returns the client schema of a CVR that is used after the view-syncer has
 * been initialized.
 *
 * `initConnection` only signals initialization once the schema is in the CVR,
 * so a CVR without one was reloaded (after an error cleared the cached
 * snapshot) from a store that no longer has what this view-syncer wrote, e.g.
 * because the CVR's row was removed or the CVR db was restored to an earlier
 * state. The clients' state cannot be reconciled with such a CVR, so they are
 * told to start over, as they are when the CVR has been purged.
 *
 * `#runInLockWithCVR` rejects such a CVR when it reloads it, so this is not
 * expected to throw.
 */
function requireClientSchema(cvr: CVRSnapshot): ClientSchema {
  if (cvr.clientSchema === null) {
    throw clientSchemaMissingError(cvr);
  }
  return cvr.clientSchema;
}

function clientSchemaMissingError(cvr: CVRSnapshot): ClientNotFoundError {
  return new ClientNotFoundError(
    `CVR@${versionString(cvr.version)} has no client schema after initialization`,
  );
}

function isTransformFailedError(error: ProtocolError): boolean {
  return (
    error.errorBody.kind === ErrorKind.TransformFailed &&
    !isAuthErrorBody(error.errorBody)
  );
}

/**
 * Whether a query's TTL has elapsed. A query must be expired for all clients
 * in order to be considered expired.
 *
 * Exported for testing.
 */
export function expired(
  ttlClock: TTLClock,
  q: InternalQueryRecord | ClientQueryRecord | CustomQueryRecord,
): boolean {
  if (q.type === 'internal') {
    return false;
  }

  // Note: a query with no client state at all (e.g. every client that desired
  // it sent a `clear`) is expired. It has no owner and therefore no TTL, so
  // returning false here would leak the query and its pipeline forever.
  for (const clientState of Object.values(q.clientState)) {
    const {ttl, inactivatedAt} = clientState;
    if (inactivatedAt === undefined) {
      return false;
    }

    const clampedTTL = clampTTL(ttl);
    if (
      ttlClockAsNumber(inactivatedAt) + clampedTTL >
      ttlClockAsNumber(ttlClock)
    ) {
      return false;
    }
  }
  return true;
}

function hasExpiredQueries(cvr: CVRSnapshot): boolean {
  const {ttlClock} = cvr;
  for (const q of Object.values(cvr.queries)) {
    if (expired(ttlClock, q)) {
      return true;
    }
  }
  return false;
}

/**
 * Iterates over `values`, adding the time spent producing them to
 * `total.ms`. The time that the consumer takes between values, including
 * any that it spends awaiting, is not counted.
 */
function* timeIteration<T>(
  values: Iterable<T>,
  total: {ms: number},
): Iterable<T> {
  const iterator = values[Symbol.iterator]();
  try {
    for (;;) {
      const start = performance.now();
      const result = iterator.next();
      total.ms += performance.now() - start;
      if (result.done) {
        return;
      }
      yield result.value;
    }
  } finally {
    iterator.return?.();
  }
}

/** How often a client group that is waiting between batches asks again. */
const BATCH_WAIT_STEP_MS = 250;

/** See `ViewSyncerService.#logBatchWait()`. */
const BATCH_WAIT_LOG_INTERVAL_MS = 60_000;
const BATCH_WAIT_LOG_MIN_MS = 1000;

/** The weight of the latest batch in a client group's smoothed batch time. */
const BATCH_TIME_SMOOTHING = 0.3;

/** How far, as a fraction, a client group's wait is varied at random. */
const BATCH_WAIT_JITTER = 0.3;

export class TimeSliceTimer {
  #total = 0;
  #start = 0;
  #lc: LogContext;
  readonly #yieldSlice: (() => Promise<void>) | undefined;

  /**
   * @param yieldSlice How the timer yields the process, if not by taking
   *        turns with the rest of the worker's work (see `yieldProcess()`).
   */
  constructor(lc: LogContext, yieldSlice?: () => Promise<void>) {
    this.#lc = lc;
    this.#yieldSlice = yieldSlice;
  }

  async start() {
    // yield at the very beginning so that the first time slice
    // is properly processed by the time-slice queue.
    await (this.#yieldSlice ? this.#yieldSlice() : yieldProcess(this.#lc));
    return this.startWithoutYielding();
  }

  startWithoutYielding() {
    this.#total = 0;
    this.#startLap();
    return this;
  }

  async yieldProcess(_msgForTesting?: string) {
    this.#stopLap();
    await (this.#yieldSlice ? this.#yieldSlice() : yieldProcess(this.#lc));
    this.#startLap();
  }

  #startLap() {
    assert(this.#start === 0, 'already running');
    this.#start = performance.now();
  }

  elapsedLap() {
    assert(this.#start !== 0, 'not running');
    return performance.now() - this.#start;
  }

  #stopLap() {
    assert(this.#start !== 0, 'not running');
    this.#total += performance.now() - this.#start;
    this.#start = 0;
  }

  /** @returns the total elapsed time */
  stop(): number {
    this.#stopLap();
    return this.#total;
  }

  /**
   * @returns the elapsed time. This can be called while the Timer is running
   *          or after it has been stopped.
   */
  totalElapsed(): number {
    return this.#start === 0
      ? this.#total
      : this.#total + performance.now() - this.#start;
  }
}
