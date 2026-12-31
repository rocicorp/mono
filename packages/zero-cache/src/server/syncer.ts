import {randomUUID} from 'node:crypto';
import {tmpdir} from 'node:os';
import path from 'node:path';
import {pid} from 'node:process';
import {getHeapStatistics} from 'node:v8';
import {consoleLogSink, LogContext} from '@rocicorp/logger';
import {assert} from '../../../shared/src/asserts.ts';
import {must} from '../../../shared/src/must.ts';
import {randInt} from '../../../shared/src/rand.ts';
import {promiseVoid} from '../../../shared/src/resolved-promises.ts';
import * as v from '../../../shared/src/valita.ts';
import {DatabaseStorage} from '../../../zqlite/src/database-storage.ts';
import type {ValidateLegacyJWT} from '../auth/auth.ts';
import {tokenConfigOptions, verifyToken} from '../auth/jwt.ts';
import type {NormalizedZeroConfig} from '../config/normalize.ts';
import {getNormalizedZeroConfig} from '../config/zero-config.ts';
import {CustomQueryTransformer} from '../custom-queries/transform-query.ts';
import {registerSQLiteCorruptionDiagnosticTarget} from '../db/sqlite-corruption.ts';
import {warmupConnections} from '../db/warmup.ts';
import {startDbHealthProbes} from '../observability/db-health.ts';
import {initEventSink} from '../observability/events.ts';
import {getOrCreateGauge} from '../observability/metrics.ts';
import {exitAfter, runUntilKilled} from '../services/life-cycle.ts';
import {MutagenService} from '../services/mutagen/mutagen.ts';
import {PusherService} from '../services/mutagen/pusher.ts';
import type {ReplicaState} from '../services/replicator/replicator.ts';
import {BatchPacer} from '../services/view-syncer/batch-pacer.ts';
import {
  type ConnectionContextManager,
  ConnectionContextManagerImpl,
} from '../services/view-syncer/connection-context-manager.ts';
import {DeferredWritesBudget} from '../services/view-syncer/deferred-writes-budget.ts';
import type {DrainCoordinator} from '../services/view-syncer/drain-coordinator.ts';
import {PipelineDonors} from '../services/view-syncer/pipeline-donors.ts';
import {PipelineDriver} from '../services/view-syncer/pipeline-driver.ts';
import {QueryStats} from '../services/view-syncer/query-stats.ts';
import {SnapshotRowCache} from '../services/view-syncer/snapshot-row-cache.ts';
import {Snapshotter} from '../services/view-syncer/snapshotter.ts';
import {ViewSyncerService} from '../services/view-syncer/view-syncer.ts';
import {clientGroupLogID} from '../types/client-group-log-id.ts';
import {ProtocolErrorWithLevel} from '../types/error-with-level.ts';
import {connectPgClient} from '../types/pg.ts';
import {
  parentWorker,
  singleProcessMode,
  type Worker,
} from '../types/processes.ts';
import {installProfileHandler} from '../types/profiler.ts';
import {getShardID} from '../types/shards.ts';
import type {Subscription} from '../types/subscription.ts';
import {replicaFileModeSchema, replicaFileName} from '../workers/replicator.ts';
import {Syncer} from '../workers/syncer.ts';
import {startAnonymousTelemetry} from './anonymous-otel-start.ts';
import {InspectorDelegate} from './inspector-delegate.ts';
import {createLogContext} from './logging.ts';
import {startOtelAuto} from './otel-start.ts';
import {isPriorityOpRunning, runPriorityOp} from './priority-op.ts';

function randomID() {
  return randInt(1, Number.MAX_SAFE_INTEGER).toString(36);
}

function getCustomQueryConfig(
  config: Pick<NormalizedZeroConfig, 'query' | 'getQueries'>,
) {
  const queryConfig = config.query?.url ? config.query : config.getQueries;

  if (!queryConfig?.url) {
    return undefined;
  }

  return {
    url: queryConfig.url,
    apiKey: queryConfig.apiKey,
    allowedClientHeaders: queryConfig.allowedClientHeaders,
    allowedRequestHeaders: queryConfig.allowedRequestHeaders,
    forwardCookies: queryConfig.forwardCookies ?? false,
  };
}

// Default LogContext, overridden in runWorker
let lc = new LogContext('info', {}, consoleLogSink);

export default async function runWorker(
  parent: Worker,
  env: NodeJS.ProcessEnv,
  ...args: string[]
): Promise<void> {
  assert(args.length >= 2, `expected [fileMode, workerIndex, ...flags]`);
  const fileMode = v.parse(args[0], replicaFileModeSchema);
  const workerIndex = Number(args[1]);
  installProfileHandler(parent, `syncer-${workerIndex}`, workerIndex);
  const config = getNormalizedZeroConfig({env, argv: args.slice(2)});

  startOtelAuto(
    createLogContext(config, 'syncer', workerIndex, false),
    'syncer',
    workerIndex,
  );
  lc = createLogContext(config, 'syncer', workerIndex);
  initEventSink(lc, config);
  startDbHealthProbes(lc, config.dbHealth.probeIntervalMs);

  const {cvr, upstream, enableCrudMutations} = config;

  const replicaFile = replicaFileName(config.replica.file, fileMode);
  registerSQLiteCorruptionDiagnosticTarget(
    {
      debugName: 'syncer replica',
      dbPath: replicaFile,
    },
    config.sqliteCorruptionChecks,
  );
  lc.debug?.(`running view-syncer on ${replicaFile}`);

  const cvrDB = await connectPgClient(
    lc,
    cvr.db,
    `sync-worker-${pid}-cvr`,
    {
      max: must(cvr.maxConnsPerWorker, 'cvr.maxConnsPerWorker must be set'),
      // Probed by the reaper (see reaper.ts).
      role: 'cvr',
    },
    // Every number in the CVR is a JavaScript number, but JSONB returns a large
    // one as digits, which would otherwise be parsed as a bigint.
    {plainJSON: true},
  );

  const upstreamDB =
    enableCrudMutations && upstream.type === 'pg'
      ? await connectPgClient(lc, upstream.db, `sync-worker-${pid}-upstream`, {
          max: must(
            upstream.maxConnsPerWorker,
            'upstream.maxConnsPerWorker must be set',
          ),
          role: 'upstream-mutations',
          // One probe per zero-cache: a probe keeps its pool from going idle,
          // so probing in every syncer would hold an upstream connection open
          // per syncer. (Without CRUD mutations there is no pool to probe.)
          healthProbe: workerIndex === 0,
        })
      : undefined;

  const dbWarmup = Promise.allSettled([
    warmupConnections(lc, cvrDB, 'cvr'),
    upstreamDB ? warmupConnections(lc, upstreamDB, 'upstream') : promiseVoid,
  ]);

  const tmpDir = config.storageDBTmpDir ?? tmpdir();
  const operatorStorage = DatabaseStorage.create(
    lc,
    path.join(tmpDir, `sync-worker-${randomUUID()}`),
    {
      maxMemoryBytes: Math.floor(
        getHeapStatistics().heap_size_limit *
          config.operatorStorageHeapProportion,
      ),
    },
  );
  getOrCreateGauge('sync', 'ivm.operator-storage-memory-bytes', {
    description:
      'Estimated bytes of IVM operator state that the client groups of a ' +
      'sync worker keep in memory rather than in SQLite',
    unit: 'By',
  }).addCallback(o => o.observe(operatorStorage.memoryBytes));
  const writeAuthzStorage = DatabaseStorage.create(
    lc,
    path.join(tmpDir, `mutagen-${randomUUID()}`),
  );

  const shard = getShardID(config);
  const customQueryConfig = getCustomQueryConfig(config);
  const pushConfig =
    config.push.url === undefined && config.mutate.url === undefined
      ? undefined
      : {
          ...config.push,
          ...config.mutate,
          url: must(
            config.push.url ?? config.mutate.url,
            'No push or mutate URL configured',
          ),
        };

  /** @deprecated used in JWT validation */
  let validateLegacyJWT: ValidateLegacyJWT | undefined = undefined;

  const tokenOptions = tokenConfigOptions(config.auth ?? {});
  if (tokenOptions.length === 1) {
    validateLegacyJWT = async (token, {userID}) => {
      if (!userID) {
        throw new ProtocolErrorWithLevel(
          {
            kind: 'Unauthorized',
            message: 'UserID is required for JWT validation.',
            origin: 'zeroCache',
          },
          'warn',
        );
      }

      const decoded = await verifyToken(config.auth, token, {
        subject: userID,
        ...(config.auth?.issuer && {issuer: config.auth.issuer}),
        ...(config.auth?.audience && {
          audience: config.auth.audience,
        }),
      });
      return {
        type: 'jwt',
        raw: token,
        decoded,
      };
    };
  }

  // Shared by all of the view-syncers on this worker so that the row reads
  // performed when advancing their pipelines are done once per worker rather
  // than once per client group.
  const snapshotRowCache =
    config.snapshotRowCacheSize > 0
      ? new SnapshotRowCache(config.snapshotRowCacheSize)
      : undefined;

  // Shared by all of the view-syncers on this worker, which each hold their
  // own copy of the changes they are advancing through.
  const deferredWritesBudget = config.deferIvmWrites
    ? DeferredWritesBudget.forHeapProportion(
        config.deferIvmWritesHeapProportion,
      )
    : undefined;
  if (deferredWritesBudget) {
    lc.info?.(
      `Deferred IVM writes may hold up to ${deferredWritesBudget.maxRows} ` +
        `rows (~${(deferredWritesBudget.maxBytes / 1024 ** 2).toFixed(2)} MB) ` +
        `across client groups`,
    );
    getOrCreateGauge(
      'sync',
      'ivm.deferred-writes-reserved-rows',
      'Rows reserved by the client groups of a sync worker to hold IVM ' +
        'changes in memory (deferIvmWrites)',
    ).addCallback(o => o.observe(deferredWritesBudget.reservedRows));
    getOrCreateGauge('sync', 'ivm.deferred-writes-held-bytes', {
      description:
        'Estimated bytes of the IVM changes that the client groups of a sync ' +
        'worker hold in memory (deferIvmWrites)',
      unit: 'By',
    }).addCallback(o => o.observe(deferredWritesBudget.heldBytes));
  }

  // Shared by all of the view-syncers on this worker, whose batches of
  // changes together are held to a share of the worker's time.
  const batchPacer = config.costBasedSyncEnabled
    ? new BatchPacer({
        shareTarget: config.syncUpdateShareTarget,
        maxIntervalMs: config.syncMaxBatchIntervalMs,
        lc,
      })
    : undefined;
  if (batchPacer) {
    getOrCreateGauge('sync', 'worker-busy-share', {
      description:
        'Share of its time that a sync worker was busy over the last few ' +
        'seconds, which the pacing of its client groups holds to a target',
      unit: '1',
    }).addCallback(o => o.observe(batchPacer.share));
    getOrCreateGauge('sync', 'batch-wait-multiplier', {
      description:
        'How many times the processing time of a batch of changes the ' +
        'client groups of a sync worker wait before their next batch',
      unit: '1',
    }).addCallback(o => o.observe(batchPacer.multiplier));
  }

  // Shared by all of the view-syncers on this worker, because pipelines can only
  // be taken from other client groups in the same process.
  const donors =
    config.hydrationClone === 'off'
      ? undefined
      : new PipelineDonors({lc, copy: config.hydrationClone === 'on'});

  // Shared by all of the view-syncers on this worker, so that the work done
  // for each query shape is logged once per worker per interval.
  const queryStats =
    config.log.queryStatsIntervalSeconds > 0 ? new QueryStats() : undefined;
  const stopQueryStats = queryStats?.start(
    lc
      .withContext('taskID', config.taskID)
      .withContext('component', 'view-syncer'),
    config.log.queryStatsIntervalSeconds * 1000,
  );

  const viewSyncerFactory = (
    id: string,
    sub: Subscription<ReplicaState>,
    drainCoordinator: DrainCoordinator,
  ) => {
    const logger = lc
      .withContext('taskID', config.taskID)
      .withContext('component', 'view-syncer')
      .withContext('appID', shard.appID)
      .withContext('shardNum', shard.shardNum)
      .withContext('clientGroupID', clientGroupLogID(id))
      .withContext('instance', randomID());

    const customQueryTransformer =
      customQueryConfig && new CustomQueryTransformer(logger, shard);
    const connContextManager = new ConnectionContextManagerImpl(
      logger,
      config.auth.revalidateIntervalSeconds,
      config.auth.retransformIntervalSeconds,
      customQueryConfig,
      pushConfig,
      validateLegacyJWT,
      undefined,
      config.auth.requireServerUserID,
    );

    lc.debug?.(
      `creating view syncer. Query Planner Enabled: ${config.enableQueryPlanner}`,
    );

    const inspectorDelegate = new InspectorDelegate(customQueryTransformer);

    const priorityOpRunningYieldThresholdMs = Math.max(
      config.yieldThresholdMs / 4,
      2,
    );
    const normalYieldThresholdMs = Math.max(config.yieldThresholdMs, 2);

    return new ViewSyncerService(
      config,
      logger,
      shard,
      config.taskID,
      id,
      cvrDB,
      new PipelineDriver(
        logger,
        config.log,
        new Snapshotter(
          logger,
          replicaFile,
          shard,
          undefined,
          snapshotRowCache,
        ),
        shard,
        operatorStorage.createClientGroupStorage(id),
        id,
        inspectorDelegate,
        () =>
          isPriorityOpRunning()
            ? priorityOpRunningYieldThresholdMs
            : normalYieldThresholdMs,
        config.enableQueryPlanner,
        config,
        deferredWritesBudget,
        queryStats,
        donors,
      ),
      sub,
      drainCoordinator,
      config.log.slowHydrateThreshold,
      inspectorDelegate,
      connContextManager,
      customQueryTransformer,
      runPriorityOp,
      undefined,
      undefined,
      undefined,
      undefined,
      batchPacer,
    );
  };

  const mutagenFactory = upstreamDB
    ? (id: string) =>
        new MutagenService(
          lc
            .withContext('component', 'mutagen')
            .withContext('clientGroupID', clientGroupLogID(id)),
          shard,
          id,
          upstreamDB,
          config,
          writeAuthzStorage,
        )
    : undefined;

  const pusherFactory =
    pushConfig === undefined
      ? undefined
      : (id: string, connContextManager: ConnectionContextManager) =>
          new PusherService(
            config,
            lc.withContext('clientGroupID', clientGroupLogID(id)),
            id,
            connContextManager,
          );

  const syncer = new Syncer(
    lc,
    config,
    viewSyncerFactory,
    mutagenFactory,
    pusherFactory,
    parent,
    validateLegacyJWT,
  );

  startAnonymousTelemetry(lc, config);

  void dbWarmup.then(() => parent.send(['ready', {ready: true}]));

  try {
    return await runUntilKilled(lc, parent, syncer);
  } finally {
    // Logs the work done since the last interval.
    stopQueryStats?.();
  }
}

// fork()
if (!singleProcessMode()) {
  void exitAfter(
    () => lc,
    () => runWorker(must(parentWorker), process.env, ...process.argv.slice(2)),
  );
}
