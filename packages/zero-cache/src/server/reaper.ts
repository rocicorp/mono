import {consoleLogSink, LogContext} from '@rocicorp/logger';
import {must} from '../../../shared/src/must.ts';
import {getNormalizedZeroConfig} from '../config/zero-config.ts';
import {startDbHealthProbes} from '../observability/db-health.ts';
import {initEventSink} from '../observability/events.ts';
import {exitAfter, runUntilKilled} from '../services/life-cycle.ts';
import {ActiveUsersGauge} from '../services/view-syncer/active-users-gauge.ts';
import {CVRPurger} from '../services/view-syncer/cvr-purger.ts';
import {initViewSyncerSchema} from '../services/view-syncer/schema/init.ts';
import {connectPgClient} from '../types/pg.ts';
import {
  parentWorker,
  singleProcessMode,
  type Worker,
} from '../types/processes.ts';
import {installProfileHandler} from '../types/profiler.ts';
import {getShardID} from '../types/shards.ts';
import {startAnonymousTelemetry} from './anonymous-otel-start.ts';
import {createLogContext} from './logging.ts';
import {startOtelAuto} from './otel-start.ts';

const MS_PER_HOUR = 1000 * 60 * 60;

// Default LogContext, overridden in runWorker
let lc = new LogContext('info', {}, consoleLogSink);

export default async function runWorker(
  parent: Worker,
  env: NodeJS.ProcessEnv,
  ...argv: string[]
): Promise<void> {
  installProfileHandler(parent, 'reaper');
  const config = getNormalizedZeroConfig({env, argv});

  startOtelAuto(createLogContext(config, 'reaper', 0, false), 'reaper', 0);
  lc = createLogContext(config, 'reaper');
  initEventSink(lc, config);
  startDbHealthProbes(lc, config.dbHealth.probeIntervalMs);
  startAnonymousTelemetry(lc, config);

  const {cvr} = config;
  const shard = getShardID(config);
  // The CVR health probe runs here rather than in each syncer: one reaper runs
  // per zero-cache, and a probe keeps its pool from going idle, so probing in
  // every syncer would hold a CVR connection open per syncer. The second
  // connection lets a probe run while a purge batch holds the first; it closes
  // again once idle.
  const cvrDB = await connectPgClient(lc, cvr.db, `sync-cvr-purger`, {
    max: 2,
    role: 'cvr',
    healthProbe: true,
  });
  await initViewSyncerSchema(lc, cvrDB, shard);
  parent.send(['ready', {ready: true}]);

  return runUntilKilled(
    lc,
    parent,
    new CVRPurger(lc, cvrDB, shard, {
      inactivityThresholdMs:
        cvr.garbageCollectionInactivityThresholdHours * MS_PER_HOUR,
      initialBatchSize: cvr.garbageCollectionInitialBatchSize,
      initialIntervalMs: cvr.garbageCollectionInitialIntervalSeconds * 1000,
    }),
    // Periodically computes and exports active users gauge to anonymous telemetry
    new ActiveUsersGauge(lc, cvrDB, shard, {
      // Default 10minutes refresh; can be made configurable later if needed
      updateIntervalMs: 10 * 60 * 1000,
    }),
  );
}

// fork()
if (!singleProcessMode()) {
  void exitAfter(
    () => lc,
    () => runWorker(must(parentWorker), process.env, ...process.argv.slice(2)),
  );
}
