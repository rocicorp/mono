import {availableParallelism, totalmem} from 'node:os';
import type {LogContext} from '@rocicorp/logger';
import {nanoid} from 'nanoid';
import {assert, assertNotUndefined} from '../../../shared/src/asserts.ts';
import {getHostIp} from './network.ts';
import type {ZeroConfig} from './zero-config.ts';

/** {@link ZeroConfig} with defaults set per option documentation. */
export type NormalizedZeroConfig = ZeroConfig & {
  taskID: string;
  changeStreamer: {
    port: number;
    address: string;
  };
  change: {
    db: string;
  };
  cvr: {
    db: string;
  };
  litestream: {
    port: number;
    multipartConcurrency: number;
  };
  numSyncWorkers: number;
};

export type LitestreamConfig = NormalizedZeroConfig['litestream'];

export function isDevelopmentMode(): boolean {
  return process.env.NODE_ENV === 'development';
}

function isRunningInECS(): boolean {
  // https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ecs-environment-variables.html
  return process.env.ECS_CONTAINER_METADATA_URI_V4 !== undefined;
}

const DEFAULT_ECS_KEEPALIVE_TIMEOUT_MS = 20_000;

const MAX_DEFAULT_MULTIPART_CONCURRENCY = 48;

const TLS_URI_PATTERN = /^(https|wss):/i;

/**
 * Litestream buffers each multipart part in memory, in a process that shares
 * the container's memory limit. Keep the default concurrency's parts within a
 * quarter of that limit, which, for 16 MiB parts, allows the maximum in 3 GiB
 * and 16 parts in 1 GiB.
 */
function defaultMultipartConcurrency(multipartSize: number): number {
  // 0 means no known limit. A limit can also exceed the host's memory.
  const limit = process.constrainedMemory() || Infinity;
  const memory = Math.min(limit, totalmem());
  return Math.max(
    1, // streams downloads without buffering parts
    Math.min(
      MAX_DEFAULT_MULTIPART_CONCURRENCY,
      Math.floor(memory / 4 / multipartSize),
    ),
  );
}

/**
 * Whether this process tree runs the change-streamer, as opposed to connecting
 * to one that another task runs.
 */
export function runsChangeStreamer(config: ZeroConfig): boolean {
  const {mode, uri} = config.changeStreamer;
  return mode === 'dedicated' && uri === undefined;
}

export function assertNormalized(
  config: ZeroConfig,
): asserts config is NormalizedZeroConfig {
  assert(config.taskID, 'missing --task-id');
  assert(config.changeStreamer.port, 'missing --change-streamer-port');
  assert(config.changeStreamer.address, 'missing --change-streamer-address');
  const {pgReplicationSlotPerReplica} = config.upstream;
  const {
    sqliteChangeLogRetentionMs,
    sqliteChangeLogReadBatchRows,
    sqliteChangeLogPurgeBatchRows,
    sqliteChangeLogBarrierTimeoutMs,
  } = config.changeStreamer;
  if (pgReplicationSlotPerReplica) {
    assert(
      // Only require backupUsingV5 if a backupURL is set (e.g. replication-manager).
      config.litestream.backupUsingV5 || !config.litestream.backupURL,
      '--upstream-pg-replication-slot-per-replica requires a litestream v5 backup',
    );
  }
  const {tlsCert, tlsKey, tlsCa, uri} = config.changeStreamer;
  assert(
    !tlsCert === !tlsKey,
    '--change-streamer-tls-cert and --change-streamer-tls-key must be set together',
  );
  assert(
    !tlsCa || !uri || TLS_URI_PATTERN.test(uri),
    '--change-streamer-tls-ca is set, but --change-streamer-uri is not an ' +
      'https:// or wss:// URI, so the connection would not use TLS',
  );
  const {cloudEvent} = config;
  assert(
    !(cloudEvent.sink && cloudEvent.sinkEnv),
    '--cloud-event-sink and --cloud-event-sink-env must not both be set',
  );
  assert(
    !(cloudEvent.extensionOverrides && cloudEvent.extensionOverridesEnv),
    '--cloud-event-extension-overrides and ' +
      '--cloud-event-extension-overrides-env must not both be set',
  );
  for (const [flag, value] of [
    ['retention-ms', sqliteChangeLogRetentionMs],
    ['read-batch-rows', sqliteChangeLogReadBatchRows],
    ['purge-batch-rows', sqliteChangeLogPurgeBatchRows],
    ['barrier-timeout-ms', sqliteChangeLogBarrierTimeoutMs],
  ] as const) {
    assert(
      Number.isSafeInteger(value) && value > 0,
      `--change-streamer-sqlite-change-log-${flag} must be a positive integer`,
    );
  }
  assert(config.litestream.port, 'missing --litestream-port');
  assertNotUndefined(
    config.litestream.multipartConcurrency,
    'missing --litestream-multipart-concurrency',
  );
  assert(
    !config.litestream.backupUsingV5 || config.litestream.restoreUsingV5,
    '--litestream-backup-using-v5 requires --litestream-restore-using-v5',
  );
  assert(
    !config.litestream.backupURL ||
      config.litestream.executableV5 ||
      !(config.litestream.restoreUsingV5 || config.litestream.backupUsingV5),
    '--litestream-restore-using-v5 and --litestream-backup-using-v5 ' +
      'require --litestream-executable-v5 to be specified' +
      (config.upstream.pgHighAvailabilityReplication
        ? '. Both are implied by ZERO_UPSTREAM_PG_HIGH_AVAILABILITY_REPLICATION, ' +
          'which is on by default. Set ZERO_LITESTREAM_EXECUTABLE_V5 (included ' +
          'in the rocicorp/zero Docker image), or set ' +
          'ZERO_UPSTREAM_PG_HIGH_AVAILABILITY_REPLICATION=false to opt out.'
        : ''),
  );
  assert(config.change.db, 'missing --change-db');
  assert(config.cvr.db, 'missing --cvr-db');
  assertNotUndefined(config.numSyncWorkers, 'missing --num-sync-workers');

  if (!isDevelopmentMode()) {
    assert(
      config.adminPassword,
      'missing --admin-password: required in production mode',
    );
  }
}

/**
 * Normalizes the parsed `config` by setting defaults from the environment
 * or from other options as documented. When defaults are applied, the
 * corresponding `env` variable is updated so that the settings are propagated
 * to spawned child workers. Child workers can then call
 * {@link assertNormalized} to verify that the expected defaults have been set.
 */
export function normalizeZeroConfig(
  lc: LogContext,
  config: ZeroConfig,
  env: NodeJS.ProcessEnv,
  defaultTaskID?: string,
): NormalizedZeroConfig {
  if (!config.taskID) {
    const taskID = defaultTaskID ?? nanoid();
    config.taskID = taskID;
    env['ZERO_TASK_ID'] = taskID;
  }
  if (!config.changeStreamer.port) {
    const port = config.port + 1;
    config.changeStreamer.port = port;
    env['ZERO_CHANGE_STREAMER_PORT'] = String(port);
  }
  if (!config.litestream.port) {
    const port = config.port + 2;
    config.litestream.port = port;
    env['ZERO_LITESTREAM_PORT'] = String(port);
  }
  if (config.numSyncWorkers === undefined) {
    // Reserve 1 core for the replicator. The change-streamer is not CPU heavy.
    const numSyncers = Math.max(1, availableParallelism() - 1);
    config.numSyncWorkers = numSyncers;
    env['ZERO_NUM_SYNC_WORKERS'] = String(numSyncers);
  }
  if (config.litestream.multipartConcurrency === undefined) {
    const concurrency = defaultMultipartConcurrency(
      config.litestream.multipartSize,
    );
    config.litestream.multipartConcurrency = concurrency;
    env['ZERO_LITESTREAM_MULTIPART_CONCURRENCY'] = String(concurrency);
  }

  const hostIP = getHostIp(
    lc,
    config.changeStreamer.discoveryInterfacePreferences,
  );
  if (!config.changeStreamer.address) {
    const {port} = config.changeStreamer;
    const address = `${hostIP}:${port}`;
    config.changeStreamer.address = address;
    env['ZERO_CHANGE_STREAMER_ADDRESS'] = address;
  }

  if (!config.change.db) {
    config.change.db = config.upstream.db;
    env['ZERO_CHANGE_DB'] = config.upstream.db;
  }

  if (!config.cvr.db) {
    config.cvr.db = config.upstream.db;
    env['ZERO_CVR_DB'] = config.upstream.db;
  }

  if (!config.keepaliveTimeoutMs && isRunningInECS()) {
    config.keepaliveTimeoutMs = DEFAULT_ECS_KEEPALIVE_TIMEOUT_MS;
    env['ZERO_KEEPALIVE_TIMEOUT_MS'] = String(DEFAULT_ECS_KEEPALIVE_TIMEOUT_MS);
  }

  if (config.upstream.pgHighAvailabilityReplication) {
    config.upstream.pgReplicationSlotPerReplica = true;
    env['ZERO_UPSTREAM_PG_REPLICATION_SLOT_PER_REPLICA'] = 'true';

    config.litestream.restoreUsingV5 = true;
    config.litestream.backupUsingV5 = true;
    env['ZERO_LITESTREAM_RESTORE_USING_V5'] = 'true';
    env['ZERO_LITESTREAM_BACKUP_USING_V5'] = 'true';

    assert(
      config.changeStreamer.mode !== 'discover',
      'Change streamer "discover" mode is deprecated and not supported with ' +
        'ZERO_UPSTREAM_PG_HIGH_AVAILABILITY_REPLICATION, which is on by default. ' +
        'Set ZERO_CHANGE_STREAMER_URI on view-syncers instead, or set ' +
        'ZERO_UPSTREAM_PG_HIGH_AVAILABILITY_REPLICATION=false to keep using ' +
        '"discover" mode until it is removed.',
    );
  }

  lc.info?.(`runtime env: taskID=${config.taskID}, hostIP=${hostIP}`);

  return {
    ...config,
    taskID: config.taskID,

    changeStreamer: {
      ...config.changeStreamer,
      port: config.changeStreamer.port,
      address: config.changeStreamer.address,
    },

    litestream: {
      ...config.litestream,
      port: config.litestream.port,
      multipartConcurrency: config.litestream.multipartConcurrency,
    },

    change: {
      ...config.change,
      db: config.change.db,
    },

    cvr: {
      ...config.cvr,
      db: config.cvr.db,
    },

    numSyncWorkers: config.numSyncWorkers,
  };
}
