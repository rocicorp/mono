import {mkdtemp, rm} from 'node:fs/promises';
import {platform, tmpdir} from 'node:os';
import {join} from 'node:path';
import {Writable, type Readable} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import type {LogContext} from '@rocicorp/logger';
import {assert} from '../../../../../shared/src/asserts.ts';
import type {JSONObject} from '../../../../../shared/src/bigint-json.ts';
import {must} from '../../../../../shared/src/must.ts';
import {equals} from '../../../../../shared/src/set-utils.ts';
import type {DownloadStatus} from '../../../../../zero-events/src/status.ts';
import {Database} from '../../../../../zqlite/src/db.ts';
import {
  createLiteIndex,
  createLiteIndexStatement,
  createLiteTableStatement,
} from '../../../db/create.ts';
import {listIndexes, listTables} from '../../../db/lite-tables.ts';
import * as Mode from '../../../db/mode-enum.ts';
import {
  BinaryCopyParser,
  hasBinaryDecoder,
  makeBinaryDecoder,
  makeTextCastDecoder,
} from '../../../db/pg-copy-binary.ts';
import {TsvParser} from '../../../db/pg-copy.ts';
import {
  isArrayColumn,
  mapPostgresToLite,
  mapPostgresToLiteIndex,
} from '../../../db/pg-to-lite.ts';
import {getTypeParsers} from '../../../db/pg-type-parser.ts';
import * as PostgresTypeClass from '../../../db/postgres-type-class-enum.ts';
import {runTx} from '../../../db/run-transaction.ts';
import type {IndexSpec, PublishedTableSpec} from '../../../db/specs.ts';
import {importSnapshot, TransactionPool} from '../../../db/transaction-pool.ts';
import {
  getOrCreateCounter,
  getOrCreateHistogram,
} from '../../../observability/metrics.ts';
import {
  isUnusableKeyValue,
  JSON_STRINGIFIED,
  liteValue,
  type LiteValueType,
} from '../../../types/lite.ts';
import {liteTableName} from '../../../types/names.ts';
import {hasPostgresPatch} from '../../../types/pg-patch.ts';
import {FLOAT4, FLOAT4_ARRAY} from '../../../types/pg-types.ts';
import {PG_15} from '../../../types/pg-versions.ts';
import {
  connectPgClient,
  UPSTREAM_SESSION_SETTINGS,
  type PostgresDB,
  type PostgresTransaction,
  type PostgresValueType,
} from '../../../types/pg.ts';
import {CpuProfiler} from '../../../types/profiler.ts';
import type {ShardConfig} from '../../../types/shards.ts';
import {ALLOWED_APP_ID_CHARACTERS} from '../../../types/shards.ts';
import {id} from '../../../types/sql.ts';
import {
  IndexingProgress,
  ReplicationStatusPublisher,
} from '../../replicator/replication-status.ts';
import {ColumnMetadataStore} from '../../replicator/schema/column-metadata.ts';
import {initReplicationState} from '../../replicator/schema/replication-state.ts';
import type {InitCleanup} from '../common/init-cleanup.ts';
import {endSession} from './logical-replication/stream.ts';
import {toStateVersionString} from './lsn.ts';
import {createReplicaAndSlot} from './replication-slots.ts';
import {ensureShardSchema} from './schema/init.ts';
import {getPublicationInfo, warnForSkippedIndexes} from './schema/published.ts';
import {InitialSync} from './schema/replica-stage-enum.ts';
import {
  dropShard,
  getInternalShardConfig,
  getReplicaState,
  initInitialSyncReplica,
  validatePublications,
  type ReplicaState,
} from './schema/shard.ts';

export type InitialSyncOptions = {
  tableCopyWorkers: number;
  profileCopy?: boolean | undefined;
  textCopy?: boolean | undefined;
  replicationSlotFailover?: boolean | undefined;
  installPartialIndexTriggers?: boolean | undefined;
  /**
   * When set, run initial sync in "shadow" mode for verification: skip all
   * upstream mutations (no replication slot, no addReplica, no dropShard, no
   * slot drop on failure), suppress status events, and optionally sample
   * rows from each table via TABLESAMPLE BERNOULLI + LIMIT. The caller is
   * responsible for providing (and discarding) a throwaway SQLite `tx`.
   */
  shadow?:
    | {
        /** 0 < rate <= 1. When 1, no TABLESAMPLE clause is added. */
        sampleRate: number;
        /**
         * LIMIT N cap appended after TABLESAMPLE. Required: shadow sync is
         * for verification only, so every run must commit to a row budget.
         */
        maxRowsPerTable: number;
      }
    | undefined;
};

export type ReplicaOptions = {
  epoch: string;
  backupV5: boolean;
  /**
   * Whether the replica's slot is acked only after transactions are stored in
   * the PG change log (see `pgChangeLog` in `ReplicaState`). Defaults to
   * false, i.e. unknown.
   */
  pgChangeLog: boolean;
};

/** Server context to store with the initial sync metadata for debugging. */
export type ServerContext = JSONObject;

/**
 * @returns The {@link ReplicaState} of the initialized replica, or `undefined`
 *          for a shadow sync.
 */
export async function initialSync(
  lc: LogContext,
  shard: ShardConfig,
  tx: Database,
  upstreamURI: string,
  syncOptions: InitialSyncOptions,
  context: ServerContext,
  {epoch, backupV5, pgChangeLog}: ReplicaOptions = {
    epoch: '0',
    backupV5: true,
    pgChangeLog: false,
  },
  cleanup?: InitCleanup,
): Promise<ReplicaState | undefined> {
  if (!ALLOWED_APP_ID_CHARACTERS.test(shard.appID)) {
    throw new Error(
      'The App ID may only consist of lower-case letters, numbers, and the underscore character',
    );
  }
  const {
    tableCopyWorkers,
    profileCopy,
    textCopy = false,
    replicationSlotFailover = false,
    installPartialIndexTriggers = true,
    shadow,
  } = syncOptions;
  const syncMode: InitialSyncMode = shadow ? 'shadow' : 'initial';
  const copyFormat: CopyFormat = textCopy ? 'text' : 'binary';
  const start = performance.now();
  // Without Zero's postgres.js patch, a connection can hang after a COPY on
  // any Node version (see hasPostgresPatch()), so the copy connections are not
  // waited on, as in 1.10.
  const pgPatched = hasPostgresPatch();
  let sql: PostgresDB | undefined;
  const replicaID = Date.now().toString();
  let slotName: string | undefined; // undefined === shadow
  let slotSession: Readable | undefined; // undefined === shadow
  const statusPublisher = ReplicationStatusPublisher.forRunningTransaction(
    tx,
    shadow ? async () => {} : undefined,
  ).publish(lc, 'Initializing');
  try {
    const copyProfiler = profileCopy ? await CpuProfiler.connect() : null;
    sql = await connectPgClient(lc, upstreamURI, 'initial-sync', {
      connection: UPSTREAM_SESSION_SETTINGS,
      role: 'upstream-replication',
    });
    await checkUpstreamConfig(sql);

    // In shadow mode we assume the shard is already initialized and just
    // read back the existing publications. `ensurePublishedTables` would
    // otherwise run DDL and potentially call `dropShard`, which must never
    // happen during a shadow run.
    const {publications} = shadow
      ? await getInternalShardConfig(sql, shard)
      : await ensurePublishedTables(
          lc,
          sql,
          shard,
          installPartialIndexTriggers,
        );
    lc.info?.(`Upstream is setup with publications [${publications}]`);

    const {database, host} = sql.options;
    lc.info?.(
      shadow
        ? `acquiring exported snapshot on ${database}@${host} (shadow mode)`
        : `opening replication session to ${database}@${host}`,
    );

    // Captures the necessary information from the consistent snapshot
    // created for the new replication slot (or a suitable equivalent
    // for shadow sync).
    async function captureSnapshot(snapshot: string) {
      // Run up to MAX_WORKERS to copy of tables at the replication slot's snapshot.
      // Retrieve the published schema at the consistent_point.
      const published = await runTx(
        must(sql),
        async tx => {
          await tx.unsafe(/* sql*/ `SET TRANSACTION SNAPSHOT '${snapshot}'`);
          return getPublicationInfo(tx, publications);
        },
        {mode: Mode.READONLY},
      );
      warnForSkippedIndexes(lc, published);
      // Note: If this throws, initial-sync is aborted.
      validatePublications(lc, published);

      // Now that tables have been validated, kick off the copiers.
      const {tables, indexes} = published;
      const numTables = tables.length;
      // A hung connection also blocks the next COPY sent on it. On Windows,
      // where the unpatched hang was seen most often, give each table its own
      // connection so that no COPY runs after another one, as in 1.10.
      const workerPerTable = !pgPatched && platform() === 'win32';
      if (workerPerTable && tableCopyWorkers < numTables) {
        lc.warn?.(
          `Increasing the number of copy workers from ${tableCopyWorkers} to ` +
            `${numTables} to work around a postgres.js connection bug ` +
            `(https://github.com/porsager/postgres/issues/499)`,
        );
      }
      const numWorkers = workerPerTable
        ? numTables
        : Math.min(tableCopyWorkers, numTables);

      const copyPool = await connectPgClient(
        lc,
        upstreamURI,
        'initial-sync-copy-worker',
        {
          role: 'upstream-replication',
          max: numWorkers,
          ['max_lifetime']: 120 * 60, // set a long (2h) limit for COPY streaming
          connection: UPSTREAM_SESSION_SETTINGS,
        },
      );
      const copiers = await startTableCopyWorkers(
        lc,
        copyPool,
        snapshot,
        numWorkers,
        numTables,
      );
      return {
        published,
        tables,
        indexes,
        numTables,
        copyPool,
        copiers,
      };
    }

    let lsn: string;
    let snapshotResult: Awaited<ReturnType<typeof captureSnapshot>>;

    if (shadow) {
      const exported = await acquireExportedSnapshotForShadowSync(
        lc,
        upstreamURI,
        captureSnapshot,
      );
      lsn = exported.lsn;
      snapshotResult = exported.result;
    } else {
      const replication = await createReplicaAndSlot(
        lc,
        sql,
        'initial-sync-replication-session',
        shard,
        epoch,
        replicaID,
        replicationSlotFailover,
        {
          // When backing up with litestream v5, a unique backup path is
          // required since the LTX format does not tolerate multiple writers
          // (and there are no v3 "generations" to workaround it).
          backupPath: backupV5 ? replicaID : null,
          backupV5,
          pgChangeLog,
        },
        captureSnapshot,
        InitialSync,
      );
      lsn = replication.slot.consistent_point;
      slotName = replication.slot.slot_name;
      snapshotResult = replication.capturedSnapshot;
      slotSession = replication.initialSession;
      // The slot is held active by the session until it is taken over by the
      // PostgresChangeSource. Release it if initialization fails after the
      // initial sync (failures of the initial sync itself are handled below).
      const session = slotSession;
      cleanup?.onFailure(`replication slot ${slotName}`, () =>
        session.destroy(),
      );
    }

    const {published, tables, indexes, numTables, copyPool, copiers} =
      snapshotResult;

    const initialVersion = toStateVersionString(lsn);
    initReplicationState(tx, publications, initialVersion, context);
    let succeeded = false;
    try {
      createLiteTables(tx, tables, initialVersion);
      const sampleRate = shadow?.sampleRate;
      const maxRowsPerTable = shadow?.maxRowsPerTable;
      const downloads = await Promise.all(
        tables.map(spec =>
          copiers.processReadTask((db, lc) =>
            getInitialDownloadState(lc, db, spec, shadow !== undefined),
          ),
        ),
      );
      statusPublisher.publish(
        lc,
        'Initializing',
        `Copying ${numTables} upstream tables at version ${initialVersion}`,
        5000,
        () => ({downloadStatus: downloads.map(({status}) => status)}),
      );

      void copyProfiler?.start();
      const copyStart = performance.now();
      const copyResults = await Promise.all(
        downloads.map(table =>
          copiers.processReadTask((db, lc) =>
            copy(
              lc,
              table,
              copyPool,
              db,
              tx,
              textCopy,
              syncMode,
              sampleRate,
              maxRowsPerTable,
            ),
          ),
        ),
      );
      const copyElapsed = performance.now() - copyStart;
      void copyProfiler?.stopAndDispose(lc, 'initial-copy');
      copiers.setDone();
      if (pgPatched) {
        // Release the upstream connections before indexing.
        await copiers.done();
        await copyPool.end();
      }

      const copySummary = initialSyncCopySummary(copyResults, copyElapsed);

      statusPublisher.publish(
        lc,
        'Indexing',
        `Creating ${indexes.length} indexes`,
        5000,
      );
      // Excludes the time spent reporting progress.
      const index = await createLiteIndices(lc, tx, indexes, statusPublisher);
      lc.info?.(`Created indexes (${index.toFixed(3)} ms)`);

      if (slotName && replicaID) {
        await initInitialSyncReplica(sql, shard, replicaID, published, context);
      } else {
        assert(shadow, 'expected to be in shadow sync if there is no slotName');
        const rowsByTable = new Map<string, number>();
        for (let i = 0; i < downloads.length; i++) {
          rowsByTable.set(downloads[i].status.table, copyResults[i].rows);
        }
        verifyShadowReplica(lc, tx, published, rowsByTable);
      }

      const elapsed = performance.now() - start;
      const copyOtherMs = Math.max(0, elapsed - copySummary.flushMs - index);
      recordInitialSyncRunMetrics(
        {
          durationMs: elapsed,
          rows: copySummary.rows,
          copyBytes: copySummary.copyBytes,
          copyMs: copySummary.copyMs,
          copyOtherMs,
          flushMs: copySummary.flushMs,
          indexMs: index,
        },
        {
          result: 'success',
          syncMode,
          copyFormat,
        },
      );
      lc.info?.(
        `Synced ${copySummary.rows.toLocaleString()} rows of ${numTables} tables in ${publications} up to ${lsn} ` +
          `(flush: ${copySummary.flushMs.toFixed(3)}, index: ${index.toFixed(3)}, total: ${elapsed.toFixed(3)} ms)`,
        {
          syncMode,
          copyFormat,
          publications,
          lsn,
          ...copySummary,
          indexes: indexes.length,
          indexMs: index,
          copyOtherMs,
          totalMs: elapsed,
        },
      );

      const replicaState =
        slotName && replicaID
          ? must(
              await getReplicaState(sql, shard, replicaID),
              `Missing replica with id ${replicaID}`,
            )
          : undefined; // shadow sync only
      succeeded = true;
      return replicaState;
    } finally {
      if (succeeded && !pgPatched) {
        // Close the pool without waiting, as an unpatched connection may hang
        // after a COPY. All meaningful errors are handled at the
        // processReadTask() call site.
        void copyPool.end().catch(e => lc.warn?.(`Error closing copyPool`, e));
      } else {
        // A no-op if the pool was already ended. Otherwise, initial sync
        // failed and copy workers may still be blocked on COPY streams that
        // were abandoned by their consumers, so their connections are
        // forcibly closed after a timeout. All meaningful errors are handled
        // at the processReadTask() call site.
        await copyPool
          .end({timeout: 5})
          .catch(e => lc.warn?.(`Error closing copyPool`, e));
      }
    }
  } catch (e) {
    recordInitialSyncRunMetrics(
      {durationMs: performance.now() - start},
      {
        result: 'error',
        syncMode,
        copyFormat,
      },
    );
    if (slotName && sql) {
      // If initial-sync did not succeed, make a best effort to drop the
      // orphaned replication slot to avoid running out of slots in
      // pathological cases that result in repeated failures.
      lc.warn?.(`dropping replication slot ${slotName}`, e);
      // release any initial replication session so the slot can be dropped
      await endSession(slotSession);
      await sql`
        SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
          WHERE slot_name = ${slotName};
      `.catch(e => lc.warn?.(`Unable to drop replication slot ${slotName}`, e));
    }
    throw await statusPublisher.publishAndThrowError(lc, 'Initializing', e);
  } finally {
    statusPublisher.stop();
    if (sql) {
      await sql.end();
    }
  }
}

export type ShadowSyncOptions = {
  sampleRate: number;
  maxRowsPerTable: number;
  /**
   * Parent directory for the throwaway SQLite replica. Defaults to the OS
   * tmpdir. Primarily for tests that need to isolate the scratch directory.
   */
  parentDir?: string | undefined;
};

/**
 * Exercises the initial-sync code path against a sample of rows from every
 * published table, writing into a throwaway SQLite database that is deleted
 * when the run ends. Produces zero upstream mutations: no replication slot,
 * no `addReplica`, no `dropShard`, no status events.
 *
 * Intended to be invoked periodically so that if a customer ever needs a
 * full reset, we have recent confidence that `initialSync` still works.
 * The shard must already be initialized upstream.
 */
export async function shadowInitialSync(
  lc: LogContext,
  shard: ShardConfig,
  upstreamURI: string,
  shadow: ShadowSyncOptions,
  context: ServerContext,
  syncOptions?: Pick<InitialSyncOptions, 'textCopy'>,
): Promise<void> {
  const dir = await mkdtemp(
    join(shadow.parentDir ?? tmpdir(), 'zero-shadow-sync-'),
  );
  const dbPath = join(dir, 'shadow-replica.db');
  const db = new Database(lc, dbPath);
  try {
    await initialSync(
      lc,
      shard,
      db,
      upstreamURI,
      {
        // Shadow sync copies small samples, so one worker is plenty —
        // no reason to burn additional upstream connections.
        tableCopyWorkers: 1,
        textCopy: syncOptions?.textCopy,
        shadow,
      },
      context,
    );
  } finally {
    try {
      db.close();
    } catch (e) {
      lc.warn?.(`Error closing shadow replica db`, e);
    }
    await rm(dir, {recursive: true, force: true}).catch(e =>
      lc.warn?.(`Error cleaning up shadow replica dir ${dir}`, e),
    );
  }
}

async function checkUpstreamConfig(sql: PostgresDB) {
  const {walLevel, version} = (
    await sql<{walLevel: string; version: number}[]>`
      SELECT current_setting('wal_level') as "walLevel", 
             current_setting('server_version_num') as "version";
  `
  )[0];

  if (walLevel !== 'logical') {
    throw new Error(
      `Postgres must be configured with "wal_level = logical" (currently: "${walLevel})`,
    );
  }
  if (version < PG_15) {
    throw new Error(
      `Must be running Postgres 15 or higher (currently: "${version}")`,
    );
  }
}

async function ensurePublishedTables(
  lc: LogContext,
  sql: PostgresDB,
  shard: ShardConfig,
  installPartialIndexTriggers: boolean,
  validate = true,
): Promise<{publications: string[]}> {
  const {database, host} = sql.options;
  lc.info?.(`Ensuring upstream PUBLICATION on ${database}@${host}`);

  // Technically, ensureShardSchema() is already called by
  // initializePostgresChangeSource, so the call here is redundant
  // but harmless. On the contrary, it makes initial sync more
  // self-contained (for test setup), and also plays a role in
  // recovering from corruption (below) after the shard is dropped.
  await ensureShardSchema(lc, sql, shard, installPartialIndexTriggers);
  const {publications} = await getInternalShardConfig(sql, shard);

  if (validate) {
    let valid = false;
    const nonInternalPublications = publications.filter(
      p => !p.startsWith('_'),
    );
    const exists = await sql`
      SELECT pubname FROM pg_publication WHERE pubname IN ${sql(publications)}
      `.values();
    if (exists.length !== publications.length) {
      lc.warn?.(
        `some configured publications [${publications}] are missing: ` +
          `[${exists.flat()}]. resyncing`,
      );
    } else if (
      !equals(new Set(shard.publications), new Set(nonInternalPublications))
    ) {
      lc.warn?.(
        `requested publications [${shard.publications}] differ from previous` +
          `publications [${nonInternalPublications}]. resyncing`,
      );
    } else {
      valid = true;
    }
    if (!valid) {
      await sql.unsafe(dropShard(shard.appID, shard.shardNum));
      return ensurePublishedTables(
        lc,
        sql,
        shard,
        installPartialIndexTriggers,
        false,
      );
    }
  }
  return {publications};
}

async function startTableCopyWorkers(
  lc: LogContext,
  db: PostgresDB,
  snapshot: string,
  numWorkers: number,
  numTables: number,
): Promise<TransactionPool> {
  const {init, imported} = importSnapshot(snapshot);
  const tableCopiers = new TransactionPool(lc, {
    mode: Mode.READONLY,
    init,
    initialWorkers: numWorkers,
  });
  tableCopiers.run(db);

  // Wait for all workers to run the importSnapshot() init task before
  // proceeding (to allow the snapshot to be released).
  for (let i = 0; i < numWorkers; i++) {
    await imported.dequeue();
  }

  lc.info?.(`Started ${numWorkers} workers to copy ${numTables} tables`);

  if (!hasPostgresPatch() && parseInt(process.versions.node) < 22) {
    lc.warn?.(
      `\n\n\n` +
        `Without Zero's patch, postgres.js can leave a Postgres connection unresponsive\n` +
        `after a COPY (https://github.com/porsager/postgres/issues/499). This can happen\n` +
        `on any Node version, but was seen more often before Node 22. If initial sync hangs,\n` +
        `use the rocicorp/zero Docker image, which includes the patch. Upgrading to Node v22+,\n` +
        `which zero-cache requires, makes the hang less likely but does not prevent it.` +
        `\n\n\n`,
    );
  }
  return tableCopiers;
}

/**
 * Shadow-mode alternative to `createReplicationSlot`: opens a dedicated
 * READ ONLY REPEATABLE READ transaction on a normal connection, exports the
 * snapshot and captures the current WAL LSN. Note that the LSN and snapshot
 * are not guaranteed to be consistent but it this is fine for shadow sync
 * where the LSN is not actually relied on for anything.
 */
async function acquireExportedSnapshotForShadowSync<T>(
  lc: LogContext,
  upstreamURI: string,
  captureSnapshot: (snapshot: string) => Promise<T>,
): Promise<{
  lsn: string;
  result: T;
}> {
  const holder = await connectPgClient(
    lc,
    upstreamURI,
    'shadow-initial-sync-snapshot',
    {max: 1, role: 'upstream-replication'},
  );
  return holder.begin(Mode.READONLY, async tx => {
    const [{lsn, snapshot}] = await tx<{snapshot: string; lsn: string}[]>`
        SELECT pg_export_snapshot() AS snapshot,
               pg_current_wal_lsn()::text AS lsn`;
    const result = await captureSnapshot(snapshot);
    return {lsn, result};
  });
}

function createLiteTables(
  tx: Database,
  tables: PublishedTableSpec[],
  initialVersion: string,
) {
  // TODO: Figure out how to reuse the ChangeProcessor here to avoid
  //       duplicating the ColumnMetadata logic.
  const columnMetadata = must(ColumnMetadataStore.getInstance(tx));
  for (const t of tables) {
    tx.exec(createLiteTableStatement(mapPostgresToLite(t, initialVersion)));
    const tableName = liteTableName(t);
    for (const [colName, colSpec] of Object.entries(t.columns)) {
      columnMetadata.insert(tableName, colName, colSpec);
    }
  }
}

/**
 * Creates the `indices`, publishing progress before each one.
 *
 * @returns The milliseconds spent creating the indexes, excluding the time
 *          spent publishing progress.
 *
 * Exported for testing.
 */
export async function createLiteIndices(
  lc: LogContext,
  tx: Database,
  indices: IndexSpec[],
  statusPublisher: ReplicationStatusPublisher,
): Promise<number> {
  let totalMs = 0;
  const progress = new IndexingProgress(indices.length);
  for (const [i, index] of indices.entries()) {
    const liteIndex = mapPostgresToLiteIndex(index);
    const stmt = createLiteIndexStatement(liteIndex);
    const n = `${i + 1}/${indices.length}`;
    lc.info?.(`Creating index ${n}: ${stmt}`);
    progress.start(liteIndex);
    // Index creation blocks the event loop, so wait for the status event
    // to be sent before starting.
    await statusPublisher.publishAndFlush(
      lc,
      'Indexing',
      `Creating index ${n} on ${liteIndex.tableName}`,
      5000,
      progress.state,
    );
    // Exclude the time spent waiting for the event from the index's timing.
    progress.restartTimer();
    createLiteIndex(lc, tx, liteIndex);
    const elapsed = progress.finish();
    totalMs += elapsed;
    lc.info?.(`Created index ${n} (${elapsed.toFixed(3)} ms): ${stmt}`);
  }
  statusPublisher.publish(
    lc,
    'Indexing',
    `Created ${indices.length} indexes`,
    0,
    progress.state,
  );
  return totalMs;
}

/**
 * Runs structural assertions over a just-synced replica and throws if any
 * fail. Only called in shadow mode — a successful return means the replica
 * is schema-complete, row-count consistent, and its column metadata is in
 * sync with its lite schema.
 *
 * Note: this intentionally does NOT verify ZQL-queryability. Tables that
 * `computeZqlSpecs` drops (no PK / no all-NOT-NULL unique index, unsupported
 * column types, etc.) are silently skipped in production too — there's
 * nothing shadow-specific about them, so failing here would diverge from
 * prod over an upstream-schema condition prod accepts.
 *
 * Exported for testing.
 */
export function verifyShadowReplica(
  lc: LogContext,
  db: Database,
  published: {tables: PublishedTableSpec[]; indexes: IndexSpec[]},
  rowsByTable: ReadonlyMap<string, number>,
): void {
  const issues: string[] = [];
  let columnsChecked = 0;
  let rowsChecked = 0;

  // 1. Schema completeness: every published table exists in the replica
  //    with at least the expected column set.
  const liteTables = listTables(db);
  const liteTableByName = new Map(liteTables.map(t => [t.name, t]));
  for (const pt of published.tables) {
    const name = liteTableName(pt);
    const lite = liteTableByName.get(name);
    if (!lite) {
      issues.push(`missing table in replica: ${name}`);
      continue;
    }
    for (const col of Object.keys(pt.columns)) {
      columnsChecked++;
      if (!(col in lite.columns)) {
        issues.push(`column missing in replica table ${name}: ${col}`);
      }
    }
  }

  //    Every published index exists in the replica.
  const liteIndexNames = new Set(listIndexes(db).map(i => i.name));
  for (const ix of published.indexes) {
    const mapped = mapPostgresToLiteIndex(ix);
    if (!liteIndexNames.has(mapped.name)) {
      issues.push(
        `missing index in replica: ${mapped.name} on ${mapped.tableName}`,
      );
    }
  }

  // 2. Row counts: SQLite COUNT(*) matches the in-memory copy counter.
  for (const [table, expected] of rowsByTable) {
    try {
      const [row] = db
        .prepare(`SELECT COUNT(*) as count FROM "${table}"`)
        .all<{count: number}>();
      if (row.count !== expected) {
        issues.push(
          `row count mismatch for table ${table}: ` +
            `copy counter reported ${expected}, replica has ${row.count}`,
        );
      } else {
        rowsChecked += row.count;
      }
    } catch (e) {
      issues.push(`could not count rows in table ${table}: ${String(e)}`);
    }
  }

  // 3. Column metadata: every published column has a _zero.column_metadata row.
  const meta = must(ColumnMetadataStore.getInstance(db));
  for (const pt of published.tables) {
    const name = liteTableName(pt);
    const rows = meta.getTable(name);
    for (const col of Object.keys(pt.columns)) {
      if (!rows.has(col)) {
        issues.push(`missing column_metadata row for ${name}.${col}`);
      }
    }
  }

  if (issues.length) {
    throw new Error(
      `Shadow replica verification failed (${issues.length} issue(s)):\n` +
        issues.map(i => `  - ${i}`).join('\n'),
    );
  }

  lc.info?.(
    `Shadow replica verification passed: ` +
      `${published.tables.length} tables, ` +
      `${published.indexes.length} indexes, ` +
      `${columnsChecked} columns, ` +
      `${rowsChecked.toLocaleString()} rows`,
  );
}

/**
 * The row filter of the table's publications, as a parenthesized boolean
 * expression, or `null` if the table is published without a filter.
 */

function publicationRowFilter(table: PublishedTableSpec): string | null {
  const rowFilters = Object.values(table.publications).map(
    ({rowFilter}) => rowFilter,
  );
  // PostgreSQL publishes the union of all publications. An unfiltered
  // publication therefore makes every row eligible, regardless of filters on
  // any other publication containing the table.
  if (rowFilters.some(filter => filter === null)) {
    return null;
  }
  const filters = rowFilters.filter((filter): filter is string => !!filter);
  return filters.length === 0 ? null : `(${filters.join(' OR ')})`;
}

// Verified empirically that batches of 50 seem to be the sweet spot,
// similar to the report in https://sqlite.org/forum/forumpost/8878a512d3652655
//
// Exported for testing.
export const INSERT_BATCH_SIZE = 50;

// SQLITE_MAX_VARIABLE_NUMBER, which a batch of a wide table can exceed.
const MAX_SQL_VARIABLES = 32766;

function insertBatchSize(valuesPerRow: number): number {
  return Math.min(
    INSERT_BATCH_SIZE,
    Math.floor(MAX_SQL_VARIABLES / valuesPerRow),
  );
}

const MB = 1024 * 1024;
const MAX_BUFFERED_ROWS = 10_000;
const BUFFERED_SIZE_THRESHOLD = 8 * MB;

export type DownloadStatements = {
  select: string;
  getTotalRows: string;
  getTotalBytes: string;
};

/**
 * Produces ` TABLESAMPLE BERNOULLI(n)` when `sampleRate` is < 1, else `''`.
 * Row-level Bernoulli sampling is used (rather than SYSTEM) because it
 * produces a more uniform sample and, unlike SYSTEM, still returns rows
 * for small tables at low rates.
 */
function tableSampleClause(sampleRate: number | undefined): string {
  if (sampleRate === undefined || sampleRate >= 1) {
    return '';
  }
  // Round away float noise (e.g. 0.3 * 100 = 30.000000000000004) while still
  // preserving sub-integer rates like 0.001 (= 0.1%).
  const pct = parseFloat((sampleRate * 100).toFixed(6));
  return /*sql*/ ` TABLESAMPLE BERNOULLI(${pct})`;
}

function limitClause(maxRowsPerTable: number | undefined): string {
  return maxRowsPerTable !== undefined
    ? /*sql*/ ` LIMIT ${maxRowsPerTable}`
    : '';
}

/**
 * Returns the SELECT column expressions for binary COPY, converting columns
 * without a known binary decoder to text.
 */
export function makeBinarySelectExprs(
  table: PublishedTableSpec,
  cols: string[],
): string[] {
  return cols.map(col => {
    const spec = table.columns[col];
    if (hasBinaryDecoder(spec)) {
      return id(col);
    }
    if (spec.typeOID === FLOAT4 || spec.typeOID === FLOAT4_ARRAY) {
      return `${id(col)}::text`; // parsed by makeTextCastDecoder()
    }
    if (isArrayColumn(spec)) {
      // Replication doesn't parse the elements of an array of a domain.
      return spec.elemPgTypeClass === PostgresTypeClass.Domain
        ? `to_json(${id(col)}::text[])::text`
        : `to_json(${id(col)})::text`;
    }
    // The output format of the type, which is what replication sends. A cast
    // to text can differ: it adds a full netmask to an inet, for instance.
    return `CASE WHEN ${id(col)} IS NOT NULL THEN format('%s', ${id(col)}) END`;
  });
}

/**
 * Orders the downloaded rows, and optionally restricts them to a suffix of
 * that order. Used by resumable backfills; see `backfill-resume.ts`.
 */
export type DownloadOrder = {
  /**
   * The `ORDER BY` expression, e.g. from `orderByRowKey()`. If unset, the
   * natural order of the scan is used (e.g. physical order for `ctid`-based
   * resumption).
   */
  readonly by?: string | undefined;

  /**
   * A boolean SQL expression restricting the download to rows after a mark,
   * e.g. from `resumeWhere()`. It is ANDed with the publication row filter,
   * and applies to the row and byte totals as well, so that a resumed run
   * reports the progress of what remains.
   */
  readonly after?: string | undefined;
};

export function makeDownloadStatements(
  table: PublishedTableSpec,
  cols: string[],
  sampleRate?: number | undefined,
  maxRowsPerTable?: number | undefined,
  selectExprs?: string[] | undefined,
  order?: DownloadOrder | undefined,
): DownloadStatements {
  const publicationFilter = publicationRowFilter(table);
  const after = order?.after;
  const conditions =
    after === undefined
      ? publicationFilter
      : [
          ...(publicationFilter === null ? [] : [publicationFilter]),
          after,
        ].join(' AND ');
  const where = conditions === null ? '' : /*sql*/ `WHERE ${conditions}`;
  const sample = tableSampleClause(sampleRate);
  const limit = limitClause(maxRowsPerTable);
  const orderBy = order?.by ? /*sql*/ ` ORDER BY ${order.by}` : '';
  const fromTable = /*sql*/ `FROM ${id(table.schema)}.${id(table.name)}${sample} ${where}`;
  const select = /*sql*/ `SELECT ${(selectExprs ?? cols.map(id)).join(',')} ${fromTable}${orderBy}${limit}`;
  if (limit) {
    // With LIMIT, wrap counts/sums in a subquery so they reflect the
    // capped rowset rather than the full (sampled) table.
    const bytesExpr = cols
      .map(col => `COALESCE(pg_column_size(${id(col)}), 0)`)
      .join(' + ');
    return {
      select,
      getTotalRows: /*sql*/ `SELECT COUNT(*)::bigint AS "totalRows" FROM (SELECT 1 AS _ ${fromTable}${limit}) s`,
      getTotalBytes: /*sql*/ `SELECT COALESCE(SUM(b), 0)::bigint AS "totalBytes" FROM (SELECT (${bytesExpr}) AS b ${fromTable}${limit}) s`,
    };
  }
  const totalBytes = `(${cols.map(col => `SUM(COALESCE(pg_column_size(${id(col)}), 0))`).join(' + ')})`;
  return {
    select,
    getTotalRows: /*sql*/ `SELECT COUNT(*) AS "totalRows" ${fromTable}`,
    getTotalBytes: /*sql*/ `SELECT ${totalBytes} AS "totalBytes" ${fromTable}`,
  };
}

// A published table, with the columns of its replica identity when known.
type CopiedTableSpec = PublishedTableSpec & {
  readonly replicaIdentityColumns?: readonly string[] | undefined;
};

type DownloadState = {
  spec: CopiedTableSpec;
  status: DownloadStatus;
};

/**
 * Flags the columns of the key that identifies the rows of the `table` in the
 * replication stream.
 */
function keyColumnFlags(table: CopiedTableSpec, columns: string[]): boolean[] {
  const key = new Set(table.replicaIdentityColumns ?? table.primaryKey ?? []);
  return columns.map(col => key.has(col));
}

/**
 * Deletes the rows whose key has a value that cannot identify them: a `NaN`,
 * which has no value on the replica, or an infinite number, which has none in
 * the JSON of a row key. Changes to such a row could not be matched to it, so
 * replication skips them as well.
 *
 * Returns the number of rows deleted.
 */
function deleteRowsWithoutKey(
  lc: LogContext,
  db: Database,
  tableName: string,
  columns: string[],
  isKey: boolean[],
): number {
  const conds = columns
    .filter((_, i) => isKey[i])
    // Only a number: in a text column the text 'Inf' is equal to 9e999.
    .map(
      col =>
        `${id(col)} IS NULL OR ` +
        `(typeof(${id(col)}) = 'real' AND ${id(col)} IN (9e999, -9e999))`,
    );
  const {changes} = db
    .prepare(`DELETE FROM ${id(tableName)} WHERE ${conds.join(' OR ')}`)
    .run();
  if (changes > 0) {
    lc.warn?.(
      `Skipped ${changes} rows of ${tableName} that have a NaN or an ` +
        `infinite value in their key`,
    );
  }
  return changes;
}

type CopyFormat = 'binary' | 'text';
type InitialSyncMode = 'initial' | 'shadow';

type InitialSyncMetricAttrs = {
  syncMode: InitialSyncMode;
  copyFormat: CopyFormat;
};

type InitialSyncRunMetricAttrs = {
  syncMode: InitialSyncMode;
  copyFormat: CopyFormat;
  result: 'success' | 'error';
};

type CopyResult = {
  schema: string;
  table: string;
  replicaTable: string;
  syncMode: InitialSyncMode;
  copyFormat: CopyFormat;
  columnCount: number;
  rows: number;
  estimatedRows: number;
  estimatedBytes: number | undefined;
  flushMs: number;
  elapsedMs: number;
  sourceWaitMs: number;
  processingMs: number;
  copyBytes: number;
};

const INITIAL_SYNC_DURATION_HISTOGRAM_BOUNDARIES_S = [
  1, 2, 5, 10, 30, 60, 120, 300, 600, 1200, 2400, 3600, 7200,
];
export const COPY_METRIC_BATCH_BYTES = 8 * 1024 * 1024;
const SLOW_COPY_FLUSH_MS = 10_000;

// change-streamer imports this module before startOtelAuto() runs, so create
// instruments lazily to avoid binding them to OTel's no-op meter provider.
function initialSyncRuns() {
  return getOrCreateCounter(
    'replication',
    'initial_sync_runs',
    'Initial sync runs, labeled by result.',
  );
}

function initialSyncDuration() {
  return initialSyncDurationHistogram(
    'initial_sync_duration',
    'Wall-clock duration of an initial sync run, labeled by result.',
  );
}

function initialSyncCopyDuration() {
  return initialSyncDurationHistogram(
    'initial_sync_copy_duration',
    'Wall-clock duration of the COPY phase for a successful initial sync run.',
  );
}

function initialSyncCopyOtherDuration() {
  return initialSyncDurationHistogram(
    'initial_sync_copy_other_duration',
    'Initial sync total duration excluding SQLite flush and index time for a successful run.',
  );
}

function initialSyncFlushDuration() {
  return initialSyncDurationHistogram(
    'initial_sync_flush_duration',
    'Total SQLite flush time for a successful initial sync run.',
  );
}

function initialSyncIndexDuration() {
  return initialSyncDurationHistogram(
    'initial_sync_index_duration',
    'SQLite index creation time for a successful initial sync run.',
  );
}

function initialSyncRows() {
  return getOrCreateCounter(
    'replication',
    'initial_sync_rows',
    'Rows copied during successful initial sync runs.',
  );
}

function initialSyncCopyStream() {
  return getOrCreateCounter('replication', 'initial_sync_copy_stream', {
    description:
      'PostgreSQL COPY stream bytes processed during initial sync, including in-progress and failed runs.',
    unit: 'bytes',
  });
}

function initialSyncCompletedCopyStream() {
  return getOrCreateCounter(
    'replication',
    'initial_sync_completed_copy_stream',
    {
      description:
        'PostgreSQL COPY stream bytes processed during successful initial sync runs.',
      unit: 'bytes',
    },
  );
}

function initialSyncCopyChunks() {
  return getOrCreateCounter(
    'replication',
    'initial_sync_copy_chunks',
    'PostgreSQL COPY stream chunks processed during initial sync.',
  );
}

export function createCopyMetricBatcher(
  record: (bytes: number, chunks: number) => void,
) {
  let bytes = 0;
  let chunks = 0;

  function flush() {
    if (chunks === 0) {
      return;
    }
    record(bytes, chunks);
    bytes = 0;
    chunks = 0;
  }

  return {
    add(chunkBytes: number) {
      bytes += chunkBytes;
      chunks++;
      if (bytes >= COPY_METRIC_BATCH_BYTES) {
        flush();
      }
    },
    flush,
  };
}

export function initialSyncCopyMetrics(attrs: InitialSyncMetricAttrs) {
  const labels = initialSyncMetricAttrs(attrs);
  const copyStreamMetric = initialSyncCopyStream();
  const copyChunksMetric = initialSyncCopyChunks();
  return createCopyMetricBatcher((bytes, chunks) => {
    copyStreamMetric.add(bytes, labels);
    copyChunksMetric.add(chunks, labels);
  });
}

function initialSyncDurationHistogram(name: string, description: string) {
  return getOrCreateHistogram('replication', name, {
    description,
    unit: 's',
    bucketBoundaries: INITIAL_SYNC_DURATION_HISTOGRAM_BOUNDARIES_S,
  });
}

function initialSyncMetricAttrs(attrs: InitialSyncMetricAttrs) {
  return {
    sync_mode: attrs.syncMode,
    copy_format: attrs.copyFormat,
  };
}

function initialSyncRunMetricAttrs(attrs: InitialSyncRunMetricAttrs) {
  return {
    ...initialSyncMetricAttrs(attrs),
    result: attrs.result,
  };
}

function recordInitialSyncRunMetrics(
  stats: {
    durationMs: number;
    rows?: number | undefined;
    copyBytes?: number | undefined;
    copyMs?: number | undefined;
    copyOtherMs?: number | undefined;
    flushMs?: number | undefined;
    indexMs?: number | undefined;
  },
  attrs: InitialSyncRunMetricAttrs,
) {
  const labels = initialSyncRunMetricAttrs(attrs);
  initialSyncRuns().add(1, labels);
  initialSyncDuration().recordMs(stats.durationMs, labels);
  if (attrs.result === 'success') {
    if (stats.copyMs !== undefined) {
      initialSyncCopyDuration().recordMs(stats.copyMs, labels);
    }
    if (stats.copyOtherMs !== undefined) {
      initialSyncCopyOtherDuration().recordMs(stats.copyOtherMs, labels);
    }
    if (stats.flushMs !== undefined) {
      initialSyncFlushDuration().recordMs(stats.flushMs, labels);
    }
    if (stats.indexMs !== undefined) {
      initialSyncIndexDuration().recordMs(stats.indexMs, labels);
    }
    if (stats.rows !== undefined && stats.rows > 0) {
      initialSyncRows().add(stats.rows, labels);
    }
    if (stats.copyBytes !== undefined && stats.copyBytes > 0) {
      initialSyncCompletedCopyStream().add(stats.copyBytes, labels);
    }
  }
}

function initialSyncCopySummary(
  results: readonly CopyResult[],
  copyMs: number,
) {
  const totals = results.reduce(
    (acc, curr) => {
      acc.rows += curr.rows;
      acc.flushMs += curr.flushMs;
      acc.copyBytes += curr.copyBytes;
      return acc;
    },
    {
      rows: 0,
      flushMs: 0,
      copyBytes: 0,
    },
  );
  return {
    tables: results.length,
    rows: totals.rows,
    copyMs,
    flushMs: totals.flushMs,
    copyBytes: totals.copyBytes,
  };
}

function logSlowCopyFlush(
  lc: LogContext,
  details: {
    schema: string;
    table: string;
    replicaTable: string;
    syncMode: InitialSyncMode;
    copyFormat: CopyFormat;
    elapsedMs: number;
    flushedRows: number;
    flushedBytes: number;
    rows: number;
    copyBytes: number;
  },
) {
  if (details.elapsedMs < SLOW_COPY_FLUSH_MS || details.flushedRows === 0) {
    return;
  }
  lc.info?.('initial-sync table copy slow flush', details);
}

// Exported for testing.
export async function getInitialDownloadState(
  lc: LogContext,
  sql: PostgresDB,
  spec: PublishedTableSpec,
  skipTotals: boolean,
): Promise<DownloadState> {
  const start = performance.now();
  const table = liteTableName(spec);
  const columns = Object.keys(spec.columns);
  if (skipTotals) {
    // Shadow sync suppresses status events, so the pg_class
    // estimates would be computed and thrown away.
    return {
      spec,
      status: {table, columns, rows: 0, totalRows: 0, totalBytes: 0},
    };
  }
  // Use pg_class estimates instead of expensive COUNT(*) and
  // SUM(pg_column_size(...)) full table scans. The exact values are only
  // used for progress reporting, so estimates are sufficient.
  const qualifiedName = `${id(spec.schema)}.${id(spec.name)}`;
  const estimateResult = await sql<
    {totalRows: number; totalBytes: number}[]
  >`SELECT GREATEST(reltuples, 0)::float8 AS "totalRows",
         pg_table_size(oid)::float8 AS "totalBytes"
    FROM pg_class
    WHERE oid = ${qualifiedName}::regclass`;

  const {totalRows, totalBytes} = estimateResult[0] ?? {
    totalRows: 0,
    totalBytes: 0,
  };

  const state: DownloadState = {
    spec,
    status: {
      table,
      columns,
      rows: 0,
      totalRows,
      totalBytes,
    },
  };
  const elapsed = (performance.now() - start).toFixed(3);
  lc.info?.(`Computed initial download state for ${table} (${elapsed} ms)`, {
    state: state.status,
  });
  return state;
}

function copy(
  lc: LogContext,
  {spec: table, status}: DownloadState,
  dbClient: PostgresDB,
  from: PostgresTransaction,
  to: Database,
  textCopy: boolean,
  syncMode: InitialSyncMode,
  sampleRate?: number | undefined,
  maxRowsPerTable?: number | undefined,
): Promise<CopyResult> {
  if (textCopy) {
    return copyText(
      lc,
      table,
      status,
      dbClient,
      from,
      to,
      syncMode,
      sampleRate,
      maxRowsPerTable,
    );
  }
  return copyBinary(
    lc,
    table,
    status,
    from,
    to,
    syncMode,
    sampleRate,
    maxRowsPerTable,
  );
}

async function copyBinary(
  lc: LogContext,
  table: CopiedTableSpec,
  status: DownloadStatus,
  from: PostgresTransaction,
  to: Database,
  syncMode: InitialSyncMode,
  sampleRate?: number | undefined,
  maxRowsPerTable?: number | undefined,
): Promise<CopyResult> {
  const start = performance.now();
  const copyFormat: CopyFormat = 'binary';
  const copyMetrics = initialSyncCopyMetrics({syncMode, copyFormat});
  let flushMs = 0;
  let copyBytes = 0;
  let processingMs = 0;

  const tableName = liteTableName(table);
  const orderedColumns = Object.entries(table.columns);

  const columnNames = orderedColumns.map(([c]) => c);
  const columnSpecs = orderedColumns.map(([_name, spec]) => spec);
  const insertColumnList = columnNames.map(c => id(c)).join(',');

  const valuesSql =
    columnNames.length > 0 ? `(${'?,'.repeat(columnNames.length - 1)}?)` : '()';
  const insertSql = /*sql*/ `
    INSERT INTO "${tableName}" (${insertColumnList}) VALUES ${valuesSql}`;
  const batchSize = insertBatchSize(columnNames.length);
  const insertStmt = to.prepare(insertSql);
  const insertBatchStmt = to.prepare(
    insertSql + `,${valuesSql}`.repeat(batchSize - 1),
  );

  // Build SELECT with ::text casts for columns without a known binary decoder.
  const select = makeDownloadStatements(
    table,
    columnNames,
    sampleRate,
    maxRowsPerTable,
    makeBinarySelectExprs(table, columnNames),
  ).select;

  const decoders = orderedColumns.map(([, spec]) =>
    hasBinaryDecoder(spec)
      ? makeBinaryDecoder(spec)
      : makeTextCastDecoder(spec),
  );

  const valuesPerRow = columnSpecs.length;
  const valuesPerBatch = valuesPerRow * batchSize;

  const pendingValues: LiteValueType[] = Array.from({
    length: MAX_BUFFERED_ROWS * valuesPerRow,
  });
  let pendingRows = 0;
  let pendingSize = 0;
  const isKey = keyColumnFlags(table, columnNames);
  let hasRowWithoutKey = false;

  function flush() {
    const flushStart = performance.now();
    const flushedRows = pendingRows;
    const flushedSize = pendingSize;

    let l = 0;
    for (; pendingRows > batchSize; pendingRows -= batchSize) {
      insertBatchStmt.run(pendingValues.slice(l, (l += valuesPerBatch)));
    }
    for (; pendingRows > 0; pendingRows--) {
      insertStmt.run(pendingValues.slice(l, (l += valuesPerRow)));
    }
    const flushedValues = flushedRows * valuesPerRow;
    for (let i = 0; i < flushedValues; i++) {
      pendingValues[i] = undefined as unknown as LiteValueType;
    }
    pendingSize = 0;
    status.rows += flushedRows;

    const elapsed = performance.now() - flushStart;
    flushMs += elapsed;
    lc.debug?.(
      `flushed ${flushedRows} ${tableName} rows (${flushedSize} bytes) in ${elapsed.toFixed(3)} ms`,
    );
    logSlowCopyFlush(lc, {
      schema: table.schema,
      table: table.name,
      replicaTable: tableName,
      syncMode,
      copyFormat,
      elapsedMs: elapsed,
      flushedRows,
      flushedBytes: flushedSize,
      rows: status.rows,
      copyBytes,
    });
  }

  const binaryParser = new BinaryCopyParser();
  let col = 0;

  lc.info?.(`Starting binary copy stream of ${tableName}:`, select);

  const copyStreamStart = performance.now();
  await pipeline(
    await from
      .unsafe(`COPY (${select}) TO STDOUT WITH (FORMAT binary)`)
      .readable(),
    new Writable({
      highWaterMark: BUFFERED_SIZE_THRESHOLD,

      write(
        chunk: Buffer,
        _encoding: string,
        callback: (error?: Error) => void,
      ) {
        const processingStart = performance.now();
        try {
          copyBytes += chunk.length;
          copyMetrics.add(chunk.length);
          for (const fieldBuf of binaryParser.parse(chunk)) {
            const fieldSize = fieldBuf === null ? 4 : fieldBuf.length;
            pendingSize += fieldSize;
            const value = fieldBuf === null ? null : decoders[col](fieldBuf);
            pendingValues[pendingRows * valuesPerRow + col] = value;
            if (isKey[col] && isUnusableKeyValue(value)) {
              hasRowWithoutKey = true;
            }

            if (++col === decoders.length) {
              col = 0;
              if (
                ++pendingRows >= MAX_BUFFERED_ROWS - valuesPerRow ||
                pendingSize >= BUFFERED_SIZE_THRESHOLD
              ) {
                flush();
              }
            }
          }
          processingMs += performance.now() - processingStart;
          callback();
        } catch (e) {
          processingMs += performance.now() - processingStart;
          callback(e instanceof Error ? e : new Error(String(e)));
        }
      },

      final: (callback: (error?: Error) => void) => {
        const processingStart = performance.now();
        try {
          copyMetrics.flush();
          flush();
          processingMs += performance.now() - processingStart;
          callback();
        } catch (e) {
          processingMs += performance.now() - processingStart;
          callback(e instanceof Error ? e : new Error(String(e)));
        }
      },

      destroy(error, callback) {
        copyMetrics.flush();
        callback(error);
      },
    }),
  );

  if (hasRowWithoutKey) {
    status.rows -= deleteRowsWithoutKey(lc, to, tableName, columnNames, isKey);
  }

  const sourceWaitMs = Math.max(
    0,
    performance.now() - copyStreamStart - processingMs,
  );
  const elapsed = performance.now() - start;
  const result = {
    schema: table.schema,
    table: table.name,
    replicaTable: tableName,
    syncMode,
    copyFormat,
    columnCount: columnNames.length,
    rows: status.rows,
    estimatedRows: status.totalRows,
    estimatedBytes: status.totalBytes,
    flushMs,
    elapsedMs: elapsed,
    sourceWaitMs,
    processingMs,
    copyBytes,
  } satisfies CopyResult;

  lc.info?.(
    `Finished copying ${status.rows} rows into ${tableName} ` +
      `(flush: ${flushMs.toFixed(3)} ms) (total: ${elapsed.toFixed(3)} ms) `,
    result,
  );
  return result;
}

async function copyText(
  lc: LogContext,
  table: CopiedTableSpec,
  status: DownloadStatus,
  dbClient: PostgresDB,
  from: PostgresTransaction,
  to: Database,
  syncMode: InitialSyncMode,
  sampleRate?: number | undefined,
  maxRowsPerTable?: number | undefined,
): Promise<CopyResult> {
  const start = performance.now();
  const copyFormat: CopyFormat = 'text';
  const copyMetrics = initialSyncCopyMetrics({syncMode, copyFormat});
  let flushMs = 0;
  let copyBytes = 0;
  let processingMs = 0;

  const tableName = liteTableName(table);
  const orderedColumns = Object.entries(table.columns);

  const columnNames = orderedColumns.map(([c]) => c);
  const columnSpecs = orderedColumns.map(([_name, spec]) => spec);
  const insertColumnList = columnNames.map(c => id(c)).join(',');

  const valuesSql =
    columnNames.length > 0 ? `(${'?,'.repeat(columnNames.length - 1)}?)` : '()';
  const insertSql = /*sql*/ `
    INSERT INTO "${tableName}" (${insertColumnList}) VALUES ${valuesSql}`;
  const batchSize = insertBatchSize(columnNames.length);
  const insertStmt = to.prepare(insertSql);
  const insertBatchStmt = to.prepare(
    insertSql + `,${valuesSql}`.repeat(batchSize - 1),
  );

  const {select} = makeDownloadStatements(
    table,
    columnNames,
    sampleRate,
    maxRowsPerTable,
  );
  const valuesPerRow = columnSpecs.length;
  const valuesPerBatch = valuesPerRow * batchSize;

  const pendingValues: LiteValueType[] = Array.from({
    length: MAX_BUFFERED_ROWS * valuesPerRow,
  });
  let pendingRows = 0;
  let pendingSize = 0;
  const isKey = keyColumnFlags(table, columnNames);
  let hasRowWithoutKey = false;

  function flush() {
    const flushStart = performance.now();
    const flushedRows = pendingRows;
    const flushedSize = pendingSize;

    let l = 0;
    for (; pendingRows > batchSize; pendingRows -= batchSize) {
      insertBatchStmt.run(pendingValues.slice(l, (l += valuesPerBatch)));
    }
    for (; pendingRows > 0; pendingRows--) {
      insertStmt.run(pendingValues.slice(l, (l += valuesPerRow)));
    }
    const flushedValues = flushedRows * valuesPerRow;
    for (let i = 0; i < flushedValues; i++) {
      pendingValues[i] = undefined as unknown as LiteValueType;
    }
    pendingSize = 0;
    status.rows += flushedRows;

    const elapsed = performance.now() - flushStart;
    flushMs += elapsed;
    lc.debug?.(
      `flushed ${flushedRows} ${tableName} rows (${flushedSize} bytes) in ${elapsed.toFixed(3)} ms`,
    );
    logSlowCopyFlush(lc, {
      schema: table.schema,
      table: table.name,
      replicaTable: tableName,
      syncMode,
      copyFormat,
      elapsedMs: elapsed,
      flushedRows,
      flushedBytes: flushedSize,
      rows: status.rows,
      copyBytes,
    });
  }

  lc.info?.(`Starting text copy stream of ${tableName}:`, select);
  const pgParsers = await getTypeParsers(dbClient, {returnJsonAsString: true});
  const parsers = columnSpecs.map(c => {
    const pgParse = pgParsers.getTypeParser(c.typeOID);
    return (val: string) =>
      liteValue(
        pgParse(val) as PostgresValueType,
        c.dataType,
        JSON_STRINGIFIED,
      );
  });

  const tsvParser = new TsvParser();
  let col = 0;

  const copyStreamStart = performance.now();
  await pipeline(
    await from.unsafe(`COPY (${select}) TO STDOUT`).readable(),
    new Writable({
      highWaterMark: BUFFERED_SIZE_THRESHOLD,

      write(
        chunk: Buffer,
        _encoding: string,
        callback: (error?: Error) => void,
      ) {
        const processingStart = performance.now();
        try {
          copyBytes += chunk.length;
          copyMetrics.add(chunk.length);
          for (const text of tsvParser.parse(chunk)) {
            const fieldSize = text === null ? 4 : text.length;
            pendingSize += fieldSize;
            const value = text === null ? null : parsers[col](text);
            pendingValues[pendingRows * valuesPerRow + col] = value;
            if (isKey[col] && isUnusableKeyValue(value)) {
              hasRowWithoutKey = true;
            }

            if (++col === parsers.length) {
              col = 0;
              if (
                ++pendingRows >= MAX_BUFFERED_ROWS - valuesPerRow ||
                pendingSize >= BUFFERED_SIZE_THRESHOLD
              ) {
                flush();
              }
            }
          }
          processingMs += performance.now() - processingStart;
          callback();
        } catch (e) {
          processingMs += performance.now() - processingStart;
          callback(e instanceof Error ? e : new Error(String(e)));
        }
      },

      final: (callback: (error?: Error) => void) => {
        const processingStart = performance.now();
        try {
          copyMetrics.flush();
          flush();
          processingMs += performance.now() - processingStart;
          callback();
        } catch (e) {
          processingMs += performance.now() - processingStart;
          callback(e instanceof Error ? e : new Error(String(e)));
        }
      },

      destroy(error, callback) {
        copyMetrics.flush();
        callback(error);
      },
    }),
  );

  if (hasRowWithoutKey) {
    status.rows -= deleteRowsWithoutKey(lc, to, tableName, columnNames, isKey);
  }

  const sourceWaitMs = Math.max(
    0,
    performance.now() - copyStreamStart - processingMs,
  );
  const elapsed = performance.now() - start;
  const result = {
    schema: table.schema,
    table: table.name,
    replicaTable: tableName,
    syncMode,
    copyFormat,
    columnCount: columnNames.length,
    rows: status.rows,
    estimatedRows: status.totalRows,
    estimatedBytes: status.totalBytes,
    flushMs,
    elapsedMs: elapsed,
    sourceWaitMs,
    processingMs,
    copyBytes,
  } satisfies CopyResult;
  lc.info?.(
    `Finished copying ${status.rows} rows into ${tableName} ` +
      `(flush: ${flushMs.toFixed(3)} ms) (total: ${elapsed.toFixed(3)} ms) `,
    result,
  );
  return result;
}
