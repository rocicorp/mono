import type {LogContext} from '@rocicorp/logger';
import {AbortError} from '../../../shared/src/abort-error.ts';
import {assert} from '../../../shared/src/asserts.ts';
import {randInt} from '../../../shared/src/rand.ts';
import * as v from '../../../shared/src/valita.ts';
import type {Database as Db} from '../../../zqlite/src/db.ts';
import {Database} from '../../../zqlite/src/db.ts';

type Operations = (log: LogContext, tx: Db) => Promise<void> | void;

/**
 * Encapsulates the logic for setting up or upgrading to a new schema. After the
 * Migration code successfully completes, {@link runSchemaMigrations}
 * will update the schema version and commit the transaction.
 */
export type Migration = {
  /**
   * Perform database operations that create or alter table structure. This is
   * called at most once during lifetime of the application. If a `migrateData()`
   * operation is defined, that will be performed after `migrateSchema()` succeeds.
   */
  migrateSchema?: Operations;

  /**
   * Perform database operations to migrate data to the new schema. This is
   * called after `migrateSchema()` (if defined), and may be called again
   * to re-migrate data after the server was rolled back to an earlier version,
   * and rolled forward again.
   *
   * Consequently, the logic in `migrateData()` must be idempotent.
   */
  migrateData?: Operations;

  /**
   * Sets the `minSafeVersion` to the specified value, prohibiting running
   * any earlier code versions.
   */
  minSafeVersion?: number;
};

/**
 * Mapping of incremental migrations to move from the previous old code
 * version to next one. Versions must be non-zero.
 *
 * The schema resulting from performing incremental migrations should be
 * equivalent to that of the `setupMigration` on a blank database.
 *
 * The highest destinationVersion of this map denotes the current
 * "code version", and is also used as the destination version when
 * running the initial setup migration on a blank database.
 */
export type IncrementalMigrationMap = {
  [destinationVersion: number]: Migration;
};

/**
 * Undoes, in the code being rolled back to, what a later version did to the
 * database. See {@link RollbackMigrationMap}.
 */
type RollbackMigration = {
  /**
   * Called in the transaction that lowers the data version, so that a crash
   * leaves neither done and the next start tries again. Runs with automatic
   * WAL checkpoints off, as the incremental migrations do.
   */
  undoData: Operations;
};

/**
 * Mapping from a version later than the code version to the step that undoes
 * what that version did, when the database is rolled back to the code
 * version. Steps run highest version first, for each version above the code
 * version that the data was at.
 *
 * Rolling back one release must always be safe. Most migrations need no undo,
 * because the previous release runs fine on what they leave behind. A change
 * that the previous release can't run on needs its undo written, and shipped,
 * one release before the change itself, and the change must set its
 * `minSafeVersion` to that release's version, since older releases can't
 * undo it.
 *
 * Rolling forward again needs nothing here: the incremental migrations'
 * `migrateData` steps run again from the lowered data version.
 */
export type RollbackMigrationMap = {
  [undoneVersion: number]: RollbackMigration;
};

/**
 * Ensures that the schema is compatible with the current code, updating and
 * migrating the schema if necessary.
 */
export async function runSchemaMigrations(
  log: LogContext,
  debugName: string,
  dbPath: string,
  setupMigration: Migration,
  incrementalMigrationMap: IncrementalMigrationMap,
  rollbackMigrationMap: RollbackMigrationMap = {},
): Promise<void> {
  const start = Date.now();
  log = log.withContext(
    'initSchema',
    randInt(0, Number.MAX_SAFE_INTEGER).toString(36),
  );
  const db = new Database(log, dbPath);

  try {
    const versionMigrations = sorted(incrementalMigrationMap);
    assert(
      versionMigrations.length,
      `Must specify a at least one version migration`,
    );
    assert(
      versionMigrations[0][0] > 0,
      `Versions must be non-zero positive numbers`,
    );
    // oxlint-disable-next-line typescript/no-non-null-assertion
    const codeVersion = versionMigrations.at(-1)![0];
    // Entries for versions the code has reached do nothing. A later release
    // can keep them, e.g. to check them against its migrations.
    const rollbackMigrations = sorted(rollbackMigrationMap)
      .filter(([v]) => v > codeVersion)
      .reverse();
    log.info?.(
      `Checking schema for compatibility with ${debugName} at schema v${codeVersion}`,
    );

    let versions = await runTransaction(log, db, async tx => {
      const versions = getVersionHistory(tx);
      if (codeVersion < versions.minSafeVersion) {
        throw new Error(
          `Cannot run ${debugName} at schema v${codeVersion} because rollback limit is v${versions.minSafeVersion}`,
        );
      }

      if (versions.dataVersion > codeVersion) {
        log.info?.(
          `Data is at v${versions.dataVersion}. Resetting to v${codeVersion}`,
        );
        const undos = rollbackMigrations.filter(
          ([v]) => v <= versions.dataVersion,
        );
        if (undos.length > 0) {
          // As for incremental migrations, below.
          db.pragma('wal_autocheckpoint = 0');
        }
        for (const [v, undo] of undos) {
          log.info?.(`Undoing v${v}`);
          await undo.undoData(log, tx);
        }
        return updateVersionHistory(log, tx, versions, codeVersion);
      }
      return versions;
    });
    if (versions.dataVersion < codeVersion) {
      // Enables journal_mode = OFF, and lifts the guards against writing while
      // iterating a query, which migrations may rely on.
      db.unsafeMode(true);
      db.pragma('foreign_keys = OFF');
      if (versions.dataVersion === 0) {
        // The setup migration (i.e. initial sync) populates a new database,
        // which nothing else has open, as fast as possible.
        db.pragma('locking_mode = EXCLUSIVE');
        db.pragma('journal_mode = OFF');
        db.pragma('synchronous = OFF');
      } else {
        // Incremental migrations are small, and run in the database's journal
        // mode, which keeps each migration atomic and its WAL intact: resuming
        // a litestream backup requires continuing from the WAL, whose salt a
        // WAL restart would change. Disable automatic checkpoints to avoid WAL
        // restarts from schema updates.
        db.pragma('wal_autocheckpoint = 0');
      }
      // Unfortunately, AUTO_VACUUM is not compatible with BEGIN CONCURRENT,
      // so it is not an option for the replica file.
      // https://sqlite.org/forum/forumpost/25f183416a
      // db.pragma('auto_vacuum = INCREMENTAL');

      const migrations =
        versions.dataVersion === 0
          ? // For the empty database v0, only run the setup migration.
            ([[codeVersion, setupMigration]] as const)
          : versionMigrations;

      for (const [dest, migration] of migrations) {
        if (versions.dataVersion < dest) {
          log.info?.(
            `Migrating schema from v${versions.dataVersion} to v${dest}`,
          );
          void log.flush(); // Flush logs before each migration to help debug crash-y migrations.

          versions = await runTransaction(log, db, async tx => {
            // Fetch meta from within the transaction to make the migration atomic.
            let versions = getVersionHistory(tx);
            if (versions.dataVersion < dest) {
              versions = await runMigration(log, tx, versions, dest, migration);
              assert(
                versions.dataVersion === dest,
                () =>
                  `Migration did not reach target version: expected ${dest}, got ${versions.dataVersion}`,
              );
            }
            return versions;
          });
        }
      }

      // Note: This used to be ANALYZE but that takes a long time for large
      // dbs. The SQLite docs generally recommend optimize instead.
      //
      // https://sqlite.org/pragma.html#pragma_analysis_limit
      //
      // Beginning with SQLite version 3.46.0 (2024-05-23), the recommended
      // way of running ANALYZE is with the PRAGMA optimize command.
      // The PRAGMA optimize will automatically set a reasonable, temporary
      // analysis limit that ensures that the PRAGMA optimize command will
      // finish quickly even on enormous databases. Applications that use
      // the PRAGMA optimize instead of running ANALYZE directly do not need
      // to set an analysis limit.
      const start = performance.now();
      db.pragma('optimize');
      const elapsed = performance.now() - start;
      log.info?.(`OPTIMIZE completed (${elapsed.toFixed(2)}ms)`);
    }

    // Do not run `quick_check` here. It scans the full database and can
    // dominate startup time for large replicas or slower disks.
    db.pragma('synchronous = NORMAL');
    db.unsafeMode(false);

    assert(
      versions.dataVersion === codeVersion,
      () =>
        `Final dataVersion (${versions.dataVersion}) does not match codeVersion (${codeVersion})`,
    );
    log.info?.(
      `Running ${debugName} at schema v${codeVersion} (${
        Date.now() - start
      } ms)`,
    );
  } catch (e) {
    if (e instanceof AbortError) {
      // AbortErrors (e.g. AutoResetSignal) are not failures. They are the
      // expected mechanism for signaling that the replica needs a reset (e.g.
      // corruption or an incompatible schema version) so that the caller can
      // resync anew. Logging them at `error` would trip error-based alerting
      // for a normal, self-healing path.
      log.warn?.('Replica requires reset; resync will follow', e);
    } else {
      log.error?.('Error in ensureSchemaMigrated', e);
    }
    throw e;
  } finally {
    db.close();
    void log.flush(); // Flush the logs but do not block server progress on it.
  }
}

function sorted<M>(migrationMap: {[version: number]: M}): [number, M][] {
  const versionMigrations: [number, M][] = [];
  for (const [v, m] of Object.entries(migrationMap)) {
    versionMigrations.push([Number(v), m]);
  }
  return versionMigrations.sort(([a], [b]) => a - b);
}

const versionHistory = v.object({
  /**
   * The `schemaVersion` is highest code version that has ever been run
   * on the database, and is used to delineate the structure of the tables
   * in the database. A schemaVersion only moves forward; rolling back to
   * an earlier (safe) code version does not revert schema changes that
   * have already been applied.
   */
  schemaVersion: v.number(),

  /**
   * The data version is the code version of the latest server that ran.
   * Note that this may be less than the schemaVersion in the case that
   * a server is rolled back to an earlier version after a schema change.
   * In such a case, data (but not schema), may need to be re-migrated
   * when rolling forward again.
   */
  dataVersion: v.number(),

  /**
   * The minimum code version that is safe to run. This is used when
   * a schema migration is not backwards compatible with an older version
   * of the code.
   */
  minSafeVersion: v.number(),
});

// Exposed for tests.
export type VersionHistory = v.Infer<typeof versionHistory>;

// Exposed for tests
export function getVersionHistory(db: Db): VersionHistory {
  // Note: The `lock` column transparently ensures that at most one row exists.
  db.prepare(
    `
    CREATE TABLE IF NOT EXISTS "_zero.versionHistory" (
      dataVersion INTEGER NOT NULL,
      schemaVersion INTEGER NOT NULL,
      minSafeVersion INTEGER NOT NULL,

      lock INTEGER PRIMARY KEY DEFAULT 1 CHECK (lock=1)
    );
  `,
  ).run();
  const result = db
    .prepare(
      'SELECT dataVersion, schemaVersion, minSafeVersion FROM "_zero.versionHistory"',
    )
    .get() as VersionHistory;
  return result ?? {dataVersion: 0, schemaVersion: 0, minSafeVersion: 0};
}

function updateVersionHistory(
  log: LogContext,
  db: Db,
  prev: VersionHistory,
  newVersion: number,
  minSafeVersion?: number,
): VersionHistory {
  assert(newVersion > 0, 'newVersion must be positive');
  const meta = {
    ...prev,
    dataVersion: newVersion,
    // The schemaVersion never moves backwards.
    schemaVersion: Math.max(newVersion, prev.schemaVersion),
    minSafeVersion: getMinSafeVersion(log, prev, minSafeVersion),
  } satisfies VersionHistory;

  db.prepare(
    `
    INSERT INTO "_zero.versionHistory" (dataVersion, schemaVersion, minSafeVersion, lock)
    VALUES (@dataVersion, @schemaVersion, @minSafeVersion, 1)
    ON CONFLICT (lock) DO UPDATE
    SET dataVersion=@dataVersion,
        schemaVersion=@schemaVersion,
        minSafeVersion=@minSafeVersion
  `,
  ).run(meta);

  return meta;
}

async function runMigration(
  log: LogContext,
  tx: Db,
  versions: VersionHistory,
  destinationVersion: number,
  migration: Migration,
): Promise<VersionHistory> {
  if (versions.schemaVersion < destinationVersion) {
    await migration.migrateSchema?.(log, tx);
  }
  if (versions.dataVersion < destinationVersion) {
    await migration.migrateData?.(log, tx);
  }
  return updateVersionHistory(
    log,
    tx,
    versions,
    destinationVersion,
    migration.minSafeVersion,
  );
}

/**
 * Bumps the rollback limit [[toAtLeast]] the specified version.
 * Leaves the rollback limit unchanged if it is equal or greater.
 */
function getMinSafeVersion(
  log: LogContext,
  current: VersionHistory,
  proposedSafeVersion?: number,
): number {
  if (proposedSafeVersion === undefined) {
    return current.minSafeVersion;
  }
  if (current.minSafeVersion >= proposedSafeVersion) {
    // The rollback limit must never move backwards.
    log.debug?.(
      `rollback limit is already at ${current.minSafeVersion}, ` +
        `don't need to bump to ${proposedSafeVersion}`,
    );
    return current.minSafeVersion;
  }
  log.info?.(
    `bumping rollback limit from ${current.minSafeVersion} to ${proposedSafeVersion}`,
  );
  return proposedSafeVersion;
}

// Note: We use a custom transaction wrapper (instead of db.begin(...)) in order
// to support async operations within the transaction.
async function runTransaction<T>(
  log: LogContext,
  db: Db,
  tx: (db: Db) => Promise<T> | T,
): Promise<T> {
  db.prepare('BEGIN EXCLUSIVE').run();
  try {
    const result = await tx(db);
    db.prepare('COMMIT').run();
    return result;
  } catch (e) {
    if (e instanceof AbortError) {
      // AbortErrors (e.g. AutoResetSignal) are an expected, self-healing
      // control-flow signal, not a failure. Log at `warn` so the rollback is
      // still visible without tripping error-based alerting.
      log.warn?.('Aborted transaction for reset signal', e);
    } else {
      log.error?.('Aborted transaction due to error', e);
    }
    try {
      db.prepare('ROLLBACK').run();
    } catch (rollbackError) {
      log.error?.('Unable to rollback transaction', rollbackError);
      const combinedError = new Error(
        `Transaction failed and rollback also failed: operation error = ${String(
          e,
        )}; rollback error = ${String(rollbackError)}`,
      );
      combinedError.cause = e;
      throw combinedError;
    }
    throw e;
  }
}
