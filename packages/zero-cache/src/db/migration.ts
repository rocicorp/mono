import type {LogContext} from '@rocicorp/logger';
import type postgres from 'postgres';
import {AbortError} from '../../../shared/src/abort-error.ts';
import {assert} from '../../../shared/src/asserts.ts';
import {must} from '../../../shared/src/must.ts';
import {sleep} from '../../../shared/src/sleep.ts';
import * as v from '../../../shared/src/valita.ts';
import {
  keepaliveClient,
  type PostgresDB,
  type PostgresTransaction,
} from '../types/pg.ts';
import {runTx} from './run-transaction.ts';

type Operations = (log: LogContext, tx: PostgresTransaction) => Promise<void>;

type ConcurrentOperations = (log: LogContext, sql: PostgresDB) => Promise<void>;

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
   * Perform schema changes that cannot run in a transaction block, such as
   * `CREATE INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY`.
   *
   * This runs outside of the migration transaction, on a separate connection
   * that can be silent for as long as a statement takes (see
   * {@link keepaliveClient}), after the migrations to earlier versions have
   * been committed and before
   * `migrateSchema()` (if defined) of this migration. It runs while holding
   * a session-level advisory lock that serializes it with other processes
   * doing the same, which is held until the migrations are done.
   *
   * Because its changes are not committed atomically with the version update,
   * it may be run again (e.g. if the process dies before the version update),
   * and it must therefore be idempotent. Note in particular that a concurrent
   * index build that is interrupted leaves an INVALID index behind, which
   * `CREATE INDEX CONCURRENTLY IF NOT EXISTS` skips over.
   *
   * Like `migrateSchema()`, this is not run again after a rollback and roll
   * forward, as the schema changes remain in place.
   *
   * The process must not hold a transaction open on the database while this
   * runs, as a concurrent index build waits for all transactions with older
   * snapshots to end, including those of the process itself.
   */
  migrateSchemaConcurrently?: ConcurrentOperations;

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
 * Ensures that the schema is compatible with the current code, updating and
 * migrating the schema if necessary.
 */
export async function runSchemaMigrations(
  log: LogContext,
  debugName: string,
  schemaName: string,
  db: PostgresDB,
  setupMigration: Migration,
  incrementalMigrationMap: IncrementalMigrationMap,
): Promise<void> {
  log = log.withContext('initSchema', schemaName);

  const versionMigrations = sorted(incrementalMigrationMap);
  assert(
    versionMigrations.length,
    `Must specify at least one version migration`,
  );
  assert(
    versionMigrations[0][0] > 0,
    `Versions must be non-zero positive numbers`,
  );
  // oxlint-disable-next-line typescript/no-non-null-assertion
  const codeVersion = versionMigrations.at(-1)![0];

  log.info?.(
    `Checking schema for compatibility with ${debugName} at schema v${codeVersion}`,
  );

  try {
    // Migrations run in a transaction, which is committed early (with the
    // versions reached so far) whenever a migration with a
    // migrateSchemaConcurrently() step is reached. That step runs outside of
    // a transaction, and then migrations resume in a new transaction.
    //
    // The lock that serializes concurrent steps across processes is held from
    // the first such step until the migrations are done, so that another
    // process does not run a step again (and in parallel with transactional
    // migrations on the same tables) before its version update is committed.
    const concurrentStepsRun = new Set<number>();
    let concurrentLock: ConcurrentMigrationLock | undefined;
    try {
      for (;;) {
        const pending = await runTx(db, async tx => {
          // Acquire advisory lock to prevent concurrent migrations from racing.
          // This can happen during rolling deployments when multiple pods start
          // up simultaneously. The lock auto-releases when the transaction ends.
          const lockName = `migrate-schema:${schemaName}`;
          await tx`SELECT pg_advisory_xact_lock(hashtext(${lockName}))`;

          let versions = await ensureVersionHistory(tx, schemaName);

          if (codeVersion < versions.minSafeVersion) {
            throw new Error(
              `Cannot run ${debugName} at schema v${codeVersion} because rollback limit is v${versions.minSafeVersion}`,
            );
          }

          if (versions.dataVersion > codeVersion) {
            log.info?.(
              `Data is at v${versions.dataVersion}. Resetting to v${codeVersion}`,
            );
            await updateVersionHistory(
              log,
              tx,
              schemaName,
              versions,
              codeVersion,
            );
            return undefined;
          }

          if (versions.dataVersion === codeVersion) {
            return undefined;
          }

          // For an empty database (v0), only run the setup migration.
          const setup = versions.dataVersion === 0;
          const migrations = setup
            ? ([[codeVersion, setupMigration]] as const)
            : versionMigrations;

          for (const [dest, migration] of migrations) {
            if (versions.dataVersion < dest) {
              if (
                !setup &&
                migration.migrateSchemaConcurrently &&
                versions.schemaVersion < dest &&
                !concurrentStepsRun.has(dest)
              ) {
                // Commit the migrations so far, and run the concurrent step
                // outside of the transaction.
                return {dest, migrate: migration.migrateSchemaConcurrently};
              }
              log.info?.(
                `Migrating schema from v${versions.dataVersion} to v${dest}`,
              );
              void log.flush();
              versions = await runMigration(
                log,
                schemaName,
                tx,
                versions,
                dest,
                migration,
              );
            }
          }
          return undefined;
        });

        if (pending === undefined) {
          break;
        }
        concurrentLock ??= await ConcurrentMigrationLock.acquire(
          log,
          schemaName,
          db,
        );
        await concurrentLock.run(pending.dest, pending.migrate);
        concurrentStepsRun.add(pending.dest);
      }
    } finally {
      await concurrentLock?.release();
    }

    log.info?.(`Running ${debugName} at schema v${codeVersion}`);
  } catch (e) {
    if (e instanceof AbortError) {
      // AbortErrors (e.g. AutoResetSignal) are not failures. They are the
      // expected mechanism for signaling that the schema is not initialized
      // (or otherwise needs a reset) so that the caller can backtrack and
      // resync. Logging them at `error` would trip error-based alerting for a
      // normal, self-healing path.
      log.warn?.('Schema requires reset; resync will follow', e);
    } else {
      log.error?.('Error in ensureSchemaMigrated', e);
    }
    throw e;
  } finally {
    void log.flush();
  }
}

function sorted(
  incrementalMigrationMap: IncrementalMigrationMap,
): [number, Migration][] {
  const versionMigrations: [number, Migration][] = [];
  for (const [v, m] of Object.entries(incrementalMigrationMap)) {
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

// Exposed for tests.
export async function createVersionHistoryTable(
  sql: postgres.Sql,
  schemaName: string,
) {
  // Note: The `lock` column transparently ensures that at most one row exists.
  await sql`
    CREATE SCHEMA IF NOT EXISTS ${sql(schemaName)};
    CREATE TABLE IF NOT EXISTS ${sql(schemaName)}."versionHistory" (
      "dataVersion" int NOT NULL,
      "schemaVersion" int NOT NULL,
      "minSafeVersion" int NOT NULL,

      lock char(1) NOT NULL CONSTRAINT DF_schema_meta_lock DEFAULT 'v',
      CONSTRAINT PK_schema_meta_lock PRIMARY KEY (lock),
      CONSTRAINT CK_schema_meta_lock CHECK (lock='v')
    );`.simple();
}

async function ensureVersionHistory(
  sql: postgres.Sql,
  schemaName: string,
): Promise<VersionHistory> {
  return must(await getVersionHistory(sql, schemaName, true));
}

export async function getVersionHistory(
  sql: postgres.Sql,
  schemaName: string,
  create = false,
): Promise<VersionHistory | null> {
  const exists = await sql`
  SELECT nspname, relname FROM pg_class
    JOIN pg_namespace ON relnamespace = pg_namespace.oid
    WHERE nspname = ${schemaName} AND relname = ${'versionHistory'}`;

  if (exists.length === 0) {
    if (create) {
      await createVersionHistoryTable(sql, schemaName);
    } else {
      return null;
    }
  }
  const rows = await sql`
    SELECT "dataVersion", "schemaVersion", "minSafeVersion"
       FROM ${sql(schemaName)}."versionHistory"`;

  if (rows.length === 0) {
    return create
      ? {schemaVersion: 0, dataVersion: 0, minSafeVersion: 0}
      : null;
  }
  return v.parse(rows[0], versionHistory);
}

async function updateVersionHistory(
  log: LogContext,
  sql: postgres.Sql,
  schemaName: string,
  prev: VersionHistory,
  newVersion: number,
  minSafeVersion?: number,
): Promise<VersionHistory> {
  assert(newVersion > 0, 'newVersion must be positive');
  const versions = {
    dataVersion: newVersion,
    // The schemaVersion never moves backwards.
    schemaVersion: Math.max(newVersion, prev.schemaVersion),
    minSafeVersion: getMinSafeVersion(log, prev, minSafeVersion),
  } satisfies VersionHistory;

  await sql`
    INSERT INTO ${sql(schemaName)}."versionHistory" ${sql(versions)}
      ON CONFLICT (lock) DO UPDATE SET ${sql(versions)}
  `;
  return versions;
}

async function runMigration(
  log: LogContext,
  schemaName: string,
  tx: PostgresTransaction,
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
    schemaName,
    versions,
    destinationVersion,
    migration.minSafeVersion,
  );
}

// How often a process waiting for another to finish a concurrent migration
// step checks whether it has.
const CONCURRENT_LOCK_POLL_INTERVAL_MS = 1000;

// How long ending the client of the concurrent migration lock may wait for its
// connection to close cleanly before destroying it, so that startup cannot
// hang on it. The connection is idle by then, as the lock has been released.
const CLIENT_END_TIMEOUT_SECONDS = 5;

type ReservedDB = Awaited<ReturnType<PostgresDB['reserve']>>;

class ConcurrentMigrationLock {
  readonly #lc: LogContext;
  readonly #schemaName: string;
  readonly #client: PostgresDB | undefined;
  readonly #sql: ReservedDB;

  /**
   * Opens a connection for running concurrent steps of migrations of
   * `schemaName`, and acquires the session-level advisory lock that
   * serializes them across processes, waiting for any other process holding
   * it to release it.
   *
   * The connection is that of a {@link keepaliveClient} of `db`, as the socket
   * inactivity watchdog of `db` would reset a connection running a concurrent
   * index build, which sends nothing until it is done. For a `db` not created
   * by pgClient() (e.g. in tests), a connection of `db` itself is reserved,
   * leaving one fewer for the migration transactions.
   */
  static async acquire(
    lc: LogContext,
    schemaName: string,
    db: PostgresDB,
  ): Promise<ConcurrentMigrationLock> {
    const client = keepaliveClient(db, 'migrator');
    // The reserved connection of `db` is held until the migrations are done,
    // so the migration transactions need another one.
    assert(
      client || db.options.max > 1,
      `Migrating ${schemaName} with concurrent schema changes requires a client created by pgClient(), or one with more than one connection`,
    );
    let sql: ReservedDB | undefined;
    try {
      sql = await (client ?? db).reserve();
      // Note: The lock is polled for rather than waited on. A backend waiting
      // in pg_advisory_lock() does so with a snapshot, and a concurrent index
      // build by the lock's holder waits for every older snapshot, which
      // would deadlock.
      for (let i = 0; ; i++) {
        const [{locked}] = await sql<{locked: boolean}[]>`
          SELECT pg_try_advisory_lock(hashtext(${lockName(schemaName)})) AS locked`;
        if (locked) {
          break;
        }
        if (i % 60 === 0) {
          lc.info?.(
            `Waiting for another process to finish migrating ${schemaName}`,
          );
        }
        await sleep(CONCURRENT_LOCK_POLL_INTERVAL_MS);
      }
    } catch (e) {
      sql?.release();
      void client?.end({timeout: CLIENT_END_TIMEOUT_SECONDS}).catch(() => {});
      throw e;
    }
    return new ConcurrentMigrationLock(lc, schemaName, client, sql);
  }

  private constructor(
    lc: LogContext,
    schemaName: string,
    client: PostgresDB | undefined,
    sql: ReservedDB,
  ) {
    this.#lc = lc;
    this.#schemaName = schemaName;
    this.#client = client;
    this.#sql = sql;
  }

  /** Runs the concurrent step of the migration to `dest`, if still needed. */
  async run(dest: number, migrate: ConcurrentOperations): Promise<void> {
    const lc = this.#lc;
    const sql = this.#sql;

    // Another process may have applied it (and committed the version update)
    // while this one waited for the lock.
    const versions = await getVersionHistory(sql, this.#schemaName);
    if (versions && versions.schemaVersion >= dest) {
      lc.info?.(`Concurrent schema changes for v${dest} already applied`);
      return;
    }
    lc.info?.(`Running concurrent schema changes for v${dest}`);
    void lc.flush();
    const start = Date.now();
    // As in runTx(), override any statement_timeout set by the provider.
    await sql`SET statement_timeout = 0`;
    try {
      await migrate(lc, sql);
    } finally {
      await sql`RESET statement_timeout`;
    }
    lc.info?.(
      `Finished concurrent schema changes for v${dest} in ${Date.now() - start} ms`,
    );
  }

  async release(): Promise<void> {
    try {
      await this.#sql`SELECT pg_advisory_unlock(hashtext(${lockName(this.#schemaName)}))`;
    } catch (e) {
      // The lock is released with the session if the connection was lost.
      this.#lc.warn?.(`Could not release the concurrent migration lock`, e);
    } finally {
      this.#sql.release();
      await this.#client
        ?.end({timeout: CLIENT_END_TIMEOUT_SECONDS})
        .catch(() => {});
    }
  }
}

function lockName(schemaName: string) {
  return `migrate-schema-concurrently:${schemaName}`;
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
