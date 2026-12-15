import type {LogContext} from '@rocicorp/logger';
import {assert} from '../../../../../../shared/src/asserts.ts';
import * as v from '../../../../../../shared/src/valita.ts';
import {
  runSchemaMigrations,
  type IncrementalMigrationMap,
  type Migration,
} from '../../../../db/migration.ts';
import type {PostgresDB} from '../../../../types/pg.ts';
import {upstreamSchema, type ShardConfig} from '../../../../types/shards.ts';
import {id} from '../../../../types/sql.ts';
import {AutoResetSignal} from '../../../change-streamer/schema/tables.ts';
import {getPublicationInfo, publishedSchema} from './published.ts';
import * as ReplicaStage from './replica-stage-enum.ts';
import {
  getMutationsTableDefinition,
  legacyReplicationSlot,
  metadataPublicationName,
  replicaIdentitiesForTablesWithoutPrimaryKeys,
  setupTablesAndReplication,
  setupTriggers,
} from './shard.ts';

/**
 * The rollback limit once `replicas."epoch"` is TEXT: servers before v1.13
 * (at most v33) fail to parse a TEXT epoch, whereas every v1.13 server (v40
 * with the partial-index triggers off, v41 with them on) reads either type.
 */
const EPOCH_TEXT_MIN_SAFE_VERSION = 40;

/**
 * Ensures that a shard is set up for initial sync.
 */
export async function ensureShardSchema(
  lc: LogContext,
  db: PostgresDB,
  shard: ShardConfig,
  installPartialIndexTriggers = true,
): Promise<void> {
  const initialSetup: Migration = {
    migrateSchema: (lc, tx) =>
      setupTablesAndReplication(lc, tx, shard, installPartialIndexTriggers),
    // A new shard skips the incremental migrations, but is created with the
    // TEXT epoch of v43.
    minSafeVersion: EPOCH_TEXT_MIN_SAFE_VERSION,
  };
  await runSchemaMigrations(
    lc,
    `upstream-shard-${shard.appID}`,
    upstreamSchema(shard),
    db,
    initialSetup,
    // The incremental migration of any existing replicas will be replaced by
    // the incoming replica being synced, so the replicaVersion here is
    // unnecessary.
    getIncrementalMigrations(shard, installPartialIndexTriggers),
  );
}

function getIncrementalMigrations(
  shard: ShardConfig,
  installPartialIndexTriggers: boolean,
): IncrementalMigrationMap {
  const shardConfigTable = `${upstreamSchema(shard)}.shardConfig`;

  return {
    6: {
      migrateSchema: () => {
        throw new AutoResetSignal('resetting to upgrade shard schema');
      },
    },

    // v7: Updates the DDL event trigger protocol to v2, and adds support for
    //     ALTER SCHEMA x RENAME TO y
    //     (migration logic subsumbed by v23)

    // v8: Adds support for non-disruptive resyncs, which tracks multiple
    //     replicas with different slot names.
    8: {
      migrateSchema: async (lc, sql) => {
        const legacyShardConfigSchema = v.object({
          replicaVersion: v.string().nullable(),
          initialSchema: publishedSchema.nullable(),
        });
        const result = await sql`
          SELECT "replicaVersion", "initialSchema" FROM ${sql(shardConfigTable)}`;
        assert(
          result.length === 1,
          () => `Expected exactly one shardConfig row, got ${result.length}`,
        );
        const {replicaVersion, initialSchema} = v.parse(
          result[0],
          legacyShardConfigSchema,
          'passthrough',
        );

        await Promise.all([
          sql`
          CREATE TABLE ${sql(upstreamSchema(shard))}.replicas (
            "slot"          TEXT PRIMARY KEY,
            "version"       TEXT NOT NULL,
            "initialSchema" JSON NOT NULL
          );
          `,
          sql`
          INSERT INTO ${sql(upstreamSchema(shard))}.replicas ${sql({
            slot: legacyReplicationSlot(shard),
            version: replicaVersion,
            initialSchema,
          })}
          `,
          sql`
          ALTER TABLE ${sql(shardConfigTable)} DROP "replicaVersion", DROP "initialSchema"
          `,
        ]);
        lc.info?.(`Upgraded schema to support non-disruptive resyncs`);
      },
    },

    // v9: Fixes field ordering of compound indexes. This incremental migration
    // only fixes indexes resulting from new schema changes. A full resync is
    // required to fix existing indexes.
    //
    // The migration has been subsumed by the identical logic for migrating
    // to v12 (i.e. a trigger upgrade).

    // Adds the `mutations` table used to track mutation results.
    10: {
      migrateSchema: async (lc, sql) => {
        await sql.unsafe(/*sql*/ `
          ${getMutationsTableDefinition(upstreamSchema(shard))}
          ALTER PUBLICATION ${id(metadataPublicationName(shard.appID, shard.shardNum))} ADD TABLE ${id(upstreamSchema(shard))}."mutations";
        `);
        lc.info?.('Upgraded schema with new mutations table');
      },
    },

    // v11: Formerly dropped the schemaVersions table, but restored in the v13
    // migration for rollback safety.

    // v12: Upgrade DDL trigger to query schemaOID, needed information for auto-backfill.
    // (subsumed by v14)

    // Recreates the legacy schemaVersions table that was prematurely dropped
    // in the (former) v11 migration. It needs to remain present for at least one
    // release in order to be rollback safe.
    //
    // TODO: Drop the table once a release that no longer reads the table has
    // been rolled out.
    13: {
      migrateSchema: async (_, sql) => {
        await sql`
          CREATE TABLE IF NOT EXISTS ${sql(upstreamSchema(shard))}."schemaVersions" (
            "minSupportedVersion" INT4,
            "maxSupportedVersion" INT4,
            "lock" BOOL PRIMARY KEY DEFAULT true CHECK (lock)
        );`;
        await sql`
          INSERT INTO ${sql(upstreamSchema(shard))}."schemaVersions" 
            ("lock", "minSupportedVersion", "maxSupportedVersion")
            VALUES (true, 1, 1)
            ON CONFLICT DO NOTHING;
        `;
      },
    },

    // v14: Upgrade DDL trigger to log more info to PG logs.
    // (subsumed by v16)

    // Add initialSyncContext column to replicas table.
    15: {
      migrateSchema: async (_, sql) => {
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas
            ADD COLUMN "initialSyncContext" JSON,
            ADD COLUMN "subscriberContext" JSON
        `;
      },
    },

    // v16: Upgrade DDL trigger to fire on all ALTER TABLE statements
    // to catch the *removal* of a table from the published set.
    // v17 (1.0.0): Upgrade DDL triggers to support the COMMENT ON PUBLICATION hook for
    // working around the lack of event trigger support for PUBLICATION
    // changes in supabase.
    // This also adds forwards-compatible support for hierarchical logical
    // message prefixes and unknown ddl event types.
    // v18: Pure refactoring of event trigger code.
    // v19 (1.4.0): Correctly handle concurrently issued DDL statements.
    // v20 (1.4.0): Handle nested DDL triggers
    // v21 (1.5.0): Handle cross-transaction DDL operations (i.e. concurrent
    // index operations), and support manual invocation of update_schemas().

    22: {
      migrateSchema: async (_, sql) => {
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas 
            ALTER "initialSchema" DROP NOT NULL;
        `;
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas 
            DROP CONSTRAINT replicas_pkey;
        `;
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas 
            ADD COLUMN id TEXT PRIMARY KEY DEFAULT replace(gen_random_uuid()::text, '-', '');
        `;
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas 
            ADD COLUMN rank BIGSERIAL;
        `;
      },
    },

    // v23 (1.6.0): Event triggers: Handle the case where current_query()
    // returns NULL. Add more logging to debug unexpected messages
    23: {
      migrateSchema: async (lc, sql) => {
        const [{publications}] = await sql<{publications: string[]}[]>`
          SELECT publications FROM ${sql(shardConfigTable)}`;
        await setupTriggers(lc, sql, {...shard, publications});
        lc.info?.(`Upgraded DDL event triggers`);
      },
    },

    // v24 (1.10.0):
    // - adds the "backupPath" column for per-replica backups.
    // - adds the "generation" column to replace "version".
    24: {
      migrateSchema: async (_, sql) => {
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas 
            ADD COLUMN "backupPath" TEXT;
        `;
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas 
            ADD COLUMN "generation" TEXT;
        `;
      },

      migrateData: async (_, sql) => {
        // Backfill the "generation" column to eventually replace "version"
        await sql`
          UPDATE ${sql(upstreamSchema(shard))}.replicas SET "generation" = "version";
        `;
      },
    },

    // v25 (1.10.0):
    // - adds the "backupV5" column to signal the current semantics
    //   of the replication slot's confirmed_flush_lsn with respect to what
    //   has been backed up.
    25: {
      migrateSchema: async (_, sql) => {
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas 
            ADD COLUMN "backupV5" BOOL DEFAULT false;
        `;
      },
    },

    // v27 (1.11.0):
    // - make `generation` NOT NULL and stop reading `version`
    27: {
      migrateSchema: async (_, sql) => {
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas ALTER "generation" SET NOT NULL;
        `;
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas ALTER "version" DROP NOT NULL;
        `;
      },
    },

    28: {
      migrateSchema: async (_, sql) => {
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas ADD "epoch" INT4 DEFAULT 0;
        `;
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas ADD "stage" INT4 DEFAULT 0;  -- ReplicaStage.InitialSync
        `;

        const metapub = metadataPublicationName(shard.appID, shard.shardNum);
        await sql`
          ALTER PUBLICATION ${sql(metapub)} ADD TABLE ${sql(upstreamSchema(shard))}.replicas (id);
        `;
        // Make sure supabase gets the ALTER PUBLICATION change
        await sql`
          SELECT ${sql(upstreamSchema(shard))}.update_schemas();
        `;
      },

      migrateData: async (_, sql) => {
        await sql`
          UPDATE ${sql(upstreamSchema(shard))}.replicas SET "stage" = ${ReplicaStage.Replicate}
            WHERE "subscriberContext" IS NOT NULL;
        `;
      },
    },

    // v30: Adds the "pgChangeLog" column, which records whether the
    // replication-manager that took over a replica's slot acks it only after
    // storing transactions in the PG change log (RMv1.5), in which case a
    // slot position past the change log's head reflects acked keepalives
    // rather than missing transactions.
    //
    // The column defaults to false (i.e. unknown), so that a slot is assumed
    // to be possibly ahead of the change log until it is taken over by a
    // replication-manager that sets it. Existing replicas that have been taken
    // over are backfilled as true (see migrateData). Note that a replication-manager that
    // predates this column does not reset it when taking over a slot, so
    // once the column is set, RMv2 (in which acks are not gated on the PG
    // change log) must run at least this version.
    30: {
      migrateSchema: async (_, sql) => {
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas 
            ADD COLUMN IF NOT EXISTS "pgChangeLog" BOOL DEFAULT false;
        `;
      },

      // Existing replicas whose slots have been taken over (i.e. that have a
      // subscriberContext) were acked by RMv1 or RMv1.5, which store
      // transactions in the PG change log before acking them. This assumes
      // that no RMv2 is running when the migration is run. Replicas that have
      // not been taken over (e.g. fork destinations) remain unknown, as their
      // slots have not been acked.
      migrateData: async (_, sql) => {
        await sql`
          UPDATE ${sql(upstreamSchema(shard))}.replicas SET "pgChangeLog" = true
            WHERE "subscriberContext" IS NOT NULL;
        `;
      },
    },

    // v32: Upgrade the DDL event functions to include the shard's event
    // secret in every ddl event, and install the secret.
    // Superseded by v40.

    // v34: Upgrade the DDL event functions to classify a column as an array
    // only if its type is the array type of its element, and to report
    // deferrable unique constraints as non-unique.
    // Superseded by v40.

    // v36: Upgrade the DDL event triggers to fire for CREATE TABLE AS and
    // SELECT INTO.
    // Superseded by v40.

    // v37: Upgrade the DDL event functions to report the partitions of a
    // partitioned table.
    // Superseded by v40.

    // v38: Upgrade the DDL event triggers to fire for the commands that drop
    // the columns of a table with CASCADE, such as DROP TYPE.
    // Superseded by v40.

    // v39: Upgrade the DDL event functions to report a unique index as not
    // unique when distinct values of its columns are the same on the replica.
    // Superseded by v40.

    // v40: Upgrade the DDL event functions to report no primary key for one
    // with a column that is not published, and set the replica identity of
    // the tables that have such a key.
    40: {
      migrateSchema: async (lc, sql) => {
        const [{publications}] = await sql<{publications: string[]}[]>`
          SELECT publications FROM ${sql(shardConfigTable)}`;
        await setupTriggers(
          lc,
          sql,
          {...shard, publications},
          installPartialIndexTriggers,
        );
        lc.info?.(`Upgraded DDL event triggers`);
        // After the triggers, so that the events of these ALTER TABLEs
        // describe the tables as the upgraded functions do.
        const pubs = await getPublicationInfo(sql, publications);
        await replicaIdentitiesForTablesWithoutPrimaryKeys(pubs)?.apply(
          lc,
          sql,
        );
      },
    },

    // v43: Store epochs as TEXT. Servers since v1.13 read either type, and
    // compare and select the column as TEXT so that their prepared statements
    // survive the change. Altering a column that is already TEXT (i.e. when
    // re-run after a rollback to v1.13) is a no-op.
    43: {
      migrateSchema: async (_, sql) => {
        await sql`
          ALTER TABLE ${sql(upstreamSchema(shard))}.replicas
            ALTER COLUMN "epoch" TYPE TEXT USING "epoch"::text,
            ALTER COLUMN "epoch" SET DEFAULT '0';
        `;
      },
      minSafeVersion: EPOCH_TEXT_MIN_SAFE_VERSION,
    },

    // v45: Upgrade the DDL event functions
    // - (v41) to look up published indexes from their tables, and to find the
    //   types that the replica stores with less precision once rather than
    //   for every indexed column. This is faster on databases with many
    //   indexes. The schema they report is unchanged.
    // - to emit no ddlStart for DROP INDEX, which made DROP INDEX
    //   CONCURRENTLY fail with "must be first action in transaction", and to
    //   report the changes of the concurrent index commands, which release
    //   the DDL lock when they commit internally, only if they can take it
    //   again without waiting, leaving them to the next DDL event otherwise.
    // - to exclude invalid indexes (being built or dropped concurrently, or
    //   whose concurrent build failed) from the published schema, and to
    //   fire for ALTER INDEX (e.g. ATTACH PARTITION, which validates an
    //   index created ON ONLY a partitioned table, and RENAME).
    //
    // (It was v41. It is numbered above v42 and v44, the versions of the
    // conditional upgrade below in the previous release and on main before
    // it, so that it runs for shards at any of these versions, whatever
    // installPartialIndexTriggers is now. Re-running it is harmless as
    // setupTriggers() is idempotent.)
    45: {
      migrateSchema: async (lc, sql) => {
        const [{publications}] = await sql<{publications: string[]}[]>`
          SELECT publications FROM ${sql(shardConfigTable)}`;
        await setupTriggers(
          lc,
          sql,
          {...shard, publications},
          installPartialIndexTriggers,
        );
        lc.info?.(`Upgraded DDL event triggers`);
      },
    },

    // Note: While this is conditional, it always has to be bumped to the last
    // version. (It was v29, v31, v33, v35, v37, v38, v39, v40, v41, v42 and
    // v44, and is re-run for shards at those versions when it is bumped, which
    // is harmless as setupTriggers() is idempotent.)
    ...(installPartialIndexTriggers
      ? {
          // v46: Upgrade the DDL event triggers to include partial indexes in
          // schema snapshots. Note that setupTriggers() also refreshes the
          // stored "publishedSchema" so that the change in format does not
          // manifest as a spurious schema change.
          46: {
            migrateSchema: async (lc, sql) => {
              const [{publications}] = await sql<{publications: string[]}[]>`
                SELECT publications FROM ${sql(shardConfigTable)}`;
              await setupTriggers(lc, sql, {...shard, publications});
              lc.info?.(`Upgraded DDL event triggers`);
            },
          },
        }
      : {}),
  };
}

// Referenced in tests.
export const CURRENT_SCHEMA_VERSION = Object.keys(
  getIncrementalMigrations(
    {
      appID: 'unused',
      shardNum: 0,
      publications: ['foo'],
    },
    true,
  ),
).reduce((prev, curr) => Math.max(prev, parseInt(curr)), 0);
