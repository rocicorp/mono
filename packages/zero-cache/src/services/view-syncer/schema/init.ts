import type {LogContext} from '@rocicorp/logger';
import type {PendingQuery, Row} from 'postgres';
import {assert} from '../../../../../shared/src/asserts.ts';
import {
  runSchemaMigrations,
  type IncrementalMigrationMap,
  type Migration,
} from '../../../db/migration.ts';
import type {PostgresDB} from '../../../types/pg.ts';
import {cvrSchema, type ShardID} from '../../../types/shards.ts';
import {createRowsVersionTable, setupCVRTables} from './cvr.ts';

// How long dropInvalidIndex() may wait for an exclusive lock on the table,
// during which it blocks other reads and writes of it.
const DROP_INDEX_LOCK_TIMEOUT = '5s';

/**
 * Drops an invalid index, which no query uses.
 *
 * DROP INDEX CONCURRENTLY fails on a database with the DDL event triggers of
 * an upstream shard set up by a zero-cache before 1.14.0 (change-source v45),
 * until the change-source upgrades them. A plain DROP INDEX is used instead
 * then. It takes an exclusive lock on the table, but only briefly, as the
 * index is not used, and gives up after DROP_INDEX_LOCK_TIMEOUT (failing the
 * migration, which is retried).
 */
async function dropInvalidIndex(
  lc: LogContext,
  sql: PostgresDB,
  schema: string,
  index: string,
) {
  try {
    await sql`DROP INDEX CONCURRENTLY ${sql(schema)}.${sql(index)}`.simple();
  } catch (e) {
    lc.warn?.(
      `DROP INDEX CONCURRENTLY of ${index} failed. Dropping it with a lock.`,
      e,
    );
    await sql.unsafe(`SET lock_timeout = '${DROP_INDEX_LOCK_TIMEOUT}'`);
    try {
      await sql`DROP INDEX ${sql(schema)}.${sql(index)}`;
    } finally {
      await sql`RESET lock_timeout`;
    }
  }
}

export async function initViewSyncerSchema(
  log: LogContext,
  db: PostgresDB,
  shard: ShardID,
): Promise<void> {
  const schema = cvrSchema(shard);

  const setupMigration: Migration = {
    migrateSchema: (lc, tx) => setupCVRTables(lc, tx, shard),
    minSafeVersion: 1,
  };

  const migrateV1toV2: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`ALTER TABLE ${tx(schema)}.instances ADD "replicaVersion" TEXT`;
    },
  };

  const migrateV2ToV3: Migration = {
    migrateSchema: async (_, tx) => {
      await tx.unsafe(createRowsVersionTable(shard));
    },

    /** Populates the cvr.rowsVersion table with versions from cvr.instances. */
    migrateData: async (lc, tx) => {
      const pending: PendingQuery<Row[]>[] = [];
      for await (const versions of tx<
        {clientGroupID: string; version: string}[]
      >`
      SELECT "clientGroupID", "version" FROM ${tx(schema)}.instances`.cursor(
        5000,
      )) {
        for (const version of versions) {
          pending.push(
            tx`INSERT INTO ${tx(schema)}."rowsVersion" ${tx(version)} 
               ON CONFLICT ("clientGroupID")
               DO UPDATE SET ${tx(version)}`.execute(),
          );
        }
      }
      lc.info?.(`initializing rowsVersion for ${pending.length} cvrs`);
      await Promise.all(pending);
    },
  };

  const migrateV3ToV4: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`ALTER TABLE ${tx(schema)}.instances ADD "owner" TEXT`;
      await tx`ALTER TABLE ${tx(schema)}.instances ADD "grantedAt" TIMESTAMPTZ`;
    },
  };

  const migrateV5ToV6: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`
      ALTER TABLE ${tx(schema)}."rows"
        DROP CONSTRAINT fk_rows_client_group`;
      await tx`
      ALTER TABLE ${tx(schema)}."rowsVersion"
        DROP CONSTRAINT fk_rows_version_client_group`;
    },
  };

  const migrateV6ToV7: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`ALTER TABLE ${tx(schema)}.desires ADD "expiresAt" TIMESTAMPTZ`;
      await tx`ALTER TABLE ${tx(
        schema,
      )}.desires ADD "inactivatedAt" TIMESTAMPTZ`;
      await tx`ALTER TABLE ${tx(schema)}.desires ADD "ttl" INTERVAL`;

      await tx`CREATE INDEX desires_expires_at ON ${tx(
        schema,
      )}.desires ("expiresAt")`;
      await tx`CREATE INDEX desires_inactivated_at ON ${tx(
        schema,
      )}.desires ("inactivatedAt")`;
    },
  };

  const migrateV7ToV8: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`ALTER TABLE ${tx(
        schema,
      )}."desires" DROP CONSTRAINT fk_desires_client`;
    },
  };

  const migrateV8ToV9: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`ALTER TABLE ${tx(schema)}.instances ADD "clientSchema" JSONB`;
    },
  };

  const migrateV9ToV10: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`ALTER TABLE ${tx(schema)}.queries ADD "queryName" TEXT`;
      await tx`ALTER TABLE ${tx(schema)}.queries ADD "queryArgs" JSONB`;
      await tx`ALTER TABLE ${tx(schema)}.queries ALTER COLUMN "clientAST" DROP NOT NULL`;
    },
  };

  const migrateV10ToV11: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`DROP INDEX IF EXISTS ${tx(schema)}.desires_expires_at`;
      await tx`ALTER TABLE ${tx(schema)}.desires DROP COLUMN "expiresAt"`;
      await tx`DROP INDEX IF EXISTS ${tx(schema)}.client_patch_version`;
      await tx`ALTER TABLE ${tx(schema)}.clients DROP COLUMN "patchVersion"`;
      await tx`ALTER TABLE ${tx(schema)}.clients DROP COLUMN "deleted"`;
    },
  };

  const migratedV11ToV12: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`ALTER TABLE ${tx(schema)}.queries ALTER COLUMN "queryArgs" TYPE JSON USING "queryArgs"::JSON`;
    },
  };

  const migratedV12ToV13: Migration = {
    migrateSchema: async (_, tx) => {
      await tx`ALTER TABLE ${tx(schema)}.instances ADD COLUMN "ttlClock" DOUBLE PRECISION NOT NULL DEFAULT 0`;
    },
  };

  const migratedV13ToV14: Migration = {
    migrateSchema: async (_, sql) => {
      await sql`
        CREATE INDEX instances_last_active ON ${sql(schema)}.instances ("lastActive");
      `;

      // Update / add foreign key constraints to cascade deletes.
      for (const [table, reference] of [
        ['clients', 'instances'],
        ['queries', 'instances'],
        ['rows', 'rowsVersion'],
      ] as [string, string][]) {
        const constraint = sql(`fk_${table}_client_group`);
        await sql`
          ALTER TABLE ${sql(schema)}.${sql(table)} DROP CONSTRAINT IF EXISTS ${constraint}`;
        await sql`
          ALTER TABLE ${sql(schema)}.${sql(table)} ADD CONSTRAINT ${constraint}
            FOREIGN KEY("clientGroupID")
            REFERENCES ${sql(schema)}.${sql(reference)} ("clientGroupID")
            ON DELETE CASCADE;
        `;
      }
    },
  };

  const migratedV14ToV15: Migration = {
    migrateSchema: async (_, sql) => {
      // Add new columns for storing inactivatedAt and ttl in milliseconds.
      // This avoids postgres.js type conversion issues with TIMESTAMPTZ and INTERVAL.
      await sql`ALTER TABLE ${sql(schema)}.desires 
        ADD COLUMN "inactivatedAtMs" DOUBLE PRECISION`;
      await sql`ALTER TABLE ${sql(schema)}.desires 
        ADD COLUMN "ttlMs" DOUBLE PRECISION`;
    },
    // Migrate existing data: convert TIMESTAMPTZ to milliseconds for inactivatedAt
    // and INTERVAL to milliseconds for ttl
    // Note: EXTRACT(EPOCH FROM NULL) returns NULL, so NULL values are preserved
    migrateData: async (lc, sql) => {
      lc.info?.(
        'Migrating desires.inactivatedAt to inactivatedAtMs and ttl to ttlMs',
      );
      await sql`
        UPDATE ${sql(schema)}.desires
        SET "inactivatedAtMs" = EXTRACT(EPOCH FROM "inactivatedAt") * 1000,
            "ttlMs" = EXTRACT(EPOCH FROM "ttl") * 1000
      `;
    },
  };

  const migratedV15ToV16: Migration = {
    migrateSchema: async (_, sql) => {
      await sql`ALTER TABLE ${sql(schema)}.instances ADD COLUMN "profileID" TEXT`;
      await sql`ALTER TABLE ${sql(schema)}.instances ADD COLUMN "deleted" BOOL DEFAULT FALSE`;

      // Recreate the instances_last_active index to exclude tombstones
      await sql`
        DROP INDEX IF EXISTS ${sql(schema)}.instances_last_active`;
      await sql`
        CREATE INDEX instances_last_active ON ${sql(schema)}.instances ("lastActive")
          WHERE NOT "deleted"`;
      await sql`
        CREATE INDEX tombstones_last_active ON ${sql(schema)}.instances ("lastActive")
          WHERE "deleted"`;
      await sql`
        CREATE INDEX profile_ids_last_active ON ${sql(schema)}.instances ("lastActive", "profileID")
          WHERE "profileID" IS NOT NULL`;
    },

    // Backfill profileIDs to the `cg${clientGroupID}`, as is done for
    // client groups from old zero-clients that don't send a profileID.
    migrateData: async (lc, sql) => {
      lc.info?.('Backfilling instance.profileIDs');
      await sql`
        UPDATE ${sql(schema)}.instances
        SET "profileID" = 'cg' || "clientGroupID"
        WHERE "profileID" IS NULL
      `;
    },
  };

  const migratedV16ToV17: Migration = {
    migrateSchema: async (_, sql) => {
      await sql`ALTER TABLE ${sql(schema)}.queries ADD COLUMN "rowSetSignature" TEXT`;
    },
  };

  const migratedV17ToV18: Migration = {
    migrateSchema: async (_, sql) => {
      await sql`ALTER TABLE ${sql(schema)}.instances ADD COLUMN "pinnedUser" JSONB`;
    },
  };

  const migratedV18ToV19: Migration = {
    migrateSchema: async (_, sql) => {
      await sql`ALTER TABLE ${sql(schema)}.instances ALTER COLUMN "ttlClock" SET DEFAULT 0`;
    },
  };

  const migratedV19ToV20: Migration = {
    migrateSchemaConcurrently: async (lc, sql) => {
      const isValid = async (index: string) => {
        const result = await sql<{valid: boolean}[]>`
          SELECT i.indisvalid AS valid FROM pg_index i
            JOIN pg_class c ON c.oid = i.indexrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ${schema} AND c.relname = ${index}`;
        return result.length ? result[0].valid : undefined;
      };

      // Catchup patches read the changes of one client group, with
      // "clientGroupID" = $1 AND "patchVersion" > $2 AND "patchVersion" <= $3.
      // Indexes on "patchVersion" alone made them read the changes of every
      // client group in the range.
      for (const [table, index] of [
        ['rows', 'row_client_group_patch_version'],
        ['queries', 'queries_client_group_patch_version'],
        ['desires', 'desires_client_group_patch_version'],
      ]) {
        const valid = await isValid(index);
        if (valid === false) {
          // An interrupted concurrent build (e.g. of an earlier attempt, or of
          // an index created by hand) leaves an invalid index behind, which
          // CREATE INDEX CONCURRENTLY IF NOT EXISTS would skip over.
          lc.info?.(`Dropping invalid index ${index}`);
          await dropInvalidIndex(lc, sql, schema, index);
        }
        if (valid !== true) {
          lc.info?.(`Creating index ${index}`);
          await sql`
            CREATE INDEX CONCURRENTLY IF NOT EXISTS ${sql(index)}
              ON ${sql(schema)}.${sql(table)} ("clientGroupID", "patchVersion")`.simple();
        }
        assert(
          await isValid(index),
          `Index ${index} is not valid after it was created`,
        );
      }

      // Indexes that no query needs, but that every update of their (non-HOT
      // updated) tables pays for:
      // - The "patchVersion" indexes, superseded by the ones above.
      // - row_ref_counts, a GIN index on rows."refCounts", which no query
      //   uses to its advantage: the catchup filter on "refCounts" is a
      //   negation, and the inspector's row count reads the rows of one
      //   client group by its primary key.
      // - desires_inactivated_at, on a deprecated column that no query
      //   filters on.
      //
      // Dropping them is best effort, as they are harmless other than the cost
      // of maintaining them: DROP INDEX CONCURRENTLY fails if the database has
      // the DDL event triggers of an upstream shard set up by a version of
      // zero-cache that emits a ddlStart for DROP INDEX.
      for (const index of [
        'row_patch_version',
        'queries_patch_version',
        'desires_patch_version',
        'row_ref_counts',
        'desires_inactivated_at',
      ]) {
        try {
          await sql`
            DROP INDEX CONCURRENTLY IF EXISTS ${sql(schema)}.${sql(index)}`.simple();
        } catch (e) {
          lc.warn?.(
            `Could not drop unneeded index ${index}. It can be dropped manually.`,
            e,
          );
        }
      }
    },
  };

  const schemaVersionMigrationMap: IncrementalMigrationMap = {
    2: migrateV1toV2,
    3: migrateV2ToV3,
    4: migrateV3ToV4,
    // v5 enables asynchronous row-record flushing, and thus relies on
    // the logic that updates and checks the rowsVersion table in v3.
    5: {minSafeVersion: 3},
    6: migrateV5ToV6,
    7: migrateV6ToV7,
    8: migrateV7ToV8,
    9: migrateV8ToV9,
    // v10 adds queryName and queryArgs to the queries table to support
    // custom queries. clientAST is now optional to support migrating
    // off client queries.
    10: migrateV9ToV10,
    // V11 removes the deprecated queries."expiresAt", clients."patchVersion",
    // clients."deleted" columns.
    11: migrateV10ToV11,
    12: migratedV11ToV12,
    // V13 adds instances."ttlClock"
    13: migratedV12ToV13,
    // V14 adds an index on instances."lastActive" and a FK constraint
    // from rows."clientGroupID" to rowsVersion."clientGroupID" for
    // garbage collection
    14: migratedV13ToV14,
    // V15 adds desires."inactivatedAtTTLClock" to store TTLClock values
    // directly as DOUBLE PRECISION, avoiding postgres.js TIMESTAMPTZ
    // type conversion issues
    15: migratedV14ToV15,
    // V16 adds instances."profileID" and a corresponding index for estimating
    // active user counts more accurately for apps that use memstore.
    16: migratedV15ToV16,
    // V17 adds queries."rowSetSignature" — XOR'd hash of row IDs attached to
    // each query, used to detect drift on re-hydration of queries containing
    // the Cap operator.
    17: migratedV16ToV17,
    // V18 adds instances."pinnedUser", the user of the client group's first
    // validated connection, so that the group stays pinned to that user
    // across view-syncer restarts. NULL for existing groups until their next
    // validated connection.
    18: migratedV17ToV18,
    // V19 sets the default of instances."ttlClock" to 0. A CVR set up by
    // zero-cache 0.22 to 0.24 created the column without a default, unlike
    // one upgraded through V13 or set up later.
    19: migratedV18ToV19,
    // V20 replaces the "patchVersion" indexes of rows, queries, and desires
    // with ones on ("clientGroupID", "patchVersion"), which catchup patches
    // use to read the changes of one client group rather than those of all of
    // them, and drops the unused rows."refCounts" and desires."inactivatedAt"
    // indexes. Indexes are built and dropped concurrently so as not to block
    // CVR flushes.
    20: migratedV19ToV20,
  };

  await runSchemaMigrations(
    log,
    'view-syncer',
    cvrSchema(shard),
    db,
    setupMigration,
    schemaVersionMigrationMap,
  );
}
