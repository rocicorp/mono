import {PG_INSUFFICIENT_PRIVILEGE} from '@drdgvhbh/postgres-error-codes';
import type {LogContext} from '@rocicorp/logger';
import {literal} from 'pg-format';
import postgres from 'postgres';
import {assert} from '../../../../../../shared/src/asserts.ts';
import {
  jsonObjectSchema,
  stringify,
  type JSONObject,
} from '../../../../../../shared/src/bigint-json.ts';
import * as v from '../../../../../../shared/src/valita.ts';
import {Default, Full} from '../../../../db/postgres-replica-identity-enum.ts';
import type {PostgresDB, PostgresTransaction} from '../../../../types/pg.ts';
import type {AppID, ShardConfig, ShardID} from '../../../../types/shards.ts';
import {appSchema, check, upstreamSchema} from '../../../../types/shards.ts';
import {id} from '../../../../types/sql.ts';
import {
  createEventTriggerStatements,
  createPublishedSchemaTableStatements,
  getReportedSchema,
  installEventFunctionStatements,
  replicateNewPartialIndexes,
} from './ddl.ts';
import {
  getPublicationInfo,
  publishedSchema,
  type PublicationInfo,
  type PublishedSchema,
} from './published.ts';
import {
  InitialSync,
  replicaStageSchema,
  type ReplicaStage,
} from './replica-stage-enum.ts';
import {validate, validateRelationNames} from './validation.ts';

/**
 * PostgreSQL unquoted identifiers must start with a letter or underscore
 * and contain only letters, digits, and underscores.
 */
const VALID_PUBLICATION_NAME = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

/**
 * Validates that a publication name is a valid PostgreSQL identifier.
 * This provides defense-in-depth against SQL injection when publication
 * names are used in replication commands.
 */
export function validatePublicationName(name: string): void {
  if (!VALID_PUBLICATION_NAME.test(name)) {
    throw new Error(
      `Invalid publication name "${name}". Publication names must start with a letter or underscore ` +
        `and contain only letters, digits, and underscores.`,
    );
  }
  if (name.length > 63) {
    throw new Error(
      `Publication name "${name}" exceeds PostgreSQL's 63-character identifier limit.`,
    );
  }
}

export function internalPublicationPrefix({appID}: AppID) {
  return `_${appID}_`;
}

export function legacyReplicationSlot({appID, shardNum}: ShardID) {
  return `${appID}_${shardNum}`;
}

export function replicationSlotPrefix(shard: ShardID) {
  const {appID, shardNum} = check(shard);
  return `${appID}_${shardNum}_`;
}

/**
 * An expression used to match replication slots in the shard
 * in a Postgres `LIKE` operator.
 */
export function replicationSlotExpression(shard: ShardID) {
  // Underscores have a special meaning in LIKE values
  // so they have to be escaped.
  return `${replicationSlotPrefix(shard)}%`.replaceAll('_', '\\_');
}

function defaultPublicationName(appID: string, shardID: string | number) {
  return `_${appID}_public_${shardID}`;
}

export function metadataPublicationName(
  appID: string,
  shardID: string | number,
) {
  return `_${appID}_metadata_${shardID}`;
}

// The GLOBAL_SETUP must be idempotent as it can be run multiple times for different shards.
function globalSetup(appID: AppID): string {
  const app = id(appSchema(appID));

  return /*sql*/ `
  CREATE SCHEMA IF NOT EXISTS ${app};

  CREATE TABLE IF NOT EXISTS ${app}.permissions (
    "permissions" JSONB,
    "hash"        TEXT,

    -- Ensure that there is only a single row in the table.
    -- Application code can be agnostic to this column, and
    -- simply invoke UPDATE statements on the version columns.
    "lock" BOOL PRIMARY KEY DEFAULT true CHECK (lock)
  );

  CREATE OR REPLACE FUNCTION ${app}.set_permissions_hash()
  RETURNS TRIGGER AS $$
  BEGIN
      -- SHA-256 rather than md5(), which is unavailable on a Postgres
      -- built against OpenSSL in FIPS mode. convert_to() rather than a
      -- ::bytea cast, which parses the text as bytea escape syntax: a
      -- backslash in the JSONB text (from an escaped quote, say) would
      -- then error or hash the wrong bytes.
      NEW.hash = encode(sha256(convert_to(NEW.permissions::text, 'UTF8')), 'hex');
      RETURN NEW;
  END;
  $$ LANGUAGE plpgsql;

  CREATE OR REPLACE TRIGGER on_set_permissions 
    BEFORE INSERT OR UPDATE ON ${app}.permissions
    FOR EACH ROW
    EXECUTE FUNCTION ${app}.set_permissions_hash();

  INSERT INTO ${app}.permissions (permissions) VALUES (NULL) ON CONFLICT DO NOTHING;
`;
}

export async function ensureGlobalTables(db: PostgresDB, appID: AppID) {
  await db.unsafe(globalSetup(appID));
}

export function getClientsTableDefinition(schema: string) {
  return /*sql*/ `
  CREATE TABLE ${schema}."clients" (
    "clientGroupID"  TEXT NOT NULL,
    "clientID"       TEXT NOT NULL,
    "lastMutationID" BIGINT NOT NULL,
    "userID"         TEXT,
    PRIMARY KEY("clientGroupID", "clientID")
  );`;
}

/**
 * Tracks the results of mutations.
 * 1. It is an error for the same mutation ID to be used twice.
 * 2. The result is JSONB to allow for arbitrary results.
 *
 * The tables must be cleaned up as the clients
 * receive the mutation responses and as clients are removed.
 */
export function getMutationsTableDefinition(schema: string) {
  return /*sql*/ `
  CREATE TABLE ${schema}."mutations" (
    "clientGroupID"  TEXT NOT NULL,
    "clientID"       TEXT NOT NULL,
    "mutationID"     BIGINT NOT NULL,
    "result"         JSON NOT NULL,
    PRIMARY KEY("clientGroupID", "clientID", "mutationID")
  );`;
}

export const SHARD_CONFIG_TABLE = 'shardConfig';

export function shardSetup(
  shardConfig: ShardConfig,
  metadataPublication: string,
): string {
  const app = id(appSchema(shardConfig));
  const shard = id(upstreamSchema(shardConfig));

  const pubs = shardConfig.publications.toSorted();
  assert(
    pubs.includes(metadataPublication),
    () => `Publications must include ${metadataPublication}`,
  );

  return /*sql*/ `
  CREATE SCHEMA IF NOT EXISTS ${shard};

  ${getClientsTableDefinition(shard)}
  ${getMutationsTableDefinition(shard)}

  CREATE TABLE ${shard}."${SHARD_CONFIG_TABLE}" (
    "publications"  TEXT[] NOT NULL,
    "ddlDetection"  BOOL NOT NULL,

    -- Ensure that there is only a single row in the table.
    "lock" BOOL PRIMARY KEY DEFAULT true CHECK (lock)
  );

  INSERT INTO ${shard}."${SHARD_CONFIG_TABLE}" (
      "publications",
      "ddlDetection" 
    ) VALUES (
      ARRAY[${literal(pubs)}], 
      false  -- set in SAVEPOINT with triggerSetup() statements
    );

  CREATE TABLE ${shard}.replicas (
    -- The DEFAULT exists purely for backwards compatibility support.
    -- New code always specifies a value based on Date.now().
    "id"                 TEXT PRIMARY KEY DEFAULT replace(gen_random_uuid()::text, '-', ''),
    "rank"               BIGSERIAL,
    "slot"               TEXT NOT NULL,
    "version"            TEXT,  -- replaced by generation, slated for deletion
    "epoch"              TEXT DEFAULT '0',
    "generation"         TEXT NOT NULL,
    "stage"              INT4 DEFAULT ${InitialSync},
    "backupPath"         TEXT,  -- subpath within the litestream backup URL
    "backupV5"           BOOL DEFAULT false,
    -- Whether the slot is acked only after storing in the PG change log.
    "pgChangeLog"        BOOL DEFAULT false,
    "initialSchema"      JSON,  -- set after initial sync
    "initialSyncContext" JSON,
    "subscriberContext"  JSON
  );

  DROP PUBLICATION IF EXISTS ${id(metadataPublication)};
  CREATE PUBLICATION ${id(metadataPublication)}
    FOR TABLE ${app}."permissions", 
        TABLE ${shard}."clients", 
              ${shard}."mutations", 
              ${shard}."replicas" (id);  -- advance the LSN/version with new replicas
  `;
}

export function dropShard(appID: string, shardID: string | number): string {
  const schema = `${appID}_${shardID}`;
  const metadataPublication = metadataPublicationName(appID, shardID);
  const defaultPublication = defaultPublicationName(appID, shardID);

  // DROP SCHEMA ... CASCADE does not drop dependent PUBLICATIONS,
  // so PUBLICATIONs must be dropped explicitly.
  return /*sql*/ `
    DROP PUBLICATION IF EXISTS ${id(defaultPublication)};
    DROP PUBLICATION IF EXISTS ${id(metadataPublication)};
    DROP SCHEMA IF EXISTS ${id(schema)} CASCADE;
  `;
}

const internalShardConfigSchema = v.object({
  publications: v.array(v.string()),
  ddlDetection: v.boolean(),
  // The secret that the shard's upstream functions include in ddl events,
  // and the WAL position before which events are accepted without one.
  // See `createEventFunctionStatements()`.
  ddlSecret: v.string().nullable().optional(),
  ddlSecretLsn: v.string().nullable().optional(),
});

export type InternalShardConfig = v.Infer<typeof internalShardConfigSchema>;

const replicaInfoSchema = v.object({
  id: v.string(),
  rank: v.bigint(),
  slot: v.string(),
  // The column is INT4 on shards before upstream schema v43 (and is read as
  // a number); accept both and normalize to a string.
  // TODO: Parse only strings once nothing can run against a shard before v43.
  epoch: v.union(v.number(), v.string()).map(String),
  generation: v.string(),
  stage: replicaStageSchema,
  backupPath: v.string().nullable(),
  backupV5: v.boolean(),
  /**
   * Whether the replication-manager that took over the replica's slot acks it
   * only after storing transactions in the PG change log (i.e. RMv1.5). The
   * slot's position past the change log's head then reflects acked
   * keepalives, rather than transactions missing from the change log.
   * False if unknown.
   */
  pgChangeLog: v.boolean(),
});

const fullReplicaRowSchema = replicaInfoSchema.extend({
  initialSchema: publishedSchema,
  initialSyncContext: jsonObjectSchema.nullable(),
  subscriberContext: jsonObjectSchema.nullable(),
});

const replicaSchema = internalShardConfigSchema.extend(
  fullReplicaRowSchema.shape,
);

export type Replica = v.Infer<typeof replicaSchema>;

const replicationSlotStateSchema = v.object({
  active: v.boolean(),
  confirmedFlushLsn: v.string(),
});

const replicaStateSchema = replicaInfoSchema.extend(
  replicationSlotStateSchema.shape,
);

export type ReplicaState = v.Infer<typeof replicaStateSchema>;

// triggerSetup is run separately in a sub-transaction (i.e. SAVEPOINT) so
// that a failure (e.g. due to lack of superuser permissions) can be handled
// by continuing in a degraded mode (ddlDetection = false).
function triggerSetup(shard: ShardConfig): string {
  const schema = id(upstreamSchema(shard));
  return (
    createEventTriggerStatements(shard) +
    /*sql*/ `UPDATE ${schema}."shardConfig" SET "ddlDetection" = true;`
  );
}

export type BackupOptions = {
  backupPath: string | null;
  backupV5: boolean;
  /** See `pgChangeLog` in {@link ReplicaState}. */
  pgChangeLog: boolean;
};

/**
 * Creates a new replica to mark it as the owner of a specified `slot`.
 * This should be done with an advisory lock for replica/slot management
 * to ensure that the slot does not get dropped by concurrent cleanup
 * logic.
 *
 * Once initial sync is complete, {@link initInitialSyncReplica} should be called to
 * make the replica usable for incremental sync.
 */
export async function createReplica(
  sql: PostgresDB,
  shard: ShardID,
  id: string,
  slot: string,
  epoch: string,
  replicaVersion: string,
  {backupPath, backupV5, pgChangeLog}: BackupOptions,
  stage: ReplicaStage,
) {
  const schema = upstreamSchema(shard);
  const values: Partial<v.Infer<typeof fullReplicaRowSchema>> & {
    version: string;
  } = {
    id,
    slot,
    epoch,
    generation: replicaVersion,
    // No longer read, but zero-cache 1.10 fails to start on a NULL "version",
    // so it is still written for rollbacks to 1.10.
    version: replicaVersion,
    backupPath,
    backupV5,
    pgChangeLog,
    stage,
  };
  await sql`INSERT INTO ${sql(schema)}.replicas ${sql(values)}`;
}

// Called in initial-sync to store the exact schema that was initially synced.
export async function initInitialSyncReplica(
  sql: PostgresDB,
  shard: ShardID,
  id: string,
  {tables, indexes}: PublishedSchema,
  initialSyncContext: JSONObject,
) {
  const schema = upstreamSchema(shard);
  const synced: PublishedSchema = {tables, indexes};
  const values = {initialSchema: synced, initialSyncContext};
  await sql`UPDATE ${sql(schema)}.replicas SET ${sql(values)} WHERE id = ${id}`;
}

// Called to initialize a Restore replica (`destID`) with the generation
// and initial sync context of the `sourceID` replica.
export async function initRestoreReplica(
  sql: PostgresDB,
  shard: ShardID,
  {sourceID, destID}: {sourceID: string; destID: string},
): Promise<ReplicaState | null> {
  const schema = upstreamSchema(shard);
  await sql`
    UPDATE ${sql(schema)}.replicas dest 
      SET "generation"         = source."generation",
          "version"            = source."generation",
          "initialSchema"      = source."initialSchema",
          "initialSyncContext" = source."initialSyncContext"
      FROM ${sql(schema)}.replicas source
      WHERE source.id = ${sourceID} AND dest.id = ${destID};
  `;
  return getReplicaState(sql, shard, destID);
}

/**
 * Deletes a replica created for a fork (i.e. in the `Restore` stage) that
 * was abandoned before being initialized with {@link initRestoreReplica}.
 * Its slot, once inactive and without a replica, is then dropped by
 * `dropUnclaimedSlots()` or the replication-slot-cleanup-monitor.
 *
 * Only an uninitialized replica (i.e. with an empty `generation`) is deleted.
 */
export async function deleteUninitializedReplica(
  sql: PostgresDB,
  shard: ShardID,
  id: string,
): Promise<void> {
  const schema = upstreamSchema(shard);
  await sql`
    DELETE FROM ${sql(schema)}.replicas
      WHERE id = ${id} AND "generation" = '';
  `;
}

/**
 * Gets at the given version and optional ID. If no ID is specified, gets
 * the latest (i.e. highest rank) replica with that version.
 */
export async function getReplicaAtVersion(
  lc: LogContext,
  sql: PostgresDB,
  shard: ShardID,
  replicaVersion: string,
  id: string | null = null,
  context?: JSONObject,
): Promise<Replica | null> {
  const schema = sql(upstreamSchema(shard));
  const result = await sql`
    SELECT
      replicas."id",
      replicas."rank",
      replicas."slot",
      replicas."epoch"::text AS "epoch",
      replicas."generation",
      replicas."stage",
      replicas."backupPath",
      replicas."backupV5",
      replicas."pgChangeLog",
      replicas."initialSchema",
      replicas."initialSyncContext",
      replicas."subscriberContext",
      "shardConfig"."publications",
      "shardConfig"."ddlDetection"
    FROM ${schema}.replicas JOIN ${schema}."shardConfig" ON true
      WHERE generation = ${replicaVersion} AND "initialSyncContext" IS NOT NULL
      AND id = COALESCE(${id}, id)
      ORDER BY rank DESC LIMIT 1;
  `;
  if (result.length === 0) {
    // log out all the replicas and the joined shardConfig
    const allReplicas = await sql`
      SELECT id, slot, generation, "initialSyncContext", "subscriberContext" 
        FROM ${schema}.replicas`;
    lc.info?.(
      `Replica ${id}@${replicaVersion}` +
        (context ? `(context: ${stringify(context)}) ` : '') +
        `not found in: ${stringify(allReplicas)}`,
    );
    return null;
  }
  return v.parse(result[0], replicaSchema, 'passthrough');
}

export async function getActiveReplicas(
  lc: LogContext,
  sql: PostgresDB,
  shard: ShardID,
): Promise<ReplicaState[]> {
  const schema = sql(upstreamSchema(shard));
  const results = await sql`
    SELECT
      replicas."id",
      replicas."rank",
      replicas."slot",
      replicas."epoch"::text AS "epoch",
      replicas."generation",
      replicas."stage",
      replicas."backupPath",
      replicas."backupV5",
      replicas."pgChangeLog",
      slots."active",
      slots."confirmed_flush_lsn" as "confirmedFlushLsn"
    FROM ${schema}.replicas JOIN pg_replication_slots slots ON slot = slot_name
      WHERE "initialSyncContext" IS NOT NULL
        -- Exclude replicas whose slot has been invalidated (e.g. for exceeding
        -- max_slot_wal_keep_size). Such a replica can never be resumed, and
        -- restoring it just results in an AutoResetSignal on every attempt.
        AND slots.restart_lsn IS NOT NULL
        AND slots.wal_status IS DISTINCT FROM 'lost'
      ORDER BY generation DESC, confirmed_flush_lsn DESC;
  `;
  const replicas = v.parse(results, v.array(replicaStateSchema), 'passthrough');
  lc.info?.(`current replicas`, {replicas});
  return replicas;
}

/**
 * Returns candidates for restoring a new replica from. These include
 * all replicas in the newest `generation` of the given `epoch`, in order
 * of earliest available backup:
 * - An active InitialSync replica, which will be the only replica in
 *   its generation by definition. Orphaned/inactive initial syncs are skipped.
 * - Replicas in the Replicate stage, active first.
 * - Replicas in the Restore stage, potentially available for resumption
 *   as a last resort.
 */
export async function getRestoreCandidates(
  sql: PostgresDB,
  shard: ShardID,
  epoch: string,
): Promise<ReplicaState[]> {
  const schema = sql(upstreamSchema(shard));
  const results = await sql`
    SELECT
      replicas."id",
      replicas."rank",
      replicas."slot",
      replicas."epoch"::text AS "epoch",
      replicas."generation",
      replicas."stage",
      replicas."backupPath",
      replicas."backupV5",
      replicas."pgChangeLog",
      slots."active",
      slots."confirmed_flush_lsn" as "confirmedFlushLsn"
    FROM ${schema}.replicas JOIN pg_replication_slots slots ON slot = slot_name

      -- coalesce on the newest generation in the epoch
      --
      -- "epoch" is compared as TEXT explicitly because the column is INT4 on
      -- shards before v43: an uncast parameter would be prepared as INT4, and
      -- the cached statement would then fail ("operator does not exist: text
      -- = integer") once the column is altered to TEXT.
      WHERE generation = (
        SELECT MAX(r.generation)
          FROM ${schema}.replicas r
          JOIN pg_replication_slots s ON r.slot = s.slot_name
         WHERE r."epoch"::text = ${epoch}::text AND r."backupV5"
           -- ignore orphaned InitialSyncs, which cannot be restored from
           AND (s."active" OR r."stage" != ${InitialSync})
           AND s.restart_lsn IS NOT NULL
           AND s.wal_status IS DISTINCT FROM 'lost'
           -- ignore fork destinations not yet initialized from a source
           -- (see initRestoreReplica()), which cannot be restored from
           AND r.generation != ''
           -- ignore inactive replicas without a backup, e.g. a fork
           -- destination whose task exited before taking over its slot
           -- (which sets the backupPath), which cannot be restored from
           AND (s."active" OR r."backupPath" IS NOT NULL)
      )
           AND "epoch"::text = ${epoch}::text AND "backupV5"
           AND (slots.active OR "stage" != ${InitialSync})
           AND (slots.active OR "backupPath" IS NOT NULL)
           AND slots.restart_lsn IS NOT NULL
           AND slots.wal_status IS DISTINCT FROM 'lost'

      ORDER BY 
        stage ASC,                 -- ordered by backup availalibility
        active DESC,               -- prefer active slots (fork over resume)
        confirmed_flush_lsn DESC;  -- prefer replicas further ahead
  `;
  return v.parse(results, v.array(replicaStateSchema), 'passthrough');
}

export async function getReplicaState(
  sql: PostgresDB,
  shard: ShardID,
  id: string,
): Promise<ReplicaState | null> {
  const schema = sql(upstreamSchema(shard));
  const results = await sql`
    SELECT
      replicas."id",
      replicas."rank",
      replicas."slot",
      replicas."epoch"::text AS "epoch",
      replicas."generation",
      replicas."stage",
      replicas."backupPath",
      replicas."backupV5",
      replicas."pgChangeLog",
      slots."active",
      slots."confirmed_flush_lsn" as "confirmedFlushLsn"
    FROM ${schema}.replicas JOIN pg_replication_slots slots ON slot = slot_name
      WHERE "id" = ${id};
  `;
  return results.length
    ? v.parse(results[0], replicaStateSchema, 'passthrough')
    : null;
}

export async function getInternalShardConfig(
  sql: PostgresDB,
  shard: ShardID,
): Promise<InternalShardConfig> {
  const schema = sql(upstreamSchema(shard));
  const result = await sql`
    SELECT "shardConfig"."publications",
           "shardConfig"."ddlDetection",
           "publishedSchema"."secret" AS "ddlSecret",
           "publishedSchema"."secretLsn" AS "ddlSecretLsn"
      FROM ${schema}."shardConfig"
      LEFT JOIN ${schema}."publishedSchema" ON true;
  `;
  assert(
    result.length === 1,
    () => `Expected exactly one shardConfig row, got ${result.length}`,
  );
  return v.parse(result[0], internalShardConfigSchema, 'passthrough');
}

/**
 * Sets up and returns all publications (including internal ones) for
 * the given shard.
 */
export async function setupTablesAndReplication(
  lc: LogContext,
  sql: PostgresTransaction,
  requested: ShardConfig,
) {
  const {publications} = requested;
  // Validate requested publications.
  for (const pub of publications) {
    validatePublicationName(pub);
    if (pub.startsWith('_')) {
      throw new Error(
        `Publication names starting with "_" are reserved for internal use.\n` +
          `Please use a different name for publication "${pub}".`,
      );
    }
  }
  const allPublications: string[] = [];

  // Setup application publications.
  if (publications.length) {
    const results = await sql<{pubname: string}[]>`
    SELECT pubname from pg_publication WHERE pubname IN ${sql(
      publications,
    )}`.values();

    if (results.length !== publications.length) {
      throw new Error(
        `Unknown or invalid publications. Specified: [${publications}]. Found: [${results.flat()}]`,
      );
    }
    allPublications.push(...publications);
  } else {
    const defaultPublication = defaultPublicationName(
      requested.appID,
      requested.shardNum,
    );
    await sql`
      DROP PUBLICATION IF EXISTS ${sql(defaultPublication)}`;
    await sql`
      CREATE PUBLICATION ${sql(defaultPublication)} 
        FOR TABLES IN SCHEMA public
        WITH (publish_via_partition_root = true)`;
    allPublications.push(defaultPublication);
  }

  const metadataPublication = metadataPublicationName(
    requested.appID,
    requested.shardNum,
  );
  allPublications.push(metadataPublication);

  const shard = {...requested, publications: allPublications};

  // Setup the global tables and shard tables / publications.
  await sql.unsafe(globalSetup(shard) + shardSetup(shard, metadataPublication));

  const pubs = await getPublicationInfo(sql, allPublications);
  await replicaIdentitiesForTablesWithoutPrimaryKeys(pubs)?.apply(lc, sql);

  await setupTriggers(lc, sql, shard);
}

export async function setupTriggers(
  lc: LogContext,
  tx: PostgresTransaction,
  shard: ShardConfig,
) {
  const schema = upstreamSchema(shard);
  const [{ddlDetection}] = await tx<InternalShardConfig[]> /*sql*/ `
    SELECT "ddlDetection" FROM ${tx(schema)}."shardConfig"`;

  // The functions invoked by event triggers are installed even if
  // event triggers are not supported/allowed by the db provider.
  // This allows users to manually invoke the update_schemas() function
  // as a workaround.
  // Run on their own first, so that the reported schema is read after the
  // installed triggers have added anything they had yet to report.
  await tx.unsafe(createPublishedSchemaTableStatements(shard));
  const reported = await getReportedSchema(tx, shard);
  await tx.unsafe(installEventFunctionStatements(shard));
  if (reported) {
    try {
      await tx.savepoint(sub =>
        replicateNewPartialIndexes(lc, sub, shard, reported),
      );
    } catch (e) {
      if (
        ddlDetection ||
        !(
          e instanceof postgres.PostgresError &&
          e.code === PG_INSUFFICIENT_PRIVILEGE
        )
      ) {
        throw e;
      }
      lc.warn?.(
        `Unable to emit partial index replication events due to insufficient ` +
          `privileges: "${e.hint ?? e.message}". Proceeding in degraded mode.`,
      );
    }
  }
  try {
    await tx.savepoint(sub => sub.unsafe(triggerSetup(shard)));
  } catch (e) {
    if (ddlDetection) {
      // If ddlDetection has already been enabled, subsequent failures to
      // upgrade the trigger should be propagated rather than swallowed.
      throw e;
    }
    if (
      !(
        e instanceof postgres.PostgresError &&
        e.code === PG_INSUFFICIENT_PRIVILEGE
      )
    ) {
      throw e;
    }
    // If triggerSetup() fails, replication continues in ddlDetection=false mode.
    lc.warn?.(
      `Unable to create event triggers for schema change detection:\n\n` +
        `"${e.hint ?? e.message}"\n\n` +
        `Proceeding in degraded mode: schema changes will halt replication,\n` +
        `requiring the replica to be reset (manually or with --auto-reset).`,
    );
  }
}

export function validatePublications(
  lc: LogContext,
  published: PublicationInfo,
) {
  // Verify that all publications export the proper events.
  published.publications.forEach(pub => {
    if (
      !pub.pubinsert ||
      !pub.pubupdate ||
      !pub.pubdelete ||
      !pub.pubtruncate
    ) {
      // TODO: Make APIError?
      throw new Error(
        `PUBLICATION ${pub.pubname} must publish insert, update, delete, and truncate`,
      );
    }
  });

  published.tables.forEach(table => validate(lc, table));
  validateRelationNames(published);
}

type ReplicaIdentities = {
  apply(lc: LogContext, db: PostgresDB): Promise<void>;
};

export function replicaIdentitiesForTablesWithoutPrimaryKeys(
  pubs: PublishedSchema,
): ReplicaIdentities | undefined {
  const replicaIdentities: {
    schema: string;
    tableName: string;
    indexName: string;
  }[] = [];
  // Tables with no index to use, which may have a primary key that is not
  // published. A partition has a replica identity of its own, which is what
  // Postgres goes by for the rows in it.
  const withoutIndex: number[] = [];
  for (const table of pubs.tables) {
    if (table.primaryKey?.length) {
      continue;
    }
    if (table.replicaIdentity === Full) {
      // Its partitions may have been added since it was set.
      withoutIndex.push(...(table.partitions ?? []));
    } else if (table.replicaIdentity === Default) {
      const numIdentities = replicaIdentities.length;
      // Look for an index that can serve as the REPLICA IDENTITY USING INDEX. It must be:
      // - UNIQUE
      // - NOT NULL columns
      // - not deferrable (i.e. isImmediate)
      // - not partial
      //
      // https://www.postgresql.org/docs/current/sql-altertable.html#SQL-ALTERTABLE-REPLICA-IDENTITY
      const {schema, name: tableName} = table;
      for (const {columns, name: indexName} of pubs.indexes.filter(
        idx =>
          idx.schema === schema &&
          idx.tableName === tableName &&
          idx.unique &&
          idx.isImmediate &&
          idx.predicate === undefined,
      )) {
        if (Object.keys(columns).some(col => !table.columns[col].notNull)) {
          continue; // Only indexes with all NOT NULL columns are suitable.
        }
        replicaIdentities.push({schema, tableName, indexName});
        break;
      }
      if (replicaIdentities.length === numIdentities) {
        withoutIndex.push(table.oid, ...(table.partitions ?? []));
      }
    }
  }

  if (replicaIdentities.length === 0 && withoutIndex.length === 0) {
    return undefined;
  }
  return {
    apply: async (lc: LogContext, sql: PostgresDB) => {
      // Postgres does not send a generated column unless it is published,
      // which only Postgres 18 can do, so a primary key with one identifies no
      // row in an UPDATE or DELETE. Before 18 Postgres sends those anyway.
      // REPLICA IDENTITY FULL identifies the row by its other columns.
      const generatedKeys = withoutIndex.length
        ? await sql<{schema: string; tableName: string}[]>`
        SELECT ns.nspname AS "schema", c.relname AS "tableName"
          FROM pg_class c JOIN pg_namespace ns ON ns.oid = c.relnamespace
          WHERE c.oid = ANY (${withoutIndex}::oid[]) AND c.relreplident = 'd'
            AND EXISTS (
              SELECT 1 FROM pg_index i
                JOIN pg_attribute a
                  ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                WHERE i.indrelid = c.oid AND i.indisprimary
                  AND a.attgenerated != '')`
        : [];
      for (const {schema, tableName} of generatedKeys) {
        lc.info?.(
          `setting REPLICA IDENTITY FULL for "${tableName}", ` +
            `which has a generated column in its primary key`,
        );
        await sql`
        ALTER TABLE ${sql(schema)}.${sql(tableName)} REPLICA IDENTITY FULL`;
      }
      for (const {schema, tableName, indexName} of replicaIdentities) {
        lc.info?.(
          `setting "${indexName}" as the REPLICA IDENTITY for "${tableName}"`,
        );
        await sql`
        ALTER TABLE ${sql(schema)}.${sql(tableName)} 
          REPLICA IDENTITY USING INDEX ${sql(indexName)}`;
      }
    },
  };
}
