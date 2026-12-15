import type {LogContext} from '@rocicorp/logger';
import {literal} from 'pg-format';
import type postgres from 'postgres';
import {assert} from '../../../../../../shared/src/asserts.ts';
import {BigIntJSON} from '../../../../../../shared/src/bigint-json.ts';
import {equals} from '../../../../../../shared/src/set-utils.ts';
import * as v from '../../../../../../shared/src/valita.ts';
import {computeZqlSpecsFromLiteSpecs} from '../../../../db/lite-tables.ts';
import {
  mapPostgresToLite,
  mapPostgresToLiteIndex,
} from '../../../../db/pg-to-lite.ts';
import {
  publishedColumnSpec,
  publishedIndexSpec,
  publishedTableSpec,
  type PublishedIndexSpec,
} from '../../../../db/specs.ts';
import {getOrCreateCounter} from '../../../../observability/metrics.ts';
import {liteTableName} from '../../../../types/names.ts';
import {
  translatePostgresIndexPredicate,
  type UnsupportedPredicateReason,
} from './index-predicate.ts';

export function publishedSchemaQuery(
  publications: readonly string[],
  includePartialIndexes = true,
) {
  // Notes:
  // * There's a bug in PG15 in which generated columns are incorrectly
  //   included in pg_publication_tables.attnames, (even though the generated
  //   column values are not be included in the replication stream).
  //   The WHERE condition `attgenerated = ''` fixes this by explicitly excluding
  //   generated columns from the list.
  return (
    /*sql*/ `
WITH RECURSIVE published_columns AS (SELECT 
  pc.oid::int8 AS "oid",
  nspname AS "schema",
  pc.relnamespace::int8 AS "schemaOID" ,
  pc.relname AS "name", 
  pc.relreplident AS "replicaIdentity",
  pc.relkind AS "kind",
  attnum AS "pos", 
  attname AS "col", 
  -- A type name is a label on the replica, in which '|' delimits the attributes
  -- of the type and '[]' marks an array.
  replace(replace(COALESCE(elem_pt.typname, pt.typname), '|', '_'), '[]', '__') AS "type",
  atttypid::int8 AS "typeOID", 
  pt.typtype,
  elem_pt.typtype AS "elemTyptype",
  coll.collisdeterministic AS "collationIsDeterministic",
  NULLIF(atttypmod, -1) AS "maxLen", 
  -- attndims is only declarative: it is 0 for an array column made by
  -- CREATE TABLE AS or declared as e.g. _int4.
  CASE WHEN elem_pt.oid IS NULL THEN 0 ELSE GREATEST(attndims, 1) END AS "arrayDims",
  attnotnull AS "notNull",
  pg_get_expr(pd.adbin, pd.adrelid) as "dflt",
  -- A primary key with a column that is not published, such as a generated
  -- column, does not identify rows in the replication stream.
  CASE WHEN EXISTS (
    SELECT 1 FROM pg_attribute ka
      WHERE ka.attrelid = pk.conrelid AND ka.attnum = ANY(pk.conkey) AND (
        NOT ka.attname = ANY(pb.attnames) OR
        (current_setting('server_version_num')::int < 160000 AND ka.attgenerated != ''))
  ) THEN NULL ELSE NULLIF(ARRAY_POSITION(conkey, attnum), -1) END AS "keyPos", 
  pb.rowfilter as "rowFilter",
  pb.pubname as "publication"
FROM pg_attribute
JOIN pg_class pc ON pc.oid = attrelid
JOIN pg_namespace pns ON pns.oid = relnamespace
JOIN pg_type pt ON atttypid = pt.oid
-- Not pt.typelem, which is also set for types that aren't arrays, such as
-- point, name and int2vector.
LEFT JOIN pg_type elem_pt ON elem_pt.typarray = pt.oid
LEFT JOIN pg_collation coll ON coll.oid = pg_attribute.attcollation
JOIN pg_publication_tables as pb ON 
  pb.schemaname = nspname AND 
  pb.tablename = pc.relname AND
  attname = ANY(pb.attnames)
LEFT JOIN pg_constraint pk ON pk.contype = 'p' AND pk.connamespace = relnamespace AND pk.conrelid = attrelid
LEFT JOIN pg_attrdef pd ON pd.adrelid = attrelid AND pd.adnum = attnum
WHERE pb.pubname IN (${literal(publications)}) AND 
      (current_setting('server_version_num')::int >= 160000 OR attgenerated = '')
ORDER BY nspname, pc.relname),

-- Maps the type of each published column (the root) to itself and to the types
-- that it is an array of or a domain over. Walking down from the published
-- types, once for each, allows pg_type to be looked up by oid. It has no index
-- for walking up from a type to its arrays and domains.
published_types(root, oid) AS (
  SELECT DISTINCT "typeOID"::oid, "typeOID"::oid FROM published_columns
  UNION
  SELECT root, CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.typelem END
    FROM published_types JOIN pg_type t ON t.oid = published_types.oid
    WHERE t.typtype = 'd' OR (t.typcategory = 'A' AND t.typelem != 0)
),

tables AS (SELECT json_build_object(
  'oid', "oid",
  'schema', "schema", 
  'schemaOID', "schemaOID",
  'name', "name", 
  'replicaIdentity', "replicaIdentity",
  -- The partitions that hold the rows of a partitioned table. These are listed
  -- here, once per table, rather than in every row of published_columns.
  'partitions', CASE WHEN "kind" = 'p' THEN ARRAY(
    SELECT relid::oid::int8 FROM pg_partition_tree("oid"::oid::regclass)
      WHERE isleaf ORDER BY 1
  ) END,
  'columns', json_object_agg(
    DISTINCT
    col,
    jsonb_build_object(
      'pos', "pos",
      'dataType', "type" || repeat('[]', "arrayDims"),
      'pgTypeClass', "typtype",
      'elemPgTypeClass', "elemTyptype",
      'typeOID', "typeOID",
      'collationIsDeterministic', "collationIsDeterministic",
      -- https://stackoverflow.com/a/52376230
      'characterMaximumLength', CASE WHEN "typeOID" = 1043 OR "typeOID" = 1042 
                                     THEN "maxLen" - 4 
                                     ELSE "maxLen" END,
      'notNull', "notNull",
      'dflt', "dflt"
    )
  ),
  'primaryKey', ARRAY( SELECT json_object_keys(
    json_strip_nulls(
      json_object_agg(
        DISTINCT "col", "keyPos" ORDER BY "keyPos"
      )
    )
  )),
  'publications', json_object_agg(
    DISTINCT 
    "publication", 
    jsonb_build_object('rowFilter', "rowFilter")
  )
) AS "table" FROM published_columns 
  GROUP BY "schema", "schemaOID", "name", "oid", "replicaIdentity", "kind"),
  ` +
    // Note: pg_attribute contains column names for tables and for indexes.
    // However, the latter does not get updated when a column in a table is
    // renamed.
    //
    // https://www.postgresql.org/message-id/5860814f-c91d-4ab0-b771-ded90d7b9c55%40www.fastmail.com
    //
    // To address this, the pg_attribute rows are looked up for the index's
    // table rather than the index itself, using the pg_index.indkey array
    // to determine the set and order of columns to include.
    //
    // Notes:
    // * The first bit of indoption is 1 for DESC and 0 for ASC:
    //   https://github.com/postgres/postgres/blob/4e1fad37872e49a711adad5d9870516e5c71a375/src/include/catalog/pg_index.h#L89
    // * pg_index.indkey is an int2vector which is 0-based instead of 1-based.
    // * The additional check for attgenerated is required for the aforementioned
    //   (in publishedTableQuery) bug in PG15 in which generated columns are
    //   incorrectly included in pg_publication_tables.attnames
    /*sql*/ `
  indexed_columns AS (SELECT
      pg_namespace.nspname as "schema",
      tc.relname as "tableName",
      pc.relname as "name",
      index_column.name as "col",
      CASE WHEN pg_index.indoption[index_column.pos-1] & 1 = 1 THEN 'DESC' ELSE 'ASC' END as "dir",
      -- Partial indexes are always reported as non-unique. Nothing on the
      -- replica relies on the uniqueness of a partial index (it cannot serve
      -- as a row key), and reporting it as non-unique keeps the ddl event
      -- format compatible with older versions of the zero-cache, which
      -- ignore "predicateSQL" and would otherwise create a full UNIQUE index
      -- on the replica.
      --
      -- A deferrable unique constraint is reported as non-unique for a similar
      -- reason: a transaction can pass through states that violate it, which
      -- the replica would reject as they are replicated. The exception is a
      -- primary key, which clients rely on.
      --
      -- So is a unique index over a type that the replica stores with less
      -- precision, in which distinct values can be the same value on the
      -- replica: numeric, a double there, and time, in milliseconds. The
      -- exceptions are a primary key and a replica identity, which are keys.
      (pg_index.indisunique AND pg_index.indpred IS NULL AND
        (pg_index.indimmediate OR pg_index.indisprimary) AND
        (pg_index.indisprimary OR pg_index.indisreplident OR NOT indexed.lossy)) as "unique",
      pg_index.indisprimary as "isPrimaryKey",
      pg_index.indisreplident as "isReplicaIdentity",
      pg_index.indimmediate as "isImmediate",
      pg_get_expr(pg_index.indpred, pg_index.indrelid, false) as "predicateSQL"
    -- Starts from the published tables and joins their indexes by OID, rather
    -- than through pg_indexes, whose index names only match after comparing
    -- every index in a schema with every relation in it.
    FROM pg_publication_tables as pb
    JOIN pg_namespace ON pg_namespace.nspname = pb.schemaname
    JOIN pg_class tc ON tc.relnamespace = pg_namespace.oid
      AND tc.relname = pb.tablename
      AND tc.relkind IN ('r', 'm', 'p')
    JOIN pg_index ON pg_index.indrelid = tc.oid
    JOIN pg_class pc ON pc.oid = pg_index.indexrelid AND pc.relkind IN ('i', 'I')
    JOIN LATERAL (
      SELECT array_agg(attname) as attnames, array_agg(attgenerated != '') as generated,
          -- numeric, time and timetz, and the arrays of and domains over them
          bool_or(atttypid IN (
            SELECT root FROM published_types WHERE oid IN (1700, 1083, 1266)
          )) as lossy
        FROM pg_attribute
        WHERE attrelid = pg_index.indrelid
          AND attnum = ANY( (pg_index.indkey::smallint[] )[:pg_index.indnkeyatts - 1] )
    ) as indexed ON true
    JOIN LATERAL (
      SELECT pg_attribute.attname as name, col.index_pos as pos
        FROM UNNEST( (pg_index.indkey::smallint[])[:pg_index.indnkeyatts - 1] ) 
          WITH ORDINALITY as col(table_pos, index_pos)
        JOIN pg_attribute ON attrelid = pg_index.indrelid AND attnum = col.table_pos
    ) AS index_column ON true
    LEFT JOIN pg_constraint ON pg_constraint.conindid = pc.oid
    WHERE pb.pubname IN (${literal(publications)})
      AND pg_index.indexprs IS NULL
      -- Not an index that CREATE INDEX CONCURRENTLY is still building or
      -- failed to build (until a REINDEX, which is reported by the next DDL
      -- event, as Postgres before 17 fires no event triggers for it), that
      -- DROP INDEX CONCURRENTLY is dropping, or that was created ON ONLY a
      -- partitioned table and is not attached to all of its partitions.
      AND pg_index.indisvalid
      AND (${includePartialIndexes} OR pg_index.indpred IS NULL)
      AND (pg_constraint.contype IS NULL OR pg_constraint.contype IN ('p', 'u'))
      AND indexed.attnames <@ pb.attnames
      AND (current_setting('server_version_num')::int >= 160000 OR false = ALL(indexed.generated))
    ORDER BY
      pg_namespace.nspname,
      tc.relname,
      pc.relname,
      index_column.pos ASC),
  
    indexes AS (SELECT json_build_object(
      'schema', "schema",
      'tableName', "tableName",
      'name', "name",
      'unique', "unique",
      'isPrimaryKey', "isPrimaryKey",
      'isReplicaIdentity', "isReplicaIdentity",
      'isImmediate', "isImmediate",
      'predicateSQL', "predicateSQL",
      'columns', json_object_agg("col", "dir")
    ) AS index FROM indexed_columns 
      GROUP BY "schema", "tableName", "name", "unique", 
         "isPrimaryKey", "isReplicaIdentity", "isImmediate", "predicateSQL")

    SELECT json_build_object(
      'tables', COALESCE((SELECT json_agg("table") FROM tables), '[]'::json),
      'indexes', COALESCE((SELECT json_agg("index") FROM indexes), '[]'::json)
    ) as "publishedSchema"
  `
  );
}

const rawPublishedColumnSpec = publishedColumnSpec.extend({
  collationIsDeterministic: v.boolean().nullable().optional(),
});

const rawPublishedTableSpec = publishedTableSpec.extend({
  columns: v.record(rawPublishedColumnSpec),
  // The OIDs of the partitions that hold the rows of a partitioned table.
  // Absent in schemas stored before this was reported.
  partitions: v.array(v.number()).nullable().optional(),
});

const rawPublishedIndexSpec = publishedIndexSpec.extend({
  predicateSQL: v.string().nullable().optional(),
});

export type SkippedIndexDiagnostic = {
  readonly schema: string;
  readonly index: string;
  readonly predicate: string;
  readonly reason: UnsupportedPredicateReason;
};

const skippedIndexDiagnostics = new WeakMap<
  object,
  readonly SkippedIndexDiagnostic[]
>();
export function getSkippedIndexDiagnostics(
  schema: PublishedSchema,
): readonly SkippedIndexDiagnostic[] {
  return skippedIndexDiagnostics.get(schema) ?? [];
}

export function warnForSkippedIndexes(
  lc: LogContext,
  schema: PublishedSchema,
  warned: Set<string> = new Set(),
): void {
  for (const diagnostic of getSkippedIndexDiagnostics(schema)) {
    const key = JSON.stringify(diagnostic);
    if (warned.has(key)) continue;
    warned.add(key);
    lc.warn?.('Skipping unsupported PostgreSQL partial index', diagnostic);
    getOrCreateCounter('replication', 'skipped_index', {
      description: 'Number of PostgreSQL indexes skipped during replication.',
      unit: '{index}',
    }).add(1, {reason: diagnostic.reason, partial: true});
  }
}

export const publishedSchema = v
  .object({
    tables: v.array(rawPublishedTableSpec),
    indexes: v.array(rawPublishedIndexSpec),
  })
  .map(({tables: rawTables, indexes: rawIndexes}) => {
    const diagnostics: SkippedIndexDiagnostic[] = [];
    const indexes: PublishedIndexSpec[] = [];
    for (const rawIndex of rawIndexes) {
      const {predicateSQL, ...index} = rawIndex;
      if (predicateSQL !== null && predicateSQL !== undefined) {
        const table = rawTables.find(
          candidate =>
            candidate.schema === index.schema &&
            candidate.name === index.tableName,
        );
        const translation = table
          ? translatePostgresIndexPredicate(predicateSQL, table)
          : {supported: false as const, reason: 'unpublished-column' as const};
        if (!translation.supported) {
          diagnostics.push({
            schema: index.schema,
            index: index.name,
            predicate: predicateSQL,
            reason: translation.reason,
          });
          continue;
        }
        indexes.push({...index, predicate: translation.predicate});
      } else {
        indexes.push(index);
      }
    }

    const tables = rawTables.map(({partitions, ...table}) => ({
      ...table,
      ...(partitions ? {partitions} : {}),
      columns: Object.fromEntries(
        Object.entries(table.columns).map(
          ([name, {collationIsDeterministic: _, ...column}]) => [name, column],
        ),
      ),
    }));
    const zqlSpecs = computeZqlSpecsFromLiteSpecs(
      tables.map(t => mapPostgresToLite(t)),
      indexes.map(mapPostgresToLiteIndex),
      {includeBackfillingColumns: true},
    );
    const result = {
      indexes,

      // Denormalize the schema such that each `table` includes the
      // `replicaIdentityColumns` corresponding to the table's
      // replica identity and associated primary key or index.
      tables: tables.map(table => {
        const replicaIdentityColumns: string[] = [];
        switch (table.replicaIdentity) {
          case 'd':
            replicaIdentityColumns.push(...(table.primaryKey ?? []));
            break;
          case 'i':
            replicaIdentityColumns.push(
              ...Object.keys(
                indexes.find(
                  ind =>
                    ind.schema === table.schema &&
                    ind.tableName === table.name &&
                    ind.isReplicaIdentity,
                )?.columns ?? {},
              ),
            );
            break;
          case 'f': {
            // For the key columns of replica identity "full", use the columns
            // that the replicator/change-processor will end up using
            // (in #getKey()) as the row key.
            const zqlTable = zqlSpecs.get(liteTableName(table));
            // Note: There zql spec will be absent if the table is not synced,
            //       e.g. if it has no suitable unique indexes.
            if (zqlTable) {
              replicaIdentityColumns.push(...zqlTable.tableSpec.primaryKey);
            }
            break;
          }
        }
        return {
          ...table,
          replicaIdentityColumns,
        };
      }),
    };
    skippedIndexDiagnostics.set(result, diagnostics);
    return result;
  });

export type PublishedSchema = v.Infer<typeof publishedSchema>;

export type PublishedTableWithReplicaIdentity =
  PublishedSchema['tables'][number];

const publicationSchema = v.object({
  pubname: v.string(),
  pubinsert: v.boolean(),
  pubupdate: v.boolean(),
  pubdelete: v.boolean(),
  pubtruncate: v.boolean(),
});

const publicationsResultSchema = v.array(publicationSchema);

export type PublicationInfo = PublishedSchema & {
  publications: v.Infer<typeof publicationsResultSchema>;
};

/**
 * Retrieves published tables and columns.
 */
export async function getPublicationInfo(
  sql: postgres.Sql,
  publications: string[],
): Promise<PublicationInfo> {
  const result = await sql.unsafe(/*sql*/ `
  SELECT 
    schemaname AS "schema",
    tablename AS "table", 
    json_object_agg(pubname, attnames) AS "publications"
    FROM pg_publication_tables pb
    WHERE pb.pubname IN (${literal(publications)})
    GROUP BY schemaname, tablename;

  SELECT ${Object.keys(publicationSchema.shape).join(
    ',',
  )} FROM pg_publication pb
    WHERE pb.pubname IN (${literal(publications)})
    ORDER BY pubname;

  ${publishedSchemaQuery(publications)};
`);

  // The first query is used to check that tables in multiple publications
  // always publish the same set of columns.
  const publishedColumns = result[0] as {
    schema: string;
    table: string;
    publications: Record<string, string[]>;
  }[];
  for (const {table, publications} of publishedColumns) {
    let expected: Set<string>;
    Object.entries(publications).forEach(([_, columns], i) => {
      const cols = new Set(columns);
      if (i === 0) {
        expected = cols;
      } else if (!equals(expected, cols)) {
        throw new Error(
          `Table ${table} is exported with different columns: [${[
            ...expected,
          ]}] vs [${[...cols]}]`,
        );
      }
    });
  }

  assert(
    result[2][0].publishedSchema,
    () => `Invalid publishedSchema result ${BigIntJSON.stringify(result[2])}`,
  );

  const schema = v.parse(result[2][0].publishedSchema, publishedSchema);
  const info = {
    publications: v.parse(result[1], publicationsResultSchema),
    ...schema,
  };
  skippedIndexDiagnostics.set(info, getSkippedIndexDiagnostics(schema));
  return info;
}
