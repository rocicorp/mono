import type {LogContext} from '@rocicorp/logger';
import {newArray} from '../../../shared/src/arrays.ts';
import {getOrInsertComputed} from '../../../shared/src/map.ts';
import {must} from '../../../shared/src/must.ts';
import {assignProperty} from '../../../shared/src/objects.ts';
import {difference} from '../../../shared/src/set-utils.ts';
import * as v from '../../../shared/src/valita.ts';
import {primaryKeySchema} from '../../../zero-protocol/src/primary-key.ts';
import type {Database} from '../../../zqlite/src/db.ts';
import {
  ColumnMetadataStore,
  metadataToLiteTypeString,
} from '../services/replicator/schema/column-metadata.ts';
import {TableMetadataTracker} from '../services/replicator/schema/table-metadata.ts';
import {
  isArray,
  isEnum,
  liteTypeToZqlValueType,
  mapLiteDataTypeToZqlSchemaValue,
  nullableUpstream,
} from '../types/lite.ts';
import * as PostgresTypeClass from './postgres-type-class-enum.ts';
import type {
  LiteAndZqlSpec,
  LiteIndexSpec,
  LiteTableSpec,
  MutableLiteIndexSpec,
  MutableLiteTableSpec,
} from './specs.ts';

type ColumnInfo = {
  table: string;
  name: string;
  type: string;
  notNull: number;
  dflt: string | null;
  keyPos: number;
};

export type LiteTableSpecWithReplicationStatus = LiteTableSpec & {
  readonly backfilling?: string[];
  readonly minRowVersion?: string | null;
};

type MutableLiteTableSpecWithReplicationStatus = MutableLiteTableSpec & {
  backfilling: string[];
  minRowVersion: string | null;
};

export function listTables(
  db: Database,
  useColumnMetadata = true,
  useTableMetadata = true,
): LiteTableSpecWithReplicationStatus[] {
  const columns = db
    .prepare(
      `
      SELECT
        m.name as "table",
        p.name as name,
        p.type as type,
        p."notnull" as "notNull",
        p.dflt_value as "dflt",
        p.pk as keyPos
      FROM sqlite_master as m
      LEFT JOIN pragma_table_info(m.name) as p
      WHERE m.type = 'table'
      AND m.name NOT LIKE 'sqlite_%'
      AND m.name NOT LIKE '_zero.%'
      AND m.name NOT LIKE '_litestream_%'
      `,
    )
    .all() as ColumnInfo[];

  // The table metadata table does not exist yet at the start of an initial
  // sync, when the first replication status event is published.
  const minRowVersions =
    useTableMetadata &&
    db
      .prepare(
        `SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_zero.tableMetadata'`,
      )
      .get()
      ? new TableMetadataTracker(db).getMinRowVersions()
      : new Map<string, string>();
  const tables: LiteTableSpecWithReplicationStatus[] = [];
  let table: MutableLiteTableSpecWithReplicationStatus | undefined;

  columns.forEach(col => {
    if (col.table !== table?.name) {
      // New table
      table = {
        name: col.table,
        columns: {},
        backfilling: [],
        minRowVersion: minRowVersions.get(col.table) ?? null,
      };
      tables.push(table);
    }

    // Try to read from metadata table first, fall back to SQLite column type
    let dataType: string;
    let elemPgTypeClass:
      | typeof PostgresTypeClass.Base
      | typeof PostgresTypeClass.Enum
      | null;

    const metadata = useColumnMetadata
      ? ColumnMetadataStore.getInstance(db)?.getColumn(col.table, col.name)
      : undefined;
    if (metadata) {
      // Read from metadata table and convert to pipe notation
      dataType = metadataToLiteTypeString(metadata);
      elemPgTypeClass = metadata.isArray
        ? metadata.isEnum
          ? PostgresTypeClass.Enum
          : PostgresTypeClass.Base
        : null;
    } else {
      // Fall back to reading from SQLite column type (pipe notation)
      dataType = col.type;
      elemPgTypeClass = isArray(col.type)
        ? isEnum(col.type)
          ? PostgresTypeClass.Enum
          : PostgresTypeClass.Base
        : null;
    }

    assignProperty(table.columns, col.name, {
      pos: Object.keys(table.columns).length + 1,
      dataType,
      characterMaximumLength: null,
      notNull: col.notNull !== 0,
      dflt: col.dflt,
      elemPgTypeClass,
    });
    if (metadata?.isBackfilling) {
      table.backfilling.push(col.name);
    }
    if (col.keyPos) {
      table.primaryKey ??= [];
      while (table.primaryKey.length < col.keyPos) {
        table.primaryKey.push('');
      }
      table.primaryKey[col.keyPos - 1] = col.name;
    }
  });

  return tables;
}

/**
 * An index as it exists on the replica. SQLite retains only the DDL text of a
 * partial index, not a structured predicate, so replica indexes report a
 * `partial` flag in place of the {@link LiteIndexSpec.predicate}.
 */
export type ReplicaIndexSpec = Omit<LiteIndexSpec, 'predicate'> & {
  readonly partial?: boolean | undefined;
};

type MutableReplicaIndexSpec = Omit<MutableLiteIndexSpec, 'predicate'> & {
  partial?: boolean | undefined;
};

export function listIndexes(db: Database): ReplicaIndexSpec[] {
  const indexes = db
    .prepare(
      `SELECT 
         idx.name as indexName, 
         idx.tbl_name as tableName, 
         info."unique" as "unique",
         info.partial as partial,
         col.name as column,
         CASE WHEN col.desc = 0 THEN 'ASC' ELSE 'DESC' END as dir
      FROM sqlite_master as idx
       JOIN pragma_index_list(idx.tbl_name) AS info ON info.name = idx.name
       JOIN pragma_index_xinfo(idx.name) as col
       WHERE idx.type = 'index' AND 
             col.key = 1 AND
             idx.tbl_name NOT LIKE '_zero.%'
       ORDER BY idx.name, col.seqno ASC`,
    )
    .all() as {
    indexName: string;
    tableName: string;
    unique: number;
    partial: number;
    column: string;
    dir: 'ASC' | 'DESC';
  }[];

  const ret: MutableReplicaIndexSpec[] = [];
  for (const {
    indexName: name,
    tableName,
    unique,
    partial,
    column,
    dir,
  } of indexes) {
    if (ret.at(-1)?.name === name) {
      // Aggregate multiple column names into the array.
      assignProperty(must(ret.at(-1)).columns, column, dir);
    } else {
      ret.push({
        tableName,
        name,
        columns: {[column]: dir},
        unique: unique !== 0,
        ...(partial === 0 ? {} : {partial: true}),
      });
    }
  }

  return ret;
}

export type ZqlSpecOptions = {
  /**
   * Controls whether to include backfilling columns in the computed
   * LiteAndZqlSpec. In general, backfilling columns should be include
   * in "replication" logic (copying data from upstream to the replica),
   * and excluded from "sync" logic (sending data from the replica to
   * clients).
   */
  includeBackfillingColumns: boolean;
};

/**
 * Computes a TableSpec "view" of the replicated data that is
 * suitable for processing / consumption for the client. This
 * includes:
 * * excluding tables without a PRIMARY KEY or UNIQUE INDEX
 * * excluding columns with types that are not supported by ZQL
 * * choosing columns to use as the primary key amongst those
 *   in unique indexes
 *
 * @param tableSpecs an optional map to reset and populate
 * @param fullTables an optional map to receive the full table specs,
 *        which may include tables and columns that are not synced to
 *        the client because they lack a primary key or are of unsupported
 *        data types.
 */
export function computeZqlSpecs(
  lc: LogContext,
  replica: Database,
  opts: ZqlSpecOptions,
  tableSpecs: Map<string, LiteAndZqlSpec> = new Map(),
  fullTables?: Map<string, LiteTableSpecWithReplicationStatus>,
): Map<string, LiteAndZqlSpec> {
  return computeZqlSpecsFromLiteSpecs(
    listTables(replica),
    listIndexes(replica),
    opts,
    tableSpecs,
    fullTables,
    lc,
  );
}

function isPartialIndex(idx: LiteIndexSpec | ReplicaIndexSpec): boolean {
  return (
    ('predicate' in idx && idx.predicate !== undefined) ||
    ('partial' in idx && idx.partial === true)
  );
}

export function computeZqlSpecsFromLiteSpecs(
  tables: LiteTableSpecWithReplicationStatus[],
  indexes: readonly (LiteIndexSpec | ReplicaIndexSpec)[],
  {includeBackfillingColumns}: ZqlSpecOptions,
  tableSpecs: Map<string, LiteAndZqlSpec> = new Map(),
  fullTables?: Map<string, LiteTableSpecWithReplicationStatus>,
  lc?: LogContext,
): Map<string, LiteAndZqlSpec> {
  tableSpecs.clear();
  fullTables?.clear();

  const uniqueIndexColumns = new Map<string, string[][]>();
  // A partial unique index only constrains the rows matching its predicate,
  // so it cannot serve as a row key.
  for (const {tableName, columns} of indexes.filter(
    idx => idx.unique && !isPartialIndex(idx),
  )) {
    getOrInsertComputed(uniqueIndexColumns, tableName, newArray).push(
      Object.keys(columns),
    );
  }

  tables.forEach(fullTable => {
    fullTables?.set(fullTable.name, fullTable);

    const backfilling = new Set(fullTable.backfilling);
    // Only include columns that:
    // - have a defined ZQL Value
    // - aren't backfilling if `includeBackfillingColumns` is false
    const visibleColumns = Object.entries(fullTable.columns).filter(
      ([col, {dataType}]) =>
        liteTypeToZqlValueType(dataType) &&
        (includeBackfillingColumns || !backfilling.has(col)),
    );
    const notNullColumns = new Set(
      visibleColumns
        .filter(
          ([col, {dataType}]) =>
            !nullableUpstream(dataType) || fullTable.primaryKey?.includes(col),
        )
        .map(([col]) => col),
    );

    const uniqueKeys = uniqueIndexColumns.get(fullTable.name) ?? [];
    // Examine all column combinations that can serve as a primary key,
    // i.e. excluding indexes over nullable or unsynced columns.
    const keys = uniqueKeys.filter(
      key => difference(new Set(key), notNullColumns).size === 0,
    );
    if (keys.length === 0) {
      // Only include tables with a row key.
      //
      // Note that this will automatically exclude tables that are being
      // backfilled (when includeBackfillingColumns is `false`) since candidate
      // keys only include visible columns.
      lc?.debug?.(
        `not syncing table ${fullTable.name} because it ` +
          (backfilling.size ? 'is being backfilled' : 'has no primary key'),
      );
      return;
    }
    // Pick the "best" (i.e. shortest) key for default IVM operations.
    const primaryKey = keys.sort(keyCmp)[0];

    const tableSpec = {
      ...fullTable,
      columns: Object.fromEntries(visibleColumns),
      primaryKey: v.parse(primaryKey, primaryKeySchema),
      uniqueKeys: uniqueKeys.map(key => v.parse(key, primaryKeySchema)),
      allPotentialPrimaryKeys: keys.map(key => v.parse(key, primaryKeySchema)),
      minRowVersion: fullTable.minRowVersion ?? null,
    };

    tableSpecs.set(tableSpec.name, {
      tableSpec,
      zqlSpec: Object.fromEntries(
        Object.entries(tableSpec.columns).map(([name, {dataType}]) => [
          name,
          mapLiteDataTypeToZqlSchemaValue(dataType),
        ]),
      ),
    });
  });
  return tableSpecs;
}

export function mustGetTableSpec(
  tableSpecs: Map<string, LiteAndZqlSpec>,
  tableName: string,
): LiteAndZqlSpec {
  const tableSpec = tableSpecs.get(tableName);
  if (!tableSpec) {
    throw new Error(
      `table '${tableName}' is not one of: ${[...tableSpecs.keys()]
        .filter(t => !t.includes('.') && !t.startsWith('_litestream_'))
        .sort()}. ` +
        `Check the spelling and ensure that the table has a primary key.`,
    );
  }
  return tableSpec;
}

// Deterministic comparator for favoring shorter row keys.
function keyCmp(a: string[], b: string[]) {
  if (a.length !== b.length) {
    return a.length - b.length; // Fewer columns are better.
  }
  for (let i = 0; i < a.length; i++) {
    if (a[i] < b[i]) {
      return -1;
    }
    if (a[i] > b[i]) {
      return 1;
    }
  }
  return 0;
}
