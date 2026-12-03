import type {LogContext} from '@rocicorp/logger';
import * as v from '../../../../../shared/src/valita.ts';
import type {Database} from '../../../../../zqlite/src/db.ts';
import {recreateLiteIndexStatement} from '../../../db/lite-index-where.ts';
import {listIndexes} from '../../../db/lite-tables.ts';
import {indexSpec, type IndexSpec} from '../../../db/specs.ts';
import {id} from '../../../types/sql.ts';
import {AutoResetSignal} from '../../change-streamer/schema/tables.ts';

/**
 * The table in which replica schema v20 stores the upstream definitions of the
 * replica's indexes, keyed by replica index name. This release never writes
 * it.
 */
const INDEX_METADATA_TABLE = '_zero.index_metadata';

/**
 * The columns of {@link INDEX_METADATA_TABLE} as v20 creates it, which this
 * release takes as format 1: one row per replica index, its `spec` an
 * {@link IndexSpec} as JSON. A release that changes the table must change it
 * in a way this release doesn't recognize (e.g. by adding a format column), so
 * that rolling back to this release resyncs the replica rather than misread it.
 */
const FORMAT_1_COLUMNS = ['name', 'spec', 'tableName'];

/**
 * Undoes, when rolled back from v20, what v20 does to the replica's indexes,
 * so that this release runs on the replica it expects.
 *
 * v20 appends the table's primary key to each non-unique replica index and
 * records the upstream definitions in `_zero.index_metadata`. This release
 * doesn't know about either:
 *
 * - It can't drop a column that an index lists, so an upstream `DROP COLUMN`
 *   of a former primary key column would stop replication.
 * - It doesn't keep `_zero.index_metadata` up to date, so that rolling forward
 *   would have to trust definitions that are stale.
 *
 * So each non-unique index whose columns differ from its stored definition is
 * rebuilt with the stored columns, keeping its `WHERE` clause, and the table is
 * dropped. Rolling forward then upgrades the replica as if for the first time.
 *
 * Nothing is done if the table doesn't exist, since the version numbers may
 * not match what is on the replica. If the table isn't in a format this
 * release knows, the replica is reset.
 *
 * Runs in the transaction that lowers the replica's data version (see
 * `RollbackMigrationMap`).
 */
export function restoreUpstreamIndexes(lc: LogContext, db: Database): void {
  const columns = db
    .prepare(/*sql*/ `SELECT "name" FROM pragma_table_info(?) ORDER BY "name"`)
    .all<{name: string}>(INDEX_METADATA_TABLE)
    .map(c => c.name);
  if (columns.length === 0) {
    return;
  }
  if (columns.join() !== FORMAT_1_COLUMNS.join()) {
    throw new AutoResetSignal(
      `${INDEX_METADATA_TABLE} has unknown columns (${columns.join(', ')})`,
    );
  }
  const stored = db
    .prepare(
      /*sql*/ `SELECT "tableName", "name", "spec" FROM "${INDEX_METADATA_TABLE}"`,
    )
    .all<{tableName: string; name: string; spec: string}>()
    .map(({name, spec}) => ({name, spec: parseSpec(name, spec)}));

  const live = new Map(listIndexes(db).map(idx => [idx.name, idx]));
  const columnsOf = db.prepare(
    /*sql*/ `SELECT "name" FROM pragma_table_info(?)`,
  );

  let rebuilt = 0;
  for (const {name, spec} of stored) {
    const idx = live.get(name);
    if (!idx || idx.unique) {
      // Unique indexes never get the key appended.
      continue;
    }
    if (sameColumns(idx.columns, spec.columns)) {
      continue;
    }
    const tableColumns = new Set(
      columnsOf.all<{name: string}>(idx.tableName).map(c => c.name),
    );
    const missing = Object.keys(spec.columns).filter(c => !tableColumns.has(c));
    if (missing.length > 0) {
      lc.warn?.(
        `Stored definition of index ${name} names columns that ${idx.tableName} ` +
          `lacks (${missing.join(', ')}); leaving it as is`,
      );
      continue;
    }
    const create = recreateLiteIndexStatement(db, {
      tableName: idx.tableName,
      name,
      columns: spec.columns,
      unique: false,
    });
    if (create === undefined) {
      lc.warn?.(
        `Could not read the WHERE clause of partial index ${name}; leaving it as is`,
      );
      continue;
    }
    db.exec(`DROP INDEX ${id(name)}`);
    db.exec(create);
    rebuilt++;
  }
  db.exec(/*sql*/ `DROP TABLE "${INDEX_METADATA_TABLE}"`);
  lc.info?.(
    `Restored ${rebuilt} replica indexes to their upstream definitions ` +
      `after a rollback from v20`,
  );
}

function parseSpec(name: string, json: string): IndexSpec {
  try {
    return v.parse(JSON.parse(json), indexSpec, 'passthrough');
  } catch (e) {
    throw new AutoResetSignal(
      `${INDEX_METADATA_TABLE} has an unknown definition of index ${name}`,
      {cause: e},
    );
  }
}

function sameColumns(
  a: Readonly<Record<string, 'ASC' | 'DESC'>>,
  b: Readonly<Record<string, 'ASC' | 'DESC'>>,
): boolean {
  const ae = Object.entries(a);
  const be = Object.entries(b);
  return (
    ae.length === be.length &&
    ae.every(([c, dir], i) => be[i][0] === c && be[i][1] === dir)
  );
}
