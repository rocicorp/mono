import type {Database} from '../../../zqlite/src/db.ts';
import {indexWhereClause} from '../../../zqlite/src/index-where.ts';
import {createLiteIndexStatement} from './create.ts';
import type {LiteIndexSpec} from './specs.ts';

const TRAILING_SEMICOLON = /;\s*$/;

/**
 * Returns the statement that recreates the existing replica index
 * `index.name` with the columns of `index`, keeping the `WHERE` clause the
 * replica has for it. The clause is read from SQLite rather than taken from
 * `index.predicate`, since indexes that predate `_zero.index_metadata` have no
 * stored predicate, and SQLite's copy follows renames.
 *
 * Returns `undefined` if the index is partial but its clause can't be read,
 * in which case recreating it would drop the clause. If no such index exists,
 * returns the statement that creates `index` as specified.
 */
export function recreateLiteIndexStatement(
  db: Database,
  index: LiteIndexSpec,
): string | undefined {
  const live = db
    .prepare(
      `SELECT idx.sql AS sql, info.partial AS partial
         FROM sqlite_master AS idx
         JOIN pragma_index_list(idx.tbl_name) AS info ON info.name = idx.name
        WHERE idx.type = 'index' AND idx.name = ?`,
    )
    .get<{sql: string | null; partial: number}>(index.name);
  if (!live) {
    return createLiteIndexStatement(index);
  }
  const {predicate: _, ...columnsOnly} = index;
  if (!live.partial) {
    return createLiteIndexStatement(columnsOnly);
  }
  const where = live.sql ? indexWhereClause(live.sql) : undefined;
  if (where === undefined) {
    return undefined;
  }
  // Partial indexes are never unique on the replica (see
  // createLiteIndexStatement).
  const base = createLiteIndexStatement({...columnsOnly, unique: false});
  return `${base.replace(TRAILING_SEMICOLON, '')} WHERE ${where};`;
}
