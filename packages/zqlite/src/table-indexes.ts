import type {SQLQuery} from '@databases/sql';
import type {Database} from './db.ts';
import {indexWhereClause} from './index-where.ts';
import {sql} from './internal/sql.ts';

export type TableIndex = {
  readonly name: string;
  readonly isUnique: boolean;
  /** `null` for an expression. */
  readonly columns: readonly (string | null)[];
  /** The `WHERE` of a partial index. */
  readonly predicate: SQLQuery | undefined;
};

/**
 * Reads the indexes of a table, with those that SQLite made for its keys. A
 * partial index whose `WHERE` cannot be read is left out.
 */
export function readIndexes(
  db: Database,
  tableName: string,
): readonly TableIndex[] {
  return db
    .prepare(
      // Nothing of an index but its `WHERE` takes a scan of the whole schema.
      `SELECT name, "unique" AS isUnique,
              (SELECT json_group_array(name ORDER BY seqno)
                 FROM pragma_index_info(list.name)) AS columnsJSON,
              CASE WHEN partial THEN
                (SELECT sql FROM sqlite_master
                  WHERE type = 'index' AND name = list.name)
              END AS partialSQL
         FROM pragma_index_list(?) AS list
         ORDER BY name`,
    )
    .all<{
      name: string;
      isUnique: number;
      columnsJSON: string;
      partialSQL: string | null;
    }>(tableName)
    .flatMap(({name, isUnique, columnsJSON, partialSQL}) => {
      const index = {
        name,
        isUnique: isUnique !== 0,
        columns: JSON.parse(columnsJSON),
      };
      if (partialSQL === null) {
        return {...index, predicate: undefined};
      }
      const clause = indexWhereClause(partialSQL);
      return clause === undefined
        ? []
        : {...index, predicate: sql`(${sql.__dangerous__rawValue(clause)})`};
    });
}
