import SQLite3Database from '@rocicorp/zero-sqlite3';
import {must} from '../../shared/src/must.ts';
import type {AccessPlan} from '../../zql/src/planner/planner-connection.ts';
import type {Statement} from './db.ts';

/**
 * Loop information returned by SQLite's scanstatus API.
 */
export type ScanstatusLoop = {
  /** Position in the statement's list of loops */
  readonly idx: number;
  /** Unique identifier for this loop */
  readonly selectId: number;
  /** Parent loop ID, or 0 for root loops */
  readonly parentId: number;
  /** Estimated rows emitted per turn of parent loop */
  readonly est: number;
  /** EXPLAIN text for this loop to determine: b-tree vs list subquery */
  readonly explain: string;
};

/**
 * Describes how SQLite reads the rows, from the EXPLAIN text of the
 * statement's top-level loops, e.g.:
 *
 * - `SEARCH issue USING INDEX issue_project (projectID=?)`
 * - `SCAN comment USING INDEX sqlite_autoindex_comment_1` (every row, in the
 *   order of the index)
 * - `SCAN issue` (every row, in table order)
 * - `USE TEMP B-TREE FOR ORDER BY` (a full sort)
 * - `USE TEMP B-TREE FOR LAST TERM OF ORDER BY` or `... RIGHT PART OF ORDER
 *   BY` (sorting runs of rows that tie on the index)
 */
export function accessPlan(
  loops: readonly ScanstatusLoop[],
): Pick<AccessPlan, 'access' | 'sort'> {
  const [first, ...rest] = loops.filter(loop => loop.parentId === 0);
  let sort: AccessPlan['sort'] = 'none';
  for (const {explain} of rest) {
    if (
      explain.startsWith('USE TEMP B-TREE FOR') &&
      explain.includes('ORDER BY')
    ) {
      sort = explain === 'USE TEMP B-TREE FOR ORDER BY' ? 'full' : 'partial';
    }
  }
  return {
    access: first?.explain.startsWith('SCAN ') ? 'scan' : 'search',
    sort,
  };
}

/**
 * Gets scanstatus loop information from a prepared statement.
 * Iterates through all query elements and extracts loop statistics.
 *
 * Uses SQLITE_SCANSTAT_COMPLEX flag (1) to get all loops including sorting operations.
 *
 * @param stmt Prepared statement to get scanstatus from
 * @returns Array of loop information, or empty array if scanstatus unavailable
 */
export function getScanstatusLoops(stmt: Statement): readonly ScanstatusLoop[] {
  const loops: ScanstatusLoop[] = [];

  // Iterate through query elements by incrementing idx until we get undefined
  // which indicates we've reached the end
  for (let idx = 0; ; idx++) {
    const selectId = stmt.scanStatus(
      idx,
      SQLite3Database.SQLITE_SCANSTAT_SELECTID,
      1,
    );

    if (selectId === undefined) {
      break;
    }

    // A MULTI-INDEX OR nested in a branch of another one gets a scanstatus
    // entry without an OP_Explain: SQLite reports its SELECTID and PARENTID
    // as -1 and its EXPLAIN as NULL. The nested OR's own `MULTI-INDEX OR` and
    // `INDEX n` loops are reported separately, and the entry is never a
    // top-level loop, so nothing the estimate reads is lost by skipping it.
    if (selectId === -1) {
      continue;
    }

    loops.push({
      idx,
      selectId: must(selectId),
      parentId: must(
        stmt.scanStatus(idx, SQLite3Database.SQLITE_SCANSTAT_PARENTID, 1),
      ),
      explain: must(
        stmt.scanStatus(idx, SQLite3Database.SQLITE_SCANSTAT_EXPLAIN, 1),
      ),
      est: must(stmt.scanStatus(idx, SQLite3Database.SQLITE_SCANSTAT_EST, 1)),
    });
  }

  return loops.sort((a, b) => a.selectId - b.selectId);
}
