import {assert} from '../../shared/src/asserts.ts';
import {must} from '../../shared/src/must.ts';
import type {Condition, Ordering} from '../../zero-protocol/src/ast.ts';
import type {SchemaValue} from '../../zero-types/src/schema-value.ts';
import {transformFilters} from '../../zql/src/builder/filter.ts';
import type {
  ConnectionCostModel,
  CostModelCost,
} from '../../zql/src/planner/planner-connection.ts';
import type {PlannerConstraint} from '../../zql/src/planner/planner-constraint.ts';
import type {Database, Statement} from './db.ts';
import {compileInline} from './internal/sql-inline.ts';
import {buildSelectQuery} from './query-builder.ts';
import {
  accessPlan,
  getScanstatusLoops,
  type ScanstatusLoop,
} from './scan-status.ts';
import {SQLiteStatFanout} from './sqlite-stat-fanout.ts';

/**
 * Creates a SQLite-based cost model for query planning.
 * Uses SQLite's scanstatus API to estimate query costs based on the actual
 * SQLite query planner's analysis.
 *
 * @param db Database instance for preparing statements
 * @param tableSpecs Map of table names to their table specs with ZQL schemas
 * @returns ConnectionCostModel function for use with the planner
 */
export function createSQLiteCostModel(
  db: Database,
  tableSpecs: Map<string, {zqlSpec: Record<string, SchemaValue>}>,
): ConnectionCostModel {
  const fanoutEstimator = new SQLiteStatFanout(db);
  const tableRows = tableRowsReader(db);
  return (
    tableName: string,
    sort: Ordering,
    filters: Condition | undefined,
    constraint: PlannerConstraint | undefined,
  ): CostModelCost => {
    // Transform filters to remove correlated subqueries.
    //
    // We use `transformFilters` (the same function the runtime uses to
    // decide what to push to the source at connection time). It returns:
    // - For AND: the non-CSQ conjuncts (a *superset* of the original).
    // - For OR with any CSQ branch: `undefined` (the OR-with-CSQ is not
    //   pushable, and matches a strict superset of any single branch).
    //
    // This matches what the runtime actually applies at the source. A
    // previous implementation here had wrong OR semantics — it dropped the
    // CSQ branch and returned the simple branch alone, which is a strict
    // *subset* of the original OR's match set, causing the cost model to
    // under-estimate scan rows for OR-with-CSQ shapes and biasing the
    // planner toward semi-join plans. See the comment in
    // `packages/zql/src/builder/filter.ts:transformFilters`.
    const noSubqueryFilters = transformFilters(filters).filters;

    // Build the SQL query using the same logic as actual queries
    const {zqlSpec} = must(tableSpecs.get(tableName));

    const query = buildSelectQuery(
      tableName,
      zqlSpec,
      constraint,
      noSubqueryFilters,
      sort,
      undefined, // reverse is undefined here
      undefined, // start is undefined here
    );

    // Use compileInline to inline actual values into the SQL for cost estimation.
    // This allows SQLite's query planner to see real values and make better decisions
    // about index usage and query plans. This is safe here because it's only used for
    // cost estimation, not for executing user-facing queries (which use parameterized
    // queries via the standard compile() function).
    const sql = compileInline(query);

    // Prepare statement to get scanstatus information
    const stmt = db.prepare(sql);

    // Get scanstatus loops from the prepared statement
    const loops = getScanstatusLoops(stmt);

    // Scanstatus should always be available - if we get no loops, something is wrong
    assert(
      loops.length > 0,
      `Expected scanstatus to return at least one loop for query: ${sql}`,
    );

    const ret = estimateCost(loops, (columns: string[]) =>
      fanoutEstimator.getFanout(tableName, columns),
    );

    return {
      ...ret,
      plan: {...accessPlan(loops), tableRows: tableRows(tableName)},
    };
  };
}

/**
 * Returns a function that reads the number of rows in a table from
 * `sqlite_stat1`, or `undefined` if the table has not been analyzed.
 *
 * The counts are cached: they only feed plan warnings, for which the count
 * as of the first plan is close enough.
 */
function tableRowsReader(db: Database): (table: string) => number | undefined {
  let stmt: Statement | undefined;
  const read = (table: string): number | undefined => {
    try {
      stmt ??= db.prepare(
        'SELECT stat FROM sqlite_stat1 WHERE tbl = ? LIMIT 1',
      );
      // Every row for a table starts with the number of rows in the table.
      const row = stmt.get<{stat: string} | undefined>(table);
      const rows = row ? parseInt(row.stat, 10) : NaN;
      return Number.isNaN(rows) ? undefined : rows;
    } catch {
      // sqlite_stat1 does not exist until the database is analyzed.
      return undefined;
    }
  };
  // Tables without statistics are cached too, as `undefined`.
  const cache = new Map<string, number | undefined>();
  return table => {
    if (!cache.has(table)) {
      cache.set(table, read(table));
    }
    return cache.get(table);
  };
}

/**
 * Estimates the cost of a query based on scanstats from sqlite3_stmt_scanstatus_v2
 */
function estimateCost(
  scanstats: readonly ScanstatusLoop[],
  fanout: CostModelCost['fanout'],
): CostModelCost {
  // Sort by selectId to process in execution order
  const sorted = scanstats.toSorted((a, b) => a.selectId - b.selectId);

  let totalRows = 0;
  let totalCost = 0;

  // Identify if there are multiple top-level (parentId=0) operations
  // If so, the first is typically the scan, and subsequent ones are sorts
  const topLevelOps = sorted.filter(s => s.parentId === 0);

  // We only consider top level ops since ZQL queries are single-table when hitting SQLite.
  // We do have a nested op in the case of `WHERE x IN (:arg)` but it is negligible
  // assuming :arg is small.
  let firstLoop = true;
  for (const op of topLevelOps) {
    if (firstLoop) {
      // First top-level op is the main scan
      // and determines the total number of rows output.
      totalRows = op.est;
      firstLoop = false;
    } else {
      if (op.explain.includes('ORDER BY')) {
        totalCost += btreeCost(totalRows);
      }
    }
  }

  return {
    rows: totalRows,
    startupCost: totalCost,
    fanout,
  };
}

export function btreeCost(rows: number): number {
  // B-Tree construction is ~O(n log n) so we estimate the cost as such.
  // We divide the cost by 10 because sorting in SQLite is ~10x faster
  // than bringing the data into JS and sorting there.
  return (rows * Math.log2(rows)) / 10;
}
