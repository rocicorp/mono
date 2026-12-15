import type {Row} from '../../../zero-protocol/src/data.ts';
import {isKeyedAggregateTableName} from '../../../zql/src/builder/builder.ts';
import {
  AGGREGATE_KEY_COLUMN,
  AGGREGATE_PAYLOAD_COLUMNS,
} from '../../../zql/src/ivm/aggregate.ts';

// The replicated row-version column the server stamps on synced rows; not part
// of an aggregate's key. (Mirrors zero-cache's ZERO_VERSION_COLUMN_NAME, which
// is server-side; inlined here to avoid a server dependency.)
export const ROW_VERSION_COLUMN = '_0_version';

/**
 * The key columns of a row of the synthetic aggregate table `tableName`:
 * `_0_key` for a top-level aggregate's or a grouped query's, which also
 * carries the columns it encodes, and otherwise, for a relationship aggregate's,
 * every column except the payload and the row-version, sorted. The table
 * name decides, not the row, so a relationship aggregate's key is the same
 * whatever its columns are named.
 */
export function aggregateRowKeyColumns(tableName: string, row: Row): string[] {
  if (isKeyedAggregateTableName(tableName)) {
    return [AGGREGATE_KEY_COLUMN];
  }
  return Object.keys(row)
    .filter(k => !AGGREGATE_PAYLOAD_COLUMNS.has(k) && k !== ROW_VERSION_COLUMN)
    .sort();
}
