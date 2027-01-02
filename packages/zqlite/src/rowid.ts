const ROWID_NAMES = ['rowid', '_rowid_', 'oid'] as const;

/**
 * A name for the rowid of a table with `columns`, which are in lower case: a
 * column with one of its names hides it. `undefined` if they hide every name.
 */
export function rowidName(columns: ReadonlySet<string>): string | undefined {
  return ROWID_NAMES.find(name => !columns.has(name));
}
