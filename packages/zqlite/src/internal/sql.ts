import {escapeSQLiteIdentifier} from '@databases/escape-identifier';
import type {FormatConfig, SQLQuery} from '@databases/sql';
import sql from '@databases/sql';

const sqliteFormat: FormatConfig = {
  escapeIdentifier: str => escapeSQLiteIdentifier(str),
  formatValue: value => ({placeholder: '?', value}),
};

/**
 * SQLite does not look at a value behind a unary `+`. It plans a statement anew
 * for the other ones, if it has samples of a table or to seek the beginning of
 * the pattern of a `GLOB`.
 */
const plannedOnceFormat: FormatConfig = {
  ...sqliteFormat,
  formatValue: value => ({placeholder: '+?', value}),
};

export function compile(sql: SQLQuery): string {
  return sql.format(sqliteFormat).text;
}

export function format(sql: SQLQuery) {
  return sql.format(sqliteFormat);
}

/** Like {@link format}, for a statement with one plan whatever its values are. */
export function formatPlannedOnce(sql: SQLQuery) {
  return sql.format(plannedOnceFormat);
}

export {sql};
