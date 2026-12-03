import type {Database} from '../../../zqlite/src/db.ts';
import {createLiteIndexStatement} from './create.ts';
import type {LiteIndexSpec} from './specs.ts';

const TRAILING_SEMICOLON = /;\s*$/;

const DOUBLE_QUOTE = 0x22; // "
const SINGLE_QUOTE = 0x27; // '
const BACKTICK = 0x60; // `
const OPEN_BRACKET = 0x5b; // [
const DASH = 0x2d; // -
const SLASH = 0x2f; // /
const STAR = 0x2a; // *
const OPEN_PAREN = 0x28; // (
const CLOSE_PAREN = 0x29; // )
const UPPER_W = 0x57; // W
const LOWER_W = 0x77; // w

/**
 * Returns the text after the top-level `WHERE` of a `CREATE INDEX` statement,
 * or `undefined` if it has none.
 *
 * Quoted identifiers, string literals and comments are skipped, so a column
 * named, say, `x) WHERE y` is not taken for the clause.
 */
export function indexWhereClause(sql: string): string | undefined {
  let depth = 0;
  for (let i = 0; i < sql.length; i++) {
    const c = sql.charCodeAt(i);
    switch (c) {
      case DOUBLE_QUOTE:
      case SINGLE_QUOTE:
      case BACKTICK: {
        // Skip to the closing quote. A doubled quote is an escaped quote.
        for (i++; i < sql.length; i++) {
          if (sql.charCodeAt(i) === c) {
            if (sql.charCodeAt(i + 1) === c) {
              i++;
            } else {
              break;
            }
          }
        }
        break;
      }
      case OPEN_BRACKET:
        i = sql.indexOf(']', i + 1);
        if (i === -1) {
          return undefined;
        }
        break;
      case DASH:
        if (sql.charCodeAt(i + 1) === DASH) {
          const end = sql.indexOf('\n', i + 2);
          i = end === -1 ? sql.length : end;
        }
        break;
      case SLASH:
        if (sql.charCodeAt(i + 1) === STAR) {
          const end = sql.indexOf('*/', i + 2);
          if (end === -1) {
            return undefined;
          }
          i = end + 1;
        }
        break;
      case OPEN_PAREN:
        depth++;
        break;
      case CLOSE_PAREN:
        depth--;
        break;
      default:
        if (
          depth === 0 &&
          (c === UPPER_W || c === LOWER_W) &&
          sql.slice(i, i + 5).toUpperCase() === 'WHERE' &&
          !isIdentifierChar(sql.charCodeAt(i - 1)) &&
          !isIdentifierChar(sql.charCodeAt(i + 5))
        ) {
          return sql
            .slice(i + 5)
            .trim()
            .replace(TRAILING_SEMICOLON, '');
        }
    }
  }
  return undefined;
}

/** `[A-Za-z0-9_$]`. Out-of-range positions give `NaN`, which is not. */
function isIdentifierChar(c: number): boolean {
  return (
    (c >= 0x61 && c <= 0x7a) || // a-z
    (c >= 0x41 && c <= 0x5a) || // A-Z
    (c >= 0x30 && c <= 0x39) || // 0-9
    c === 0x5f || // _
    c === 0x24 // $
  );
}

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
