import {encodeFloat64AsString} from '../../../shared/src/float-to-ordered-string.ts';
import {h128} from '../../../shared/src/hash.ts';
import * as v from '../../../shared/src/valita.ts';
import {AGGREGATE_TABLE_PREFIX} from '../../../zero-protocol/src/aggregate-table.ts';
import type {CompoundKey} from '../../../zero-protocol/src/ast.ts';
import type {Row} from '../../../zero-protocol/src/data.ts';
import type {MutationID} from '../../../zero-protocol/src/mutation-id.ts';
import {
  primaryKeyValueSchema,
  type PrimaryKeyValue,
} from '../../../zero-protocol/src/primary-key.ts';
import {isKeyedAggregateTableName} from '../../../zql/src/builder/builder.ts';
import {
  AGGREGATE_KEY_COLUMN,
  AGGREGATE_PAYLOAD_COLUMNS,
} from '../../../zql/src/ivm/aggregate.ts';
import {STORAGE_VERSION} from './storage-version.ts';

// The replicated row-version column the server stamps on synced rows; not part
// of an aggregate's key. (Mirrors zero-cache's ZERO_VERSION_COLUMN_NAME, which
// is server-side; inlined here to avoid a server dependency.)
export const ROW_VERSION_COLUMN = '_0_version';

const DESIRED_QUERIES_KEY_PREFIX = 'd/';
export const GOT_QUERIES_KEY_PREFIX = 'g/';
export const ENTITIES_KEY_PREFIX = 'e/';
/**
 * Synced aggregate results live outside `e/`. A client from before them loads
 * every `e/` row into a table of its schema and fails to open a database that
 * has rows of an `aggregate:` table there, while it skips keys outside `e/`.
 * Keeping them apart lets both versions share a database (STORAGE_VERSION).
 */
export const AGGREGATES_KEY_PREFIX = 'a/';
/** The prefixes of the rows the IVM sources hold, in key order. */
export const ROW_KEY_PREFIXES = [
  AGGREGATES_KEY_PREFIX,
  ENTITIES_KEY_PREFIX,
] as const;
export const MUTATIONS_KEY_PREFIX = 'm/';

export function toDesiredQueriesKey(clientID: string, hash: string): string {
  return DESIRED_QUERIES_KEY_PREFIX + clientID + '/' + hash;
}

export function desiredQueriesPrefixForClient(clientID: string): string {
  return DESIRED_QUERIES_KEY_PREFIX + clientID + '/';
}

export function toGotQueriesKey(hash: string): string {
  return GOT_QUERIES_KEY_PREFIX + hash;
}

export function toMutationResponseKey(mid: MutationID): string {
  return MUTATIONS_KEY_PREFIX + mid.clientID + '/' + mid.id;
}

export function toPrimaryKeyString(
  tableName: string,
  primaryKey: CompoundKey,
  value: Row,
): string {
  return rowKey(ENTITIES_KEY_PREFIX, tableName, primaryKey, value);
}

/**
 * From storage version 54 on, row keys sort as their primary keys do, so a
 * table read from the replica is already in primary key order and
 * `MemorySource.pushAdds` builds its index without sorting it. Before it a
 * compound key is a hash and a numeric key is `String(n)`, which puts 10
 * before 9. 54 rather than 53, because 1.11 canaries named their database
 * with 53 and stored the old keys in it.
 *
 * The version checks are literal comparisons at each site: the build inlines
 * STORAGE_VERSION, so they fold to `true` or `false` and a minifier drops the
 * encoding this build never stores. A parameter, or a constant holding the
 * 54, would not fold.
 */
function rowKey(
  prefix: string,
  tableName: string,
  primaryKey: CompoundKey,
  value: Row,
): string {
  if (primaryKey.length === 1) {
    const val = v.parse(value[primaryKey[0]], primaryKeyValueSchema);
    // A string or boolean already sorts as the primary key does.
    return (
      prefix +
      tableName +
      '/' +
      (STORAGE_VERSION >= 54 && typeof val === 'number'
        ? encodeFloat64AsString(val + 0)
        : val)
    );
  }

  const values = primaryKey.map(k => v.parse(value[k], primaryKeyValueSchema));
  if (STORAGE_VERSION >= 54) {
    return prefix + tableName + '/' + orderedCompoundKey(values);
  }
  const str = JSON.stringify(values);

  const idSegment = u128ToDecimal(h128(str));
  return prefix + tableName + '/' + idSegment;
}

/**
 * The longest compound key stored as is. A longer one is cut here and followed
 * by `\0` and the hash of the whole key, so it stays unique and bounded, and
 * sorts where its prefix does: only rows that agree on the whole prefix come
 * out of the replica in hash order rather than primary key order.
 */
const MAX_COMPOUND_KEY_LENGTH = 128;

/**
 * The values joined so that `compareUTF8` on the keys, which is how Replicache
 * orders them, is the primary key order: each string with `\0` as `\1\1` and
 * `\1` as `\1\2`, so no value contains the `\0` that separates the columns
 * and a value that is a prefix of another sorts first; numbers and booleans as
 * {@link encodeFloat64AsString} (of `n + 0`, so -0 and 0 are one key) and
 * `0`/`1`.
 */
function orderedCompoundKey(values: PrimaryKeyValue[]): string {
  let s = '';
  for (let i = 0; i < values.length; i++) {
    if (i > 0) {
      s += '\0';
    }
    const val = values[i];
    if (typeof val === 'string') {
      s +=
        val.includes('\0') || val.includes('\x01')
          ? val.replace(lowCharRe, escapeLowChar)
          : val;
    } else if (typeof val === 'number') {
      // `+ 0` folds -0 into 0, which compare equal as primary keys.
      s += encodeFloat64AsString(val + 0);
    } else {
      s += val ? '1' : '0';
    }
  }
  if (s.length > MAX_COMPOUND_KEY_LENGTH) {
    // Do not cut a surrogate pair in two.
    const end =
      MAX_COMPOUND_KEY_LENGTH -
      (highSurrogateRe.test(s[MAX_COMPOUND_KEY_LENGTH - 1]) ? 1 : 0);
    return s.slice(0, end) + '\0' + u128ToDecimal(h128(s));
  }
  return s;
}

const highSurrogateRe = /[\ud800-\udbff]/;
const lowCharRe = /[\0\x01]/g;
const escapeLowChar = (c: string) => (c === '\0' ? '\x01\x01' : '\x01\x02');

const E19 = 10n ** 19n;

/**
 * `String(x)` for an unsigned 128-bit `x`: the decimal form entity keys have
 * always used for compound primary keys, so it must not change.
 *
 * Chromium 148 (V8 14.8) takes ~4us to stringify a bigint wider than 64 bits
 * in base 10, against ~100ns in node 24, Firefox and WebKit; bigints that fit
 * in 64 bits stay fast everywhere. Splitting `x` into base-10^19 pieces, each
 * under 2^64, keeps every conversion on that fast path: ~35x faster in
 * Chromium and within ~10% elsewhere.
 */
function u128ToDecimal(x: bigint): string {
  if (x < E19) {
    return String(x);
  }
  const t = x / E19;
  const low = String(x % E19).padStart(19, '0');
  if (t < E19) {
    return String(t) + low;
  }
  return String(t / E19) + String(t % E19).padStart(19, '0') + low;
}

/**
 * The source (table) name of an `e/` or `a/` row key. An `a/` key leaves out
 * the `aggregate:` every aggregate table name starts with.
 */
export function sourceNameFromKey(key: string): string {
  // Both prefixes are two characters long.
  const slash = key.indexOf('/', ENTITIES_KEY_PREFIX.length);
  const name = key.slice(ENTITIES_KEY_PREFIX.length, slash);
  return key.startsWith(AGGREGATES_KEY_PREFIX)
    ? AGGREGATE_TABLE_PREFIX + name
    : name;
}

/**
 * The Replicache key for a synthetic aggregate row: `a/`, the table name
 * without its `aggregate:`, and the row's key. The key columns
 * are every column except the payload (`_0_value`, plus `_0_sum`/`_0_count`)
 * and the row-version, sorted so a `put` (full
 * row), a `del`/`update` (row key only), and an optimistic delta from a mutation
 * all produce the same key. Works for both top-level (`{_0_key: 0, …}`) and
 * relationship (`{…childFields, …}`) rows.
 */
export function aggregateRowKey(tableName: string, row: Row): string {
  const keyColumns = aggregateRowKeyColumns(tableName, row);
  return rowKey(
    AGGREGATES_KEY_PREFIX,
    tableName.slice(AGGREGATE_TABLE_PREFIX.length),
    keyColumns as unknown as CompoundKey,
    row,
  );
}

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
