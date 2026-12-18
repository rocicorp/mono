import {assertString} from '../../../shared/src/asserts.ts';
import type {NonNullValue, SimplePredicateNoNull} from './filter.ts';

export function getLikePredicate(
  pattern: NonNullValue,
  flags: 'i' | '',
): SimplePredicateNoNull {
  const op = getLikeOp(String(pattern), flags);
  return (lhs: NonNullValue) => {
    assertString(lhs);
    return op(String(lhs));
  };
}

const likePatternRe = /_|%|\\/;

function getLikeOp(pattern: string, flags: 'i' | ''): (lhs: string) => boolean {
  if (flags === '') {
    return getCaseSensitiveLikeOp(pattern);
  }
  // ILIKE lowers both sides with toLowerCase(), like the lower() the zqlite
  // replica uses (see zqlite/src/query-builder.ts). A case-insensitive RegExp
  // would fold case differently: it uppercases, and folds no character outside
  // ASCII to one inside it, so `K` (the Kelvin sign) would not match `k`.
  const op = getCaseSensitiveLikeOp(pattern.toLowerCase());
  return (lhs: string) => op(lhs.toLowerCase());
}

function getCaseSensitiveLikeOp(pattern: string): (lhs: string) => boolean {
  // if lhs does not contain '%' or '_' then it is a simple string comparison.
  // if it does contain '%' or '_' then it is a regex comparison.
  // '%' is a wildcard for any number of characters
  // '_' is a wildcard for a single character
  // Postgres SQL allows escaping using `\`.
  if (!likePatternRe.test(pattern)) {
    return (lhs: string) => lhs === pattern;
  }
  const re = patternToRegExp(pattern);
  return (lhs: string) => re.test(lhs);
}

const specialCharsRe = /[$()*+.?[\]\\^{|}]/;

function patternToRegExp(source: string): RegExp {
  // There are a few cases:
  // % => .*
  // _ => .
  // \x => \x for any x except special regexp chars
  // special regexp chars => \special regexp chars
  let pattern = '^';
  for (let i = 0; i < source.length; i++) {
    let c = source[i];
    switch (c) {
      case '%':
        pattern += '.*';
        break;
      case '_':
        pattern += '.';
        break;

      // @ts-expect-error fallthrough
      case '\\':
        if (i === source.length - 1) {
          throw new Error('LIKE pattern must not end with escape character');
        }
        i++;
        c = source[i];

      // fall through
      default:
        if (specialCharsRe.test(c)) {
          pattern += '\\';
        }
        pattern += c;

        break;
    }
  }
  // Use the `s` (dotall) flag so `.` (from `_`) and `.*` (from `%`) match
  // newlines, and keep `^`/`$` anchored to the whole string. The `m` (multiline)
  // flag was wrong on both counts: it let `^`/`$` match interior line boundaries
  // (false positives, e.g. 'fooa\nbar' LIKE 'foo_') while the wildcards still
  // skipped newlines (false negatives, e.g. 'a\nb' NOT LIKE 'a%b').
  //
  // The `u` flag makes `.` match a code point rather than a UTF-16 code unit,
  // as `_` matches one character in SQLite.
  return new RegExp(pattern + '$', 'su');
}
