import {assignProperty} from '../../shared/src/objects.ts';
import type {Writable} from '../../shared/src/writable.ts';
import type {Ordering} from '../../zero-protocol/src/ast.ts';
import type {Row} from '../../zero-protocol/src/data.ts';
import {makeComparator} from '../../zql/src/ivm/data.ts';
import type {SQLiteValue} from './db.ts';
import type {OwnWay, ValueIndex, Ways} from './fetch-ways.ts';
import {ROWS_PER_BEAT} from './query-builder.ts';

/** A walk of the order, and how far it is worth going. */
export type LimitedWalk = {
  readonly query: 'walkByRows' | 'walkByIndexes';
  /**
   * How many more rows of the order are worth passing, once `matched` of the
   * first `passed` have matched. The walk ends at 0.
   *
   * @param inVain How many of the others a walk by the indexes has read.
   */
  readonly rowsLeft: (
    passed: number,
    matched: number,
    inVain: number,
  ) => number;
};

/**
 * Fewer rows are sorted at once. It is a few times {@link ROWS_PER_BEAT}, which
 * is what a walk may pass before it can end.
 */
const MIN_WALKED_ROWS = 4 * ROWS_PER_BEAT;

/**
 * Finds out which of the indexes that find the rows of a fetch finds the fewest
 * for its values. SQLite chooses by how many rows a value has on average.
 */
export class FewestRows {
  #indexes: readonly ValueIndex[];
  readonly #finds: (index: string, rows: number) => boolean;
  /** Each of the indexes finds at least so many rows. */
  #held = 0;

  /**
   * @param finds Whether an index finds at least so many rows, which costs a
   * small part of reading them.
   */
  constructor(
    indexes: readonly ValueIndex[],
    finds: (index: string, rows: number) => boolean,
  ) {
    this.#indexes = indexes;
    this.#finds = finds;
  }

  /** Whether each of the indexes finds at least `rows` rows. */
  holds(rows: number): boolean {
    if (rows <= this.#held) {
      return true;
    }
    const fewer = this.#indexes.find(({name}) => !this.#finds(name, rows));
    if (fewer === undefined) {
      this.#held = rows;
      return true;
    }
    if (rows <= this.#next()) {
      this.#indexes = [fewer];
    }
    return false;
  }

  /**
   * The index that finds the fewest rows, or one that finds less than twice as
   * many, or so few that they are sorted at once.
   */
  index(): ValueIndex {
    while (this.#indexes.length > 1) {
      this.holds(this.#next());
    }
    return this.#indexes[0];
  }

  /** One that finds fewer rows than this finds few enough. */
  #next(): number {
    return Math.max(2 * this.#held, MIN_WALKED_ROWS);
  }
}

/**
 * The walks by which to read a fetch whose reader stops after about `limit`
 * rows. Each walk starts over, and its reader skips the rows that the ones before
 * it gave. Returns by which SELECT to read the rest if no walk gets to the end.
 *
 * What they decide by may be wrong: that costs time, and never a row. How far
 * a walk goes weighs what it has cost if it finds too few rows against the sort
 * that then follows. With the table in memory, sorting a row takes about as
 * long as passing an entry of an index for every five of its columns, or longer
 * if the rows lie all over the table. A walk by the indexes takes that long for
 * each entry, and about once more for each row that the sort would read, since
 * it first finds all of those.
 *
 * With the table on the disk, reading a row that lies apart from the one before
 * it takes as long as sorting hundreds that lie together, and reading an entry as
 * long as sorting a few. Nothing tells whether that is so. So the walks that
 * SQLite itself would not take read a few rows at most for each one that they
 * find, and pass no more entries than the sort would read rows.
 *
 * Where the index that finds the fewest rows gives their order too, its rows are
 * read in the order, and a walk by the indexes would read the same ones.
 *
 * @param askOwnWay Which way SQLite itself takes for the values of the fetch.
 * That is asked only where it depends on them, and not for a page that is found
 * at once.
 */
export function* walksToTry(
  {ownWay, rows, width}: Pick<Ways, 'ownWay' | 'rows' | 'width'>,
  limit: number,
  fewestRows: FewestRows,
  askOwnWay: () => OwnWay,
): Generator<LimitedWalk, 'sort' | 'own', undefined> {
  const holds = (rows: number) => fewestRows.holds(rows);
  if (ownWay === 'walk') {
    if (rows <= limit || holds(limit)) {
      const {byRows, byIndexes} = besideWalk(limit, holds);
      yield {query: 'walkByRows', rowsLeft: byRows};
      if (!fewestRows.index().givesOrder) {
        yield {query: 'walkByIndexes', rowsLeft: byIndexes};
      }
    }
    return 'sort';
  }
  // SQLite that plans for the values knows best how to find them.
  const sort = () =>
    ownWay === undefined || fewestRows.index().isOwn ? 'own' : 'sort';
  const passedPerRow = Math.min(width / 10, 1);
  // Of so many rows that stand evenly in the order, a walk finds `limit` within
  // half of the entries that it may pass.
  const enough = Math.max(
    MIN_WALKED_ROWS,
    Math.ceil(Math.sqrt((2 * limit * rows) / passedPerRow)),
  );
  if (!holds(enough)) {
    return sort();
  }
  const atOnce = besideSort(passedPerRow, limit, enough, () => false);
  const bounds: Readonly<Record<OwnWay, Bounds>> = {
    walk: besideWalk(enough, holds),
    sort: besideSort(passedPerRow, limit, enough, holds),
    other: {byRows: () => 0, byIndexes: () => 0},
  };
  let own: OwnWay | undefined = ownWay;
  yield {
    query: 'walkByRows',
    rowsLeft: (...passed) =>
      atOnce.byRows(...passed) ||
      bounds[(own ??= askOwnWay())].byRows(...passed),
  };
  own ??= askOwnWay();
  if (own !== 'other' && !fewestRows.index().givesOrder) {
    yield {query: 'walkByIndexes', rowsLeft: bounds[own].byIndexes};
  }
  return own === 'walk' ? 'sort' : sort();
}

/** How far the walks by rows and by the indexes go. */
type Bounds = Readonly<Record<'byRows' | 'byIndexes', LimitedWalk['rowsLeft']>>;

/**
 * SQLite itself would walk by rows, and to the end if need be. So each walk is
 * worth it until it has cost about what a sort does whose rows lie all over the
 * table. One by rows goes on while it finds a row in each beat, in batches that
 * grow with the rows that it has found.
 */
function besideWalk(atLeast: number, holds: (rows: number) => boolean): Bounds {
  const worthIt = whileHeld(() => 2, atLeast, holds);
  return {
    byRows: (passed, matched) => {
      const earned = ROWS_PER_BEAT * (matched + 1) - passed;
      return earned > 0 ? earned : worthIt(passed, matched);
    },
    byIndexes: whileHeld(() => 16, atLeast, holds),
  };
}

/**
 * SQLite itself would sort. So the walks are worth it until they have cost about
 * what the cheapest sort does, whose rows lie together.
 *
 * Of a value that many rows have, a walk by rows finds a page sooner: it need
 * not find all of them first. But those it passes may lie all over the table, so
 * they may be an eighth as many as the sort would read. Each row of the page
 * that it finds earns its part of them, and no more than 16.
 *
 * A walk by the indexes reads the rows that the sort would, but in the order of
 * the walk. Those that do not match may lie all over the table as well.
 */
function besideSort(
  passedPerRow: number,
  limit: number,
  atLeast: number,
  holds: (rows: number) => boolean,
): Bounds {
  const ofPage = (matched: number) => Math.min(matched + 1, limit);
  const mostRead = (matched: number) => ROWS_PER_BEAT + 16 * ofPage(matched);
  const earned = whileHeld(
    matched => ofPage(matched) / limit / 8,
    atLeast,
    holds,
    mostRead,
  );
  const passable = whileHeld(() => passedPerRow, atLeast, holds);
  const readable = whileHeld(() => 1 / 8, atLeast, holds, mostRead);
  return {
    byRows: (passed, matched) =>
      passed > 0 && matched === 0 ? 0 : earned(passed, matched),
    byIndexes: (passed, matched, inVain) =>
      Math.min(passable(passed, matched), readable(inVain, matched)),
  };
}

/**
 * Passes `passedPerRow` rows of the order for each one that the sort is known
 * to read, and then asks whether it would read enough for twice as many.
 *
 * @param passedPerRow By how many rows the walk has found.
 * @param atLeast How many rows the sort is known to read.
 * @param atMost How many rows to pass whatever the sort reads, by how many the
 * walk has found.
 */
function whileHeld(
  passedPerRow: (matched: number) => number,
  atLeast: number,
  holds: (rows: number) => boolean,
  atMost: (matched: number) => number = () => Infinity,
): (passed: number, matched: number) => number {
  let held = atLeast;
  return (passed, matched) => {
    const most = atMost(matched);
    if (passed >= most) {
      return 0;
    }
    const perRow = passedPerRow(matched);
    if (passed >= perRow * held) {
      const wanted = Math.ceil((2 * passed) / perRow);
      if (!holds(wanted)) {
        return 0;
      }
      held = wanted;
    }
    return Math.min(perRow * held, most) - passed;
  };
}

/** A row of a batch, whose values start at `values[offset]`. */
export type RawRow = {
  readonly values: readonly SQLiteValue[];
  readonly offset: number;
};

/** Fewer than a source reads at once otherwise, for the reader soon stops. */
const MAX_BATCH_ROWS = 16;

/** How many rows are kept of those that tie, or `limit` if that is more. */
const MIN_KEPT_TIES = 1000;

/**
 * The matching rows of a walk (see `buildWalkQuery`), in the order of the
 * fetch. Returns whether they were all there are: `rowsLeft` may end the walk.
 *
 * The index may leave the last columns of the order to sort. Rows that tie on
 * the columns it gives are held back until the walk has passed all of them. Of
 * very many only the first are kept, and the walk ends after them.
 *
 * @param next Reads up to `capacity` rows, and fewer only at the end.
 * @param columns The columns of a row. What `buildWalkQuery` says of the row
 * follows them.
 */
export function* walkRows(
  next: (capacity: number) => readonly SQLiteValue[],
  columns: readonly string[],
  {walkOrder, tieOrder}: Pick<Ways, 'walkOrder' | 'tieOrder'>,
  limit: number,
  rowsLeft: LimitedWalk['rowsLeft'],
): Generator<RawRow, boolean, undefined> {
  const width = columns.length + 1;
  const makeKey = keyMaker([...walkOrder, ...tieOrder], columns);
  const compareWalk = makeComparator(walkOrder);
  const compareTies = makeComparator(tieOrder);
  const maxTies = Math.max(limit, MIN_KEPT_TIES);
  const ties: (RawRow & {readonly key: Row})[] = [];
  let keptAllTies = true;
  const sortTies = () => {
    ties.sort((a, b) => compareTies(a.key, b.key));
    if (!keptAllTies) {
      ties.length = maxTies;
    }
    return ties;
  };
  let passed = 0;
  let matched = 0;
  let inVain = 0;
  for (;;) {
    const left = rowsLeft(passed, matched, inVain);
    if (left <= 0) {
      return false;
    }
    // Each row of a batch that does not match stands for ROWS_PER_BEAT rows.
    const batch = Math.min(Math.ceil(left / ROWS_PER_BEAT), MAX_BATCH_ROWS);
    // Where rows may tie, the one after the last that is wanted tells that no
    // more do.
    const wanted = limit - matched + (tieOrder.length > 0 ? 1 : 0);
    const capacity = wanted > 0 ? Math.min(batch, wanted) : batch;
    const values = next(capacity);
    for (let offset = 0; offset < values.length; offset += width) {
      const kind = values[offset + columns.length];
      const matches = kind === 1n;
      passed += matches ? 1 : ROWS_PER_BEAT;
      matched += matches ? 1 : 0;
      inVain += kind === 2n ? ROWS_PER_BEAT : 0;
      if (tieOrder.length === 0) {
        if (matches) {
          yield {values, offset};
        }
        continue;
      }
      const key = makeKey(values, offset);
      if (ties.length > 0 && compareWalk(ties[0].key, key) !== 0) {
        yield* sortTies();
        if (!keptAllTies) {
          return false;
        }
        ties.length = 0;
      }
      if (matches) {
        ties.push({values, offset, key});
        if (ties.length === 2 * maxTies) {
          keptAllTies = false;
          sortTies();
        }
      }
    }
    if (values.length < capacity * width) {
      yield* sortTies();
      return keptAllTies;
    }
  }
}

/**
 * Makes a row of the columns of `order`. They are not converted to the types of
 * the schema, which could fail for a row that is never given.
 */
function keyMaker(
  order: Ordering,
  columns: readonly string[],
): (values: readonly SQLiteValue[], offset: number) => Row {
  const fields = order.map(
    ([field]) => [field, columns.indexOf(field)] as const,
  );
  return (values, offset) => {
    const key: Writable<Row> = {};
    for (const [field, i] of fields) {
      const value = values[offset + i];
      assignProperty(
        key,
        field,
        typeof value === 'bigint' ? Number(value) : value,
      );
    }
    return key;
  };
}
