import {assert, unreachable} from '../../../shared/src/asserts.ts';
import {BTreeSet} from '../../../shared/src/btree-set.ts';
import {hasOwn} from '../../../shared/src/has-own.ts';
import {once} from '../../../shared/src/iterables.ts';
import {must} from '../../../shared/src/must.ts';
import {
  nativeSortIsAdaptive,
  sortByNaturalRuns,
} from '../../../shared/src/natural-runs.ts';
import {assignProperty} from '../../../shared/src/objects.ts';
import {emptyArray} from '../../../shared/src/sentinels.ts';
import type {
  Condition,
  Ordering,
  OrderPart,
} from '../../../zero-protocol/src/ast.ts';
import type {Row, Value} from '../../../zero-protocol/src/data.ts';
import type {PrimaryKey} from '../../../zero-protocol/src/primary-key.ts';
import type {SchemaValue} from '../../../zero-types/src/schema-value.ts';
import type {DebugDelegate} from '../builder/debug-delegate.ts';
import {
  createPredicate,
  transformFilters,
  type NoSubqueryCondition,
} from '../builder/filter.ts';
import {assertOrderingIncludesPK} from '../query/complete-ordering.ts';
import {ChangeType} from './change-type.ts';
import type {Change} from './change.ts';
import {makeAddChange, makeEditChange, makeRemoveChange} from './change.ts';
import {
  constraintMatchesPrimaryKey,
  constraintMatchesRow,
  primaryKeyConstraintFromFilters,
  type Constraint,
} from './constraint.ts';
import {
  compareValues,
  makeComparator,
  valuesEqual,
  type Comparator,
  type Node,
} from './data.ts';
import {filterPush} from './filter-push.ts';
import {
  skipYields,
  type FetchRequest,
  type Input,
  type MultiConstraint,
  type Output,
  type Start,
} from './operator.ts';
import type {SourceSchema} from './schema.ts';
import {SourceChangeIndex} from './source-change-index.ts';
import type {
  Source,
  SourceChange,
  SourceChangeAdd,
  SourceChangeEdit,
  SourceChangeRemove,
  SourceInput,
} from './source.ts';
import {makeSourceChangeAdd, makeSourceChangeRemove} from './source.ts';
import {
  andFinally,
  andThen,
  consume,
  doneResult,
  eachStream,
  type Stream,
} from './stream.ts';

export type Overlay = {
  epoch: number;
  change: SourceChange;
};

export type Overlays = {
  add: Row | undefined;
  remove: Row | undefined;
};

type Index = {
  comparator: Comparator;
  data: BTreeSet<Row>;
};

export type Connection = {
  input: Input;
  output: Output | undefined;
  sort?: Ordering | undefined;
  splitEditKeys: Set<string> | undefined;
  compareRows: Comparator;
  filters:
    | {
        condition: NoSubqueryCondition;
        predicate: (row: Row) => boolean;
      }
    | undefined;
  readonly debug?: DebugDelegate | undefined;
  lastPushedEpoch: number;
};

/**
 * A `MemorySource` is a source that provides data to the pipeline from an
 * in-memory data source.
 *
 * This data is kept in sorted order as downstream pipelines will always expect
 * the data they receive from `pull` to be in sorted order.
 */
export class MemorySource implements Source {
  readonly #tableName: string;
  readonly #columns: Record<string, SchemaValue>;
  readonly #primaryKey: PrimaryKey;
  readonly #primaryIndexSort: Ordering;
  readonly #indexes: Map<string, Index> = new Map();
  readonly #connections: Connection[] = [];

  #overlay: Overlay | undefined;
  #pushEpoch = 0;

  constructor(
    tableName: string,
    columns: Record<string, SchemaValue>,
    primaryKey: PrimaryKey,
    primaryIndexData?: BTreeSet<Row>,
  ) {
    this.#tableName = tableName;
    this.#columns = columns;
    this.#primaryKey = primaryKey;
    this.#primaryIndexSort = primaryKey.map(k => [k, 'asc']);
    const comparator = makeBoundComparator(this.#primaryIndexSort);
    this.#indexes.set(JSON.stringify(this.#primaryIndexSort), {
      comparator,
      data: primaryIndexData ?? new BTreeSet<Row>(comparator),
    });
  }

  get tableSchema() {
    return {
      name: this.#tableName,
      columns: this.#columns,
      primaryKey: this.#primaryKey,
    };
  }

  fork() {
    const primaryIndex = this.#getPrimaryIndex();
    return new MemorySource(
      this.#tableName,
      this.#columns,
      this.#primaryKey,
      primaryIndex.data.clone(),
    );
  }

  get data(): BTreeSet<Row> {
    return this.#getPrimaryIndex().data;
  }

  /** Whether any input is connected to this source. */
  get connected(): boolean {
    return this.#connections.length > 0;
  }

  #getSchema(connection: Connection, unordered: boolean): SourceSchema {
    return {
      tableName: this.#tableName,
      columns: this.#columns,
      primaryKey: this.#primaryKey,
      sort: unordered ? undefined : connection.sort,
      system: 'client',
      relationships: {},
      isHidden: false,
      compareRows: connection.compareRows,
    };
  }

  connect(
    sort: Ordering | undefined,
    filters?: Condition,
    splitEditKeys?: Set<string>,
  ): SourceInput {
    const transformedFilters = transformFilters(filters);
    const unordered = sort === undefined;
    const internalSort = sort ?? this.#primaryIndexSort;

    const input: SourceInput = {
      getSchema: () => schema,
      fetch: req => this.#fetch(req, connection),
      setOutput: output => {
        connection.output = output;
      },
      destroy: () => {
        this.#disconnect(input);
      },
      fullyAppliedFilters: !transformedFilters.conditionsRemoved,
    };

    const connection: Connection = {
      input,
      output: undefined,
      sort: internalSort,
      splitEditKeys,
      compareRows: makeComparator(internalSort),
      filters: transformedFilters.filters
        ? {
            condition: transformedFilters.filters,
            predicate: createPredicate(transformedFilters.filters),
          }
        : undefined,
      lastPushedEpoch: 0,
    };
    const schema = this.#getSchema(connection, unordered);
    if (!unordered) {
      assertOrderingIncludesPK(internalSort, this.#primaryKey);
    }
    this.#connections.push(connection);
    return input;
  }

  #disconnect(input: Input): void {
    const idx = this.#connections.findIndex(c => c.input === input);
    assert(idx !== -1, 'Connection not found');
    this.#connections.splice(idx, 1);

    // Indexes deliberately hold no reference back to the connections that use
    // them. They used to, to support deleting an index once its last user went
    // away. That deletion is gone (see below) but the `usedBy` set outlived it,
    // so an index kept every `Connection` — and through its `input` and
    // `output`, the whole torn-down pipeline — reachable for as long as the
    // source lived.
    //
    // TODO: We used to delete unused indexes here. But in common cases like
    // navigating into issue detail pages it caused a ton of constantly
    // building and destroying indexes.
    //
    // Perhaps some intelligent LRU or something is needed here but for now,
    // the opposite extreme of keeping all indexes for the lifetime of the
    // page seems better.
  }

  #getPrimaryIndex(): Index {
    const index = this.#indexes.get(JSON.stringify(this.#primaryIndexSort));
    assert(index, 'Primary index not found');
    return index;
  }

  #getOrCreateIndex(sort: Ordering): Index {
    const key = JSON.stringify(sort);
    const index = this.#indexes.get(key);
    // Future optimization could use existing index if it's the same just sorted
    // in reverse of needed.
    if (index) {
      return index;
    }

    const comparator = makeBoundComparator(sort);

    // When creating these synchronously becomes a problem, a few options:
    // 1. Allow users to specify needed indexes up front
    // 2. Create indexes in a different thread asynchronously (this would require
    // modifying the BTree to be able to be passed over structured-clone, or using
    // a different library.)
    // 3. We could even theoretically do (2) on multiple threads and then merge the
    // results!
    // `toArray` rather than spreading the tree: the iterator costs about
    // 0.5us/row on Hermes, and this materialization is what is left in this
    // function now that the sort is often skipped outright. The array is ours,
    // so the paths below may reorder it in place.
    const rows = this.#getPrimaryIndex().data.toArray();

    // Three ways to get the rows into the new index's order, cheapest first.
    //
    // Natural-run merging leads where it can win at all -- which is only where
    // the engine's own sort is not adaptive, since on V8 it already walks
    // ordered input in one pass and a JS pass over the same rows is strictly
    // worse. It is the only one of the three that can be O(N),
    // and because it hits more often than it looks: rows arrive here in
    // primary-key order, and a secondary sort key is usually a timestamp or
    // sequence number that moves with insertion order, so the input is often
    // already sorted, exactly reversed, or a few ordered batches. It declines
    // cheaply -- bounded by `maxRuns` comparisons -- and leaves `rows`
    // untouched when it does.
    //
    // The numeric path is next: it cannot reach O(N), but it beats a general
    // comparator sort on the shape it covers. The plain sort is the floor.
    const sorted =
      (nativeSortIsAdaptive()
        ? undefined
        : sortByNaturalRuns(rows, comparator)) ??
      this.#sortedByLeadingNumberColumn(sort, rows) ??
      rows.sort(comparator);
    const data = BTreeSet.fromSorted(comparator, sorted);

    const newIndex = {comparator, data};
    this.#indexes.set(key, newIndex);
    return newIndex;
  }

  /**
   * The rows for a new index, sorted without calling a row comparator once, for
   * the shape that dominates: one numeric column followed by the primary key.
   *
   * `#getOrCreateIndex` otherwise sorts every row through
   * `makeBoundComparator`, which reads its columns through variable keys and
   * compares two of them. On Hermes that one sort was 38ms of a 91ms cold-start
   * hydration -- 77% of the index build -- because an interpreter pays for the
   * dynamic property reads and the closure indirection that V8's JIT removes.
   *
   * Two observations collapse it. First, the trailing primary key never needs to
   * be compared: the input is the primary index, so it already arrives in
   * primary-key order, and `Array.prototype.sort` has been stable since ES2019,
   * so ties keep that order -- which is exactly what comparing the ascending
   * primary key would produce. Second, with only one key left, the sort can
   * decorate: extract the column once per row and sort an index array on
   * primitive subtraction, trading N*logN property reads for N.
   *
   * Measured over a 20,000-row cold start: the sort goes from 38.2ms to 17.0ms
   * on Hermes (2.25x) and 1.14x on V8, taking the whole hydration of one
   * `where` + `orderBy` query from 91ms to 70ms on Hermes. Returns `undefined`
   * when the shape does not apply, and the caller falls back to the general
   * sort.
   */
  #sortedByLeadingNumberColumn(
    sort: Ordering,
    rows: readonly Row[],
  ): Row[] | undefined {
    const pk = this.#primaryIndexSort;
    // One leading column, then exactly the primary key ascending.
    if (sort.length !== pk.length + 1) {
      return undefined;
    }
    for (let i = 0; i < pk.length; i++) {
      if (sort[i + 1][0] !== pk[i][0] || sort[i + 1][1] !== pk[i][1]) {
        return undefined;
      }
    }
    const [column, direction] = sort[0];
    // Numbers only: this orders by subtraction, which strings and booleans do
    // not. Widening to strings would mean `compareUTF8` per comparison, a
    // smaller win worth measuring separately.
    if (this.#columns[column]?.type !== 'number') {
      return undefined;
    }

    const n = rows.length;
    // Pre-sized deliberately: these are filled by index immediately below, and
    // `Array.from({length: n})` would allocate and then fill them twice.
    // oxlint-disable-next-line unicorn/no-new-array
    const keys = new Array<number>(n);
    // oxlint-disable-next-line unicorn/no-new-array
    const order = new Array<number>(n);
    for (let i = 0; i < n; i++) {
      const v = rows[i][column];
      // A finite number, and nothing else. An optional column may hold null,
      // and a Postgres `double precision` may hold NaN or Infinity, for which
      // subtraction does not order (NaN - NaN is NaN, and so is
      // Infinity - Infinity). The general comparator orders those no better,
      // but it must stay the single definition of what that order is.
      //
      // `v - v === 0` is the finite test without a call: it is 0 for every
      // finite number and NaN for NaN and both infinities. `Number.isFinite`
      // says the same thing at the cost of a global lookup and a call per row;
      // the two were within run-to-run noise of each other here, so this is the
      // cheaper of two equals rather than a measured win.
      if (typeof v !== 'number' || v - v !== 0) {
        // Bailing part way through wastes the scan so far, and then the general
        // sort redoes it. That is the right trade: one null in the column makes
        // this path inapplicable, not slow.
        return undefined;
      }
      keys[i] = v;
      order[i] = i;
    }

    order.sort(
      direction === 'asc'
        ? (a, b) => keys[a] - keys[b]
        : (a, b) => keys[b] - keys[a],
    );

    // oxlint-disable-next-line unicorn/no-new-array
    const out = new Array<Row>(n);
    for (let i = 0; i < n; i++) {
      out[i] = rows[order[i]];
    }
    return out;
  }

  // For unit testing that we correctly clean up indexes.
  getIndexKeys(): string[] {
    return [...this.#indexes.keys()];
  }

  #fetch(req: FetchRequest, conn: Connection): Stream<Node | 'yield'> {
    // multiConstraints is handled by driving sub-fetches off the first
    // entry's values and post-filtering matches against any remaining
    // entries. TableSource implements multi-IN natively via SQL `AND` of
    // `IN` clauses; the in-memory path is correct but not specially
    // optimized — it pays the index-seek cost per primary value, then
    // walks each result against the rest.
    if (
      req.multiConstraints &&
      req.multiConstraints.some(mc => mc.length > 0)
    ) {
      return this.#fetchMulti(req, conn);
    }
    const requestedSort = must(conn.sort);
    const {compareRows} = conn;
    // Avoid allocating a new closure when not reversing (the common case).
    const connectionComparator: Comparator = req.reverse
      ? (r1, r2) => compareRows(r2, r1)
      : compareRows;

    const reqFilter = req.filter;
    const connFilterCondition = conn.filters?.condition;
    const mergedFilterCondition: NoSubqueryCondition | undefined =
      connFilterCondition && reqFilter
        ? {type: 'and', conditions: [connFilterCondition, reqFilter]}
        : (connFilterCondition ?? reqFilter);
    const mergedFilterPredicate = mergePredicates(
      conn.filters?.predicate,
      reqFilter,
    );

    const pkConstraint = primaryKeyConstraintFromFilters(
      mergedFilterCondition,
      this.#primaryKey,
    );
    // The primary key constraint will be more limiting than the constraint
    // so swap out to that if it exists.
    const fetchOrPkConstraint = pkConstraint ?? req.constraint;

    // If there is a constraint, we need an index sorted by it first.
    const indexSort: OrderPart[] = [];
    if (fetchOrPkConstraint) {
      for (const key of Object.keys(fetchOrPkConstraint)) {
        indexSort.push([key, 'asc']);
      }
    }

    // For the special case of constraining by PK, we don't need to worry about
    // any requested sort since there can only be one result. Otherwise we also
    // need the index sorted by the requested sort.
    if (
      this.#primaryKey.length > 1 ||
      !fetchOrPkConstraint ||
      !constraintMatchesPrimaryKey(fetchOrPkConstraint, this.#primaryKey)
    ) {
      indexSort.push(...requestedSort);
    }

    const index = this.#getOrCreateIndex(indexSort);
    const {data, comparator: compare} = index;
    // Avoid allocating a new closure when not reversing (the common case).
    const indexComparator: Comparator = req.reverse
      ? (r1, r2) => compare(r2, r1)
      : compare;

    const startAt = req.start?.row;

    // If there is a constraint, we want to start our scan at the first row that
    // matches the constraint. But because the next OrderPart can be `desc`,
    // it's not true that {[constraintKey]: constraintValue} is the first
    // matching row. Because in that case, the other fields will all be
    // `undefined`, and in Zero `undefined` is always less than any other value.
    // So if the second OrderPart is descending then `undefined` values will
    // actually be the *last* row. We need a way to stay "start at the first row
    // with this constraint value". RowBound with the corresponding compareBound
    // comparator accomplishes this. The right thing is probably to teach the
    // btree library to support this concept.
    let scanStart: RowBound | undefined;

    if (fetchOrPkConstraint) {
      scanStart = {};
      for (const [key, dir] of indexSort) {
        if (hasOwn(fetchOrPkConstraint, key)) {
          assignProperty(scanStart, key, fetchOrPkConstraint[key]);
        } else {
          if (req.reverse) {
            assignProperty(scanStart, key, dir === 'asc' ? maxValue : minValue);
          } else {
            assignProperty(scanStart, key, dir === 'asc' ? minValue : maxValue);
          }
        }
      }
    } else {
      scanStart = startAt;
    }

    const rowsIterable = generateRows(data, scanStart, req.reverse);

    // Fast path: no overlay to apply, no `start`, and no primary-key constraint
    // hidden in the filters. This is the common shape for join child-lookups,
    // plain scans, filtered scans, and source fetches that sit beneath a
    // downstream `Filter` operator. In that case the whole generator stack
    // (generateWithOverlay → generateWithStart → skipYields →
    // generateWithConstraint → generateWithFilter) reduces to: walk rows from
    // `scanStart`, drop the ones the filter rejects, wrap the rest as Nodes, and
    // stop once the constraint no longer matches (rows are sorted by the
    // constraint key first, so matches are contiguous). Collapsing the five
    // chained generators into one loop removes a large amount of per-row
    // generator-resume overhead on the hottest path.
    //
    // The filter belongs on this path rather than in a fifth generator: on
    // Hermes, adding a connection filter to a 20,000-row ordered scan cost
    // 0.56us per row, while the predicate itself measures 0.03us. The other 95%
    // was the generator stack this path exists to avoid, and the loop applies
    // the predicate in the same place `generateWithFilter` did -- after the
    // constraint break, so a non-matching constraint still ends the scan rather
    // than filtering to the end of the index.
    //
    // A primary-key constraint derived from the filters is excluded because it
    // does not reach `req.constraint`: it is used to position `scanStart`
    // instead, and this loop would then walk from that row to the end of the
    // index, filtering all the way, rather than stopping. Correct, but O(N) for
    // what should be a point lookup.
    const overlayActive =
      this.#overlay && conn.lastPushedEpoch >= this.#overlay.epoch;
    if (!overlayActive && !req.start && !pkConstraint) {
      return new SourceNodes(
        rowsIterable,
        req.constraint,
        mergedFilterPredicate,
      );
    }

    const withOverlay = generateWithOverlay(
      startAt,
      pkConstraint ? once(rowsIterable) : rowsIterable,
      // use `req.constraint` here and not `fetchOrPkConstraint` since `fetchOrPkConstraint` could be the
      // primary key constraint. The primary key constraint comes from filters and is acting as a filter
      // rather than as the fetch constraint.
      req.constraint,
      this.#overlay,
      conn.lastPushedEpoch,
      // Use indexComparator, generateWithOverlayInner has a subtle dependency
      // on this.  Since generateWithConstraint is done after
      // generateWithOverlay, the generator consumed by generateWithOverlayInner
      // does not end when the constraint stops matching and so the final
      // check to yield an add overlay if not yet yielded is not reached.
      // However, using the indexComparator the add overlay will be less than
      // the first row that does not match the constraint, and so any
      // not yet yielded add overlay will be yielded when the first row
      // not matching the constraint is reached.
      indexComparator,
      // `startAt` is `req.start.row`, a bound in the connection's sort order,
      // so it must be compared in that order -- not `indexComparator`, which
      // with a constraint leads with the constraint keys. The two agree only
      // when the overlay row and `startAt` share those key values; they do not
      // for `#fetchMulti`'s per-value sub-fetches, which pin one primary key
      // while still carrying the caller's connection-sort `start`. Comparing
      // there by the constraint key dropped the in-flight overlay and served
      // pre-push data. Same distinction #4926 drew for `generateWithStart`.
      connectionComparator,
      mergedFilterPredicate,
    );

    const withConstraint = generateWithConstraint(
      skipYields(
        generateWithStart(withOverlay, req.start, connectionComparator),
      ),
      // we use `req.constraint` and not `fetchOrPkConstraint` here because we need to
      // AND the constraint with what could have been the primary key constraint
      req.constraint,
    );

    return mergedFilterPredicate
      ? generateWithFilter(withConstraint, mergedFilterPredicate)
      : withConstraint;
  }

  *#fetchMulti(req: FetchRequest, conn: Connection): Stream<Node | 'yield'> {
    // Caller (`#fetch`) guards entry on `req.multiConstraints.some(mc =>
    // mc.length > 0)`, so `multis` is guaranteed non-empty after the
    // empty-entry filter. Per the MultiConstraint contract (operator.ts),
    // entries are non-empty, share key shape, are unique, and are
    // key-compatible with `req.constraint`.
    const multis = must(req.multiConstraints).filter(mc => mc.length > 0);
    const primary = multis[0];
    const rest = multis.slice(1);
    const baseConstraint = req.constraint;

    // Drive sub-fetches off `primary`. Within each sub-fetch the source
    // can use its index for `primary`; we then post-filter rows by
    // checking they also match every entry in `rest`. Per the
    // MultiConstraint contract (see operator.ts), entries are unique and
    // key-compatible with `baseConstraint`, so we don't dedupe or check
    // compatibility here.
    const subStreams: Stream<Node | 'yield'>[] = primary.map(c => {
      const merged: Constraint = baseConstraint ? {...baseConstraint, ...c} : c;
      return this.#fetch(
        {...req, constraint: merged, multiConstraints: undefined},
        conn,
      );
    });
    const merged = mergeSortedStreams(
      subStreams,
      req.reverse
        ? (a, b) => conn.compareRows(b.row, a.row)
        : (a, b) => conn.compareRows(a.row, b.row),
    );

    if (rest.length === 0) {
      yield* merged;
      return;
    }

    for (const node of merged) {
      if (node === 'yield') {
        yield 'yield';
        continue;
      }
      let matchesAll = true;
      for (const mc of rest) {
        let any = false;
        for (const c of mc) {
          if (constraintMatchesRow(c, node.row)) {
            any = true;
            break;
          }
        }
        if (!any) {
          matchesAll = false;
          break;
        }
      }
      if (matchesAll) yield node;
    }
  }

  /**
   * Pushes an add for each of `rows`.
   *
   * When the source holds no rows and nothing is connected to it (loading the
   * replica at startup) there is no output to notify and no secondary index to
   * keep in step, so the primary index is built bottom-up in O(N) (plus a sort
   * when `rows` are not already in primary key order) rather than doing one
   * tree insert, and one trip through the push machinery, per row.
   *
   * `rows` may be sorted in place. Rows must have distinct primary keys.
   */
  pushAdds(rows: Row[]): void {
    const index = this.#getPrimaryIndex();
    const canBulkLoad =
      this.#connections.length === 0 &&
      this.#indexes.size === 1 &&
      index.data.size === 0;
    if (!canBulkLoad) {
      for (const row of rows) {
        consume(this.push(makeSourceChangeAdd(row)));
      }
      return;
    }
    const {comparator} = index;
    // The check is not redundant with the sort. V8's TimSort is O(N) on sorted
    // input but Hermes' sort is not adaptive: always sorting doubled the load
    // time of an already ordered 180k row replica on Android (343ms -> 672ms).
    const sorted = isAscending(rows, comparator)
      ? rows
      : (sortedByStringKey(rows, this.#primaryKey) ?? rows.sort(comparator));
    index.data = BTreeSet.fromSorted(comparator, sorted);
  }

  push(change: SourceChange): Stream<'yield'> {
    const primaryIndex = this.#getPrimaryIndex();
    const {data} = primaryIndex;
    const exists = (row: Row) => data.has(row);
    const setOverlay = (o: Overlay | undefined) => (this.#overlay = o);
    const writeChange = (c: SourceChange) => this.#writeChange(c);
    return pushAndWriteWithSplitEdit(
      this.#connections,
      change,
      exists,
      setOverlay,
      writeChange,
      () => ++this.#pushEpoch,
    );
  }

  genPush(change: SourceChange) {
    const primaryIndex = this.#getPrimaryIndex();
    const {data} = primaryIndex;
    const exists = (row: Row) => data.has(row);
    const setOverlay = (o: Overlay | undefined) => (this.#overlay = o);
    const writeChange = (c: SourceChange) => this.#writeChange(c);
    return genPushAndWriteWithSplitEdit(
      this.#connections,
      change,
      exists,
      setOverlay,
      writeChange,
      () => ++this.#pushEpoch,
    );
  }

  #writeChange(change: SourceChange) {
    for (const {data} of this.#indexes.values()) {
      switch (change[SourceChangeIndex.TYPE]) {
        case ChangeType.ADD: {
          const added = data.add(change[SourceChangeIndex.ROW]);
          // must succeed since we checked has() above.
          assert(
            added,
            'MemorySource: add must succeed since row existence was already checked',
          );
          break;
        }
        case ChangeType.REMOVE: {
          const removed = data.delete(change[SourceChangeIndex.ROW]);
          // must succeed since we checked has() above.
          assert(
            removed,
            'MemorySource: remove must succeed since row existence was already checked',
          );
          break;
        }
        case ChangeType.EDIT: {
          // TODO: We could see if the PK (form the index tree's perspective)
          // changed and if not we could use set.
          // We cannot just do `set` with the new value since the `oldRow` might
          // not map to the same entry as the new `row` in the index btree.
          const removed = data.delete(change[SourceChangeIndex.OLD_ROW]);
          // must succeed since we checked has() above.
          assert(
            removed,
            'MemorySource: edit remove must succeed since row existence was already checked',
          );
          data.add(change[SourceChangeIndex.ROW]);
          break;
        }
        default:
          unreachable(change);
      }
    }
  }
}

function mergePredicates(
  connPredicate: ((row: Row) => boolean) | undefined,
  reqFilter: NoSubqueryCondition | undefined,
): ((row: Row) => boolean) | undefined {
  if (!reqFilter) {
    return connPredicate;
  }
  const reqPredicate = createPredicate(reqFilter);
  if (!connPredicate) {
    return reqPredicate;
  }
  return row => connPredicate(row) && reqPredicate(row);
}

/**
 * The fast path of `#fetch`: walks rows from the scan start, stops once the
 * constraint no longer matches, drops the rows the filter rejects and wraps
 * the rest as Nodes. An iterator rather than a generator, see `mapNodes` in
 * stream.ts.
 */
class SourceNodes implements IterableIterator<Node> {
  readonly #rows: Iterator<Row>;
  readonly #constraint: Constraint | undefined;
  readonly #predicate: ((row: Row) => boolean) | undefined;
  #done = false;

  constructor(
    rows: Iterator<Row>,
    constraint: Constraint | undefined,
    predicate: ((row: Row) => boolean) | undefined,
  ) {
    this.#rows = rows;
    this.#constraint = constraint;
    this.#predicate = predicate;
  }

  [Symbol.iterator](): this {
    return this;
  }

  next(): IteratorResult<Node> {
    if (this.#done) {
      return doneResult;
    }
    const constraint = this.#constraint;
    const predicate = this.#predicate;
    for (;;) {
      let row: Row;
      let matches: boolean;
      try {
        const r = this.#rows.next();
        if (r.done) {
          this.#done = true;
          return doneResult;
        }
        row = r.value;
        if (constraint && !constraintMatchesRow(constraint, row)) {
          this.#done = true;
          return doneResult;
        }
        matches = !predicate || predicate(row);
      } catch (e) {
        // A fetch that threw is over, as a generator's is.
        this.#done = true;
        throw e;
      }
      if (matches) {
        return {value: {row, relationships: {}}, done: false};
      }
    }
  }

  return(): IteratorResult<Node> {
    this.#done = true;
    return doneResult;
  }
}

function* generateWithConstraint(
  it: Stream<Node>,
  constraint: Constraint | undefined,
) {
  for (const node of it) {
    if (constraint && !constraintMatchesRow(constraint, node.row)) {
      break;
    }
    yield node;
  }
}

function* generateWithFilter(it: Stream<Node>, filter: (row: Row) => boolean) {
  for (const node of it) {
    if (filter(node.row)) {
      yield node;
    }
  }
}

export function* genPushAndWriteWithSplitEdit(
  connections: readonly Connection[],
  change: SourceChange,
  exists: ((row: Row) => boolean) | undefined,
  setOverlay: (o: Overlay | undefined) => Overlay | undefined,
  writeChange: (c: SourceChange) => void,
  getNextEpoch: () => number,
) {
  if (mustSplitEdit(connections, change)) {
    yield* genPushAndWrite(
      connections,
      makeSourceChangeRemove(change[SourceChangeIndex.OLD_ROW]),
      exists,
      setOverlay,
      writeChange,
      getNextEpoch(),
    );
    yield* genPushAndWrite(
      connections,
      makeSourceChangeAdd(change[SourceChangeIndex.ROW]),
      exists,
      setOverlay,
      writeChange,
      getNextEpoch(),
    );
  } else {
    yield* genPushAndWrite(
      connections,
      change,
      exists,
      setOverlay,
      writeChange,
      getNextEpoch(),
    );
  }
}

function* genPushAndWrite(
  connections: readonly Connection[],
  change: SourceChangeAdd | SourceChangeRemove | SourceChangeEdit,
  exists: ((row: Row) => boolean) | undefined,
  setOverlay: (o: Overlay | undefined) => Overlay | undefined,
  writeChange: (c: SourceChange) => void,
  pushEpoch: number,
) {
  for (const x of genPush(connections, change, exists, setOverlay, pushEpoch)) {
    yield x;
  }
  writeChange(change);
}

function* genPush(
  connections: readonly Connection[],
  change: SourceChange,
  exists: ((row: Row) => boolean) | undefined,
  setOverlay: (o: Overlay | undefined) => void,
  pushEpoch: number,
) {
  assertCanPush(change, exists);
  setOverlay({epoch: pushEpoch, change});
  try {
    for (const conn of connections) {
      const {output, filters, input} = conn;
      if (output) {
        conn.lastPushedEpoch = pushEpoch;
        yield* filterPush(
          toOutputChange(change),
          output,
          input,
          filters?.predicate,
        );
        yield undefined;
      }
    }

    for (const conn of connections) {
      const {output, input} = conn;
      if (output?.reconcile) {
        yield* output.reconcile(input);
        yield undefined;
      }
    }
  } finally {
    setOverlay(undefined);
  }
}

/**
 * Whether `change` is an edit of a column that one of the connections splits
 * edits on, and so is pushed as a remove and an add.
 */
function mustSplitEdit(
  connections: readonly Connection[],
  change: SourceChange,
): change is SourceChangeEdit {
  if (change[SourceChangeIndex.TYPE] !== ChangeType.EDIT) {
    return false;
  }
  for (const {splitEditKeys} of connections) {
    if (splitEditKeys) {
      for (const key of splitEditKeys) {
        // Not `valuesEqual`: that has join semantics, where null doesn't
        // equal null, and a key that stays null hasn't changed.
        if (
          (change[SourceChangeIndex.ROW][key] ?? null) !==
          (change[SourceChangeIndex.OLD_ROW][key] ?? null)
        ) {
          return true;
        }
      }
    }
  }
  return false;
}

function assertCanPush(
  change: SourceChange,
  exists: ((row: Row) => boolean) | undefined,
): void {
  if (!exists) {
    return;
  }
  switch (change[SourceChangeIndex.TYPE]) {
    case ChangeType.ADD:
      assert(
        !exists(change[SourceChangeIndex.ROW]),
        () => `Row already exists ${stringify(change)}`,
      );
      break;
    case ChangeType.REMOVE:
      assert(
        exists(change[SourceChangeIndex.ROW]),
        () => `Row not found ${stringify(change)}`,
      );
      break;
    case ChangeType.EDIT:
      assert(
        exists(change[SourceChangeIndex.OLD_ROW]),
        () => `Row not found ${stringify(change)}`,
      );
      break;
    default:
      unreachable(change);
  }
}

/** The change a connection's output gets for a change to the source. */
function toOutputChange(change: SourceChange): Change {
  return change[SourceChangeIndex.TYPE] === ChangeType.EDIT
    ? makeEditChange(
        {row: change[SourceChangeIndex.ROW], relationships: {}},
        {row: change[SourceChangeIndex.OLD_ROW], relationships: {}},
      )
    : change[SourceChangeIndex.TYPE] === ChangeType.ADD
      ? makeAddChange({
          row: change[SourceChangeIndex.ROW],
          relationships: {},
        })
      : makeRemoveChange({
          row: change[SourceChangeIndex.ROW],
          relationships: {},
        });
}

// `genPushAndWriteWithSplitEdit` and the two generators it uses, for
// `MemorySource.push`: run without a generator for as long as nothing yields
// (see `andThen` in stream.ts), and without the `undefined` the generators
// yield after each connection, which `push` drops. `genPush` keeps the
// generators for callers that step through a push connection by connection.
function pushAndWriteWithSplitEdit(
  connections: readonly Connection[],
  change: SourceChange,
  exists: ((row: Row) => boolean) | undefined,
  setOverlay: (o: Overlay | undefined) => Overlay | undefined,
  writeChange: (c: SourceChange) => void,
  getNextEpoch: () => number,
): Stream<'yield'> {
  if (mustSplitEdit(connections, change)) {
    return andThen(
      pushAndWrite(
        connections,
        makeSourceChangeRemove(change[SourceChangeIndex.OLD_ROW]),
        exists,
        setOverlay,
        writeChange,
        getNextEpoch(),
      ),
      () =>
        pushAndWrite(
          connections,
          makeSourceChangeAdd(change[SourceChangeIndex.ROW]),
          exists,
          setOverlay,
          writeChange,
          getNextEpoch(),
        ),
    );
  }
  return pushAndWrite(
    connections,
    change,
    exists,
    setOverlay,
    writeChange,
    getNextEpoch(),
  );
}

function pushAndWrite(
  connections: readonly Connection[],
  change: SourceChangeAdd | SourceChangeRemove | SourceChangeEdit,
  exists: ((row: Row) => boolean) | undefined,
  setOverlay: (o: Overlay | undefined) => Overlay | undefined,
  writeChange: (c: SourceChange) => void,
  pushEpoch: number,
): Stream<'yield'> {
  assertCanPush(change, exists);
  setOverlay({epoch: pushEpoch, change});
  let s: Stream<'yield'>;
  try {
    s = pushToConnections(connections, change, pushEpoch);
  } catch (e) {
    setOverlay(undefined);
    throw e;
  }
  if (s === emptyArray) {
    setOverlay(undefined);
    writeChange(change);
    return emptyArray;
  }
  return andThen(
    andFinally(s, () => setOverlay(undefined)),
    () => {
      writeChange(change);
      return emptyArray;
    },
  );
}

/** Pushes `change` to each connection, then reconciles each. */
function pushToConnections(
  connections: readonly Connection[],
  change: SourceChange,
  pushEpoch: number,
): Stream<'yield'> {
  let i = 0;
  let reconciling = false;
  return eachStream(() => {
    if (!reconciling) {
      while (i < connections.length) {
        const conn = connections[i++];
        const {output, filters, input} = conn;
        if (output) {
          conn.lastPushedEpoch = pushEpoch;
          return filterPush(
            toOutputChange(change),
            output,
            input,
            filters?.predicate,
          );
        }
      }
      reconciling = true;
      i = 0;
    }
    while (i < connections.length) {
      const {output, input} = connections[i++];
      if (output?.reconcile) {
        return output.reconcile(input);
      }
    }
    return undefined;
  });
}

export function* generateWithStart(
  nodes: Iterable<Node | 'yield'>,
  start: Start | undefined,
  compare: (r1: Row, r2: Row) => number,
): Stream<Node | 'yield'> {
  if (!start) {
    yield* nodes;
    return;
  }
  let started = false;
  for (const node of nodes) {
    if (node === 'yield') {
      yield node;
      continue;
    }
    if (!started) {
      if (start.basis === 'at') {
        if (compare(node.row, start.row) >= 0) {
          started = true;
        }
      } else if (start.basis === 'after') {
        if (compare(node.row, start.row) > 0) {
          started = true;
        }
      }
    }
    if (started) {
      yield node;
    }
  }
}

/**
 * Takes an iterator and overlay.
 * Splices the overlay into the iterator at the correct position.
 *
 * @param startAt - if there is a lower bound to the stream. If the lower bound of the stream
 * is above the overlay, the overlay will be skipped.
 * @param rows - the stream into which the overlay should be spliced
 * @param constraint - constraint that was applied to the rowIterator and should
 * also be applied to the overlay.
 * @param overlay - the overlay values to splice in
 * @param compare - the comparator to use to find the position for the overlay.
 * Must order rows the same way `rows` is ordered. For `MemorySource` that is
 * *index* order, which leads with the constraint keys.
 * @param startAtCompare - the comparator for `startAt`, which is a bound in the
 * *connection's* sort order. Only the same as `compare` when the stream's order
 * happens to be the connection's -- true for `TableSource` (SQL does the
 * ordering) but not for a constrained `MemorySource` fetch. Conflating the two
 * is what #4926 fixed for `generateWithStart`; this parameter is the same
 * distinction for the overlay's own `startAt` pruning.
 */
export function generateWithOverlay(
  startAt: Row | undefined,
  rows: Iterable<Row>,
  constraint: Constraint | undefined,
  overlay: Overlay | undefined,
  lastPushedEpoch: number,
  compare: Comparator,
  startAtCompare: Comparator,
  filterPredicate?: (row: Row) => boolean | undefined,
  multiConstraints?: readonly MultiConstraint[],
) {
  let overlayToApply: Overlay | undefined = undefined;
  if (overlay && lastPushedEpoch >= overlay.epoch) {
    overlayToApply = overlay;
  }
  const overlays = computeOverlays(
    startAt,
    constraint,
    overlayToApply,
    startAtCompare,
    filterPredicate,
    multiConstraints,
  );
  return generateWithOverlayInner(rows, overlays, compare);
}

function computeOverlays(
  startAt: Row | undefined,
  constraint: Constraint | undefined,
  overlay: Overlay | undefined,
  // Only ever used for `overlaysForStartAt`, so this is the *connection*-order
  // comparator, not the one used to splice the overlay into the row stream.
  startAtCompare: Comparator,
  filterPredicate?: (row: Row) => boolean | undefined,
  multiConstraints?: readonly MultiConstraint[],
): Overlays {
  let overlays: Overlays = {
    add: undefined,
    remove: undefined,
  };
  switch (overlay?.change[SourceChangeIndex.TYPE]) {
    case ChangeType.ADD:
      overlays = {
        add: overlay.change[SourceChangeIndex.ROW],
        remove: undefined,
      };
      break;
    case ChangeType.REMOVE:
      overlays = {
        add: undefined,
        remove: overlay.change[SourceChangeIndex.ROW],
      };
      break;
    case ChangeType.EDIT:
      overlays = {
        add: overlay.change[SourceChangeIndex.ROW],
        remove: overlay.change[SourceChangeIndex.OLD_ROW],
      };
      break;
  }

  if (startAt) {
    overlays = overlaysForStartAt(overlays, startAt, startAtCompare);
  }

  if (constraint) {
    overlays = overlaysForConstraint(overlays, constraint);
  }

  overlays = applyMultiConstraintsToOverlays(overlays, multiConstraints);

  if (filterPredicate) {
    overlays = overlaysForFilterPredicate(overlays, filterPredicate);
  }

  return overlays;
}

function applyMultiConstraintsToOverlays(
  overlays: Overlays,
  multiConstraints: readonly MultiConstraint[] | undefined,
): Overlays {
  if (!multiConstraints) return overlays;
  for (const mc of multiConstraints) {
    if (mc.length > 0) {
      overlays = overlaysForMultiConstraint(overlays, mc);
    }
  }
  return overlays;
}

export {overlaysForMultiConstraint as overlaysForMultiConstraintForTest};

function overlaysForMultiConstraint(
  {add, remove}: Overlays,
  multiConstraint: MultiConstraint,
): Overlays {
  const matchesAny = (row: Row | undefined) => {
    if (row === undefined) return false;
    for (const c of multiConstraint) {
      if (constraintMatchesRow(c, row)) return true;
    }
    return false;
  };
  return {
    add: matchesAny(add) ? add : undefined,
    remove: matchesAny(remove) ? remove : undefined,
  };
}

export {overlaysForStartAt as overlaysForStartAtForTest};

function overlaysForStartAt(
  {add, remove}: Overlays,
  startAt: Row,
  compare: Comparator,
): Overlays {
  const undefinedIfBeforeStartAt = (row: Row | undefined) =>
    row === undefined || compare(row, startAt) < 0 ? undefined : row;
  return {
    add: undefinedIfBeforeStartAt(add),
    remove: undefinedIfBeforeStartAt(remove),
  };
}

export {overlaysForConstraint as overlaysForConstraintForTest};

function overlaysForConstraint(
  {add, remove}: Overlays,
  constraint: Constraint,
): Overlays {
  const undefinedIfDoesntMatchConstraint = (row: Row | undefined) =>
    row === undefined || !constraintMatchesRow(constraint, row)
      ? undefined
      : row;

  return {
    add: undefinedIfDoesntMatchConstraint(add),
    remove: undefinedIfDoesntMatchConstraint(remove),
  };
}

function overlaysForFilterPredicate(
  {add, remove}: Overlays,
  filterPredicate: (row: Row) => boolean | undefined,
): Overlays {
  const undefinedIfDoesntMatchFilter = (row: Row | undefined) =>
    row === undefined || !filterPredicate(row) ? undefined : row;

  return {
    add: undefinedIfDoesntMatchFilter(add),
    remove: undefinedIfDoesntMatchFilter(remove),
  };
}

export function* generateWithOverlayInner(
  rowIterator: Iterable<Row>,
  overlays: Overlays,
  compare: (r1: Row, r2: Row) => number,
) {
  let addOverlayYielded = false;
  let removeOverlaySkipped = false;
  for (const row of rowIterator) {
    if (!addOverlayYielded && overlays.add) {
      const cmp = compare(overlays.add, row);
      if (cmp < 0) {
        addOverlayYielded = true;
        yield {row: overlays.add, relationships: {}};
      }
    }

    if (!removeOverlaySkipped && overlays.remove) {
      const cmp = compare(overlays.remove, row);
      if (cmp === 0) {
        removeOverlaySkipped = true;
        continue;
      }
    }
    yield {row, relationships: {}};
  }

  if (!addOverlayYielded && overlays.add) {
    yield {row: overlays.add, relationships: {}};
  }
}

/**
 * Like {@link generateWithOverlay} but for unordered streams.
 * No `startAt` or comparator needed. Injects remove/old-edit rows eagerly
 * at the start, and suppresses add/new-edit rows inline by PK match.
 */
export function generateWithOverlayUnordered(
  rows: Iterable<Row>,
  constraint: Constraint | undefined,
  overlay: Overlay | undefined,
  lastPushedEpoch: number,
  primaryKey: PrimaryKey,
  filterPredicate?: (row: Row) => boolean,
  multiConstraints?: readonly MultiConstraint[],
) {
  let overlayToApply: Overlay | undefined = undefined;
  if (overlay && lastPushedEpoch >= overlay.epoch) {
    overlayToApply = overlay;
  }
  let overlays: Overlays = {add: undefined, remove: undefined};
  switch (overlayToApply?.change[SourceChangeIndex.TYPE]) {
    case ChangeType.ADD:
      overlays = {
        add: overlayToApply.change[SourceChangeIndex.ROW],
        remove: undefined,
      };
      break;
    case ChangeType.REMOVE:
      overlays = {
        add: undefined,
        remove: overlayToApply.change[SourceChangeIndex.ROW],
      };
      break;
    case ChangeType.EDIT:
      overlays = {
        add: overlayToApply.change[SourceChangeIndex.ROW],
        remove: overlayToApply.change[SourceChangeIndex.OLD_ROW],
      };
      break;
  }
  if (constraint) {
    overlays = overlaysForConstraint(overlays, constraint);
  }
  overlays = applyMultiConstraintsToOverlays(overlays, multiConstraints);
  if (filterPredicate) {
    overlays = overlaysForFilterPredicate(overlays, filterPredicate);
  }
  return generateWithOverlayInnerUnordered(rows, overlays, primaryKey);
}

export function* generateWithOverlayInnerUnordered(
  rowIterator: Iterable<Row>,
  overlays: Overlays,
  primaryKey: PrimaryKey,
) {
  // Eager inject: yield the add overlay at the start (row not yet in storage)
  if (overlays.add) {
    yield {row: overlays.add, relationships: {}};
  }
  // Stream with inline suppress: skip the remove overlay (row still in storage)
  let removeSkipped = false;
  for (const row of rowIterator) {
    if (
      !removeSkipped &&
      overlays.remove &&
      rowMatchesPK(overlays.remove, row, primaryKey)
    ) {
      removeSkipped = true;
      continue;
    }
    yield {row, relationships: {}};
  }
}

function rowMatchesPK(a: Row, b: Row, primaryKey: PrimaryKey): boolean {
  for (const key of primaryKey) {
    if (!valuesEqual(a[key], b[key])) {
      return false;
    }
  }
  return true;
}

/**
 * A location to begin scanning an index from. Can either be a specific value
 * or the min or max possible value for the type. This is used to start a scan
 * at the beginning of the rows matching a constraint.
 */
type Bound = Value | MinValue | MaxValue;
export type RowBound = Record<string, Bound>;
export const minValue = Symbol('min-value');
type MinValue = typeof minValue;
export const maxValue = Symbol('max-value');
type MaxValue = typeof maxValue;

function isAscending(rows: Row[], comparator: Comparator): boolean {
  for (let i = 1; i < rows.length; i++) {
    if (comparator(rows[i - 1], rows[i]) > 0) {
      return false;
    }
  }
  return true;
}

// A string that sorts the same by UTF-16 code unit as it does by UTF-8 byte,
// and that can be joined with U+0000, holds neither a surrogate nor U+0000.
const notJoinableRe = /[\0\ud800-\udfff]/;

/**
 * `rows` in primary key order without calling a comparator, for a key whose
 * columns all hold strings. Returns `undefined`, leaving `rows` untouched, when
 * a key value is not a string or cannot be ordered this way.
 *
 * Rows whose key is not their order in the replica (a compound key is stored
 * under a hash) reach `pushAdds` shuffled, so they get a full sort, and a
 * comparator sort calls back into JS for each of its N log N comparisons. On
 * Hermes that was 204ms for 60,000 rows with a two-column key. Sorting one
 * joined string per row with the engine's own string comparison takes 64ms
 * there, and the same as the comparator sort on V8 (33ms).
 *
 * The row's position rides at the end of its string. It never decides the
 * order, because primary keys are distinct.
 */
function sortedByStringKey(
  rows: readonly Row[],
  key: PrimaryKey,
): Row[] | undefined {
  const joined: string[] = [];
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    let s = '';
    for (let c = 0; c < key.length; c++) {
      const v = row[key[c]];
      if (typeof v !== 'string' || notJoinableRe.test(v)) {
        return undefined;
      }
      s += v + '\0';
    }
    joined.push(s + i);
  }
  joined.sort();
  const sorted: Row[] = [];
  for (let i = 0; i < joined.length; i++) {
    const s = joined[i];
    sorted.push(rows[Number(s.slice(s.lastIndexOf('\0') + 1))]);
  }
  return sorted;
}

export function makeBoundComparator(sort: Ordering): Comparator {
  // Pre-extract the first two keys/directions to avoid per-call array access.
  // All paths share one function literal (single SFI) so the BTree comparator call site
  // stays monomorphic across indexes with different sort orderings, preventing V8 IC deopt.
  // Even a 2-SFI split (e.g. separate len=1 path) creates a polymorphic IC that
  // measurably regresses performance, so we keep a single return body.
  const len = sort.length;
  const k0 = sort[0][0];
  const a0 = sort[0][1] === 'asc';
  const k1 = len > 1 ? sort[1][0] : '';
  const a1 = len > 1 ? sort[1][1] === 'asc' : true;

  return (a: RowBound, b: RowBound) => {
    const c0 = a0 ? compareBounds(a[k0], b[k0]) : compareBounds(b[k0], a[k0]);
    if (len === 1 || c0 !== 0) return c0;
    const c1 = a1 ? compareBounds(a[k1], b[k1]) : compareBounds(b[k1], a[k1]);
    if (len === 2 || c1 !== 0) return c1;
    // Hot! Do not use destructuring
    for (let i = 2; i < len; i++) {
      const cmp = compareBounds(a[sort[i][0]], b[sort[i][0]]);
      if (cmp !== 0) return sort[i][1] === 'asc' ? cmp : -cmp;
    }
    return 0;
  };
}

function compareBounds(a: Bound, b: Bound): number {
  if (a === b) {
    return 0;
  }
  // Use typeof to guard the Symbol sentinel checks first. This gives V8 a
  // clear type discriminant so the common non-symbol path compiles as a
  // specialised numeric/string fast-path without a Smi deopt when the
  // minValue/maxValue sentinel symbols appear.
  if (typeof a === 'symbol') {
    return a === minValue ? -1 : 1;
  }
  if (typeof b === 'symbol') {
    return b === minValue ? 1 : -1;
  }
  return compareValues(a, b);
}

export function generateRows(
  data: BTreeSet<Row>,
  scanStart: RowBound | undefined,
  reverse: boolean | undefined,
) {
  return reverse
    ? data.valuesFromReversed(scanStart as Row | undefined)
    : data.valuesFrom(scanStart as Row | undefined);
}

function stringify(change: SourceChange) {
  return JSON.stringify(change, (_, v) =>
    typeof v === 'bigint' ? v.toString() : v,
  );
}

/**
 * N-way merge of pre-sorted Node streams. Each input stream must yield
 * Nodes in `compare` order (and may interleave 'yield' values, which are
 * forwarded as-is). The merged stream yields Nodes in `compare` order.
 *
 * Implemented as a binary min-heap keyed by `compare(entry.row, ...)`, so
 * each emit costs O(log K) (K = number of streams) rather than the O(K)
 * a linear-scan-of-heads merge would. Matters when FlippedJoin chunks a
 * large `multiConstraints` IN-list into hundreds of sub-fetches.
 *
 * If the merged stream is closed early (e.g. downstream `Take` `break`s
 * after hitting its limit, prompting JS to call `.return()` on this
 * generator), the `finally` block propagates `.return()` to each
 * non-exhausted sub-iterator so the underlying sources (SQLite cursors,
 * etc.) can run their cleanup. Without this, mid-merge early-termination
 * leaves cursors open, causing later writes on the same connection to
 * fail with "database connection is busy executing a query".
 */
export function* mergeSortedStreams(
  streams: readonly Stream<Node | 'yield'>[],
  compare: (a: Node, b: Node) => number,
): Stream<Node | 'yield'> {
  const iterators: Iterator<Node | 'yield'>[] = streams.map(s =>
    s[Symbol.iterator](),
  );
  // True while iterators[i] hasn't yet returned `done`. The finally
  // block uses this to skip already-exhausted streams when propagating
  // `.return()`.
  const active = Array.from({length: iterators.length}).fill(true) as boolean[];

  // Min-heap of entries; `idx` tells us which stream to refill from
  // after the entry's row is emitted.
  type Entry = {row: Node; idx: number};
  const heap: Entry[] = [];

  const siftUp = (start: number) => {
    let i = start;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (compare(heap[i].row, heap[p].row) >= 0) return;
      const t = heap[i];
      heap[i] = heap[p];
      heap[p] = t;
      i = p;
    }
  };

  const siftDown = (start: number) => {
    let i = start;
    const n = heap.length;
    while (true) {
      const l = (i << 1) + 1;
      const r = l + 1;
      let smallest = i;
      if (l < n && compare(heap[l].row, heap[smallest].row) < 0) smallest = l;
      if (r < n && compare(heap[r].row, heap[smallest].row) < 0) smallest = r;
      if (smallest === i) return;
      const t = heap[i];
      heap[i] = heap[smallest];
      heap[smallest] = t;
      i = smallest;
    }
  };

  // Pull the next Node from iterator `idx`, forwarding any 'yield's.
  // Returns the Node, or `undefined` once the stream is exhausted.
  const pullNext = function* (
    idx: number,
  ): IterableIterator<'yield', Node | undefined, undefined> {
    while (true) {
      const r = iterators[idx].next();
      if (r.done) {
        active[idx] = false;
        return undefined;
      }
      if (r.value === 'yield') {
        yield 'yield';
        continue;
      }
      return r.value;
    }
  };

  try {
    // Prime: push the first row of each non-empty stream onto the heap.
    for (let i = 0; i < iterators.length; i++) {
      const row = yield* pullNext(i);
      if (row !== undefined) {
        heap.push({row, idx: i});
        siftUp(heap.length - 1);
      }
    }

    while (heap.length > 0) {
      // Root is the global min across all active streams.
      const top = heap[0];
      yield top.row;
      const next = yield* pullNext(top.idx);
      if (next !== undefined) {
        // Refill root in place (top === heap[0]) and sift down. The
        // already-yielded `top.row` value is captured by the yield, so
        // mutating it here doesn't affect what was emitted.
        top.row = next;
        siftDown(0);
      } else {
        // Stream exhausted. Move tail to root and shrink. Pop returns
        // the last entry; if the heap had only one entry it was the
        // root we just yielded, so we just leave the heap empty.
        const last = must(heap.pop());
        if (heap.length > 0) {
          heap[0] = last;
          siftDown(0);
        }
      }
    }
  } finally {
    // Close any iterators that aren't already exhausted so their
    // `finally` blocks (which release cursors / cached statements) run.
    for (let i = 0; i < iterators.length; i++) {
      if (active[i]) {
        iterators[i].return?.();
      }
    }
  }
}
