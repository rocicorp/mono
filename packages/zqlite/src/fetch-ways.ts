import type {SQLQuery} from '@databases/sql';
import SQLite3Database, {SqliteError} from '@rocicorp/zero-sqlite3';
import {unreachable} from '../../shared/src/asserts.ts';
import type {ReadonlyJSONValue} from '../../shared/src/json.ts';
import {getOrInsertComputed} from '../../shared/src/map.ts';
import {must} from '../../shared/src/must.ts';
import {assignProperty} from '../../shared/src/objects.ts';
import type {Ordering} from '../../zero-protocol/src/ast.ts';
import type {SchemaValue} from '../../zero-schema/src/table-schema.ts';
import {createPredicate} from '../../zql/src/builder/filter.ts';
import type {Database, Statement} from './db.ts';
import {getOrInsertBounded} from './internal/bounded-map.ts';
import {compileInline} from './internal/sql-inline.ts';
import {compile, format, formatPlannedOnce, sql} from './internal/sql.ts';
import {
  Binding,
  buildHoldsQuery,
  buildIndexedByQuery,
  buildRowsQuery,
  buildWalkQuery,
  mayFindByPattern,
  metByFew,
  withoutIndex,
  type Select,
  type Term,
} from './query-builder.ts';
import {rowidName} from './rowid.ts';
import {accessPlan, getScanstatusLoops} from './scan-status.ts';
import type {TableIndex} from './table-indexes.ts';

/**
 * The ways to read the rows of a SELECT whose order one index gives while
 * another one finds the rows. SQLite can walk the first and leave out every
 * row that does not match, or find the rows with the second and sort them.
 *
 * For a reader that stops early, which of the two is cheap depends on where
 * the matching rows stand in the order. SQLite does not know that, nor that the
 * reader stops: it chooses by what it costs to read every row. So it may walk
 * past the whole table for a value whose rows come last, and sort half of the
 * table for the first rows of a common one.
 *
 * Each way is a SELECT of its own, and all of them give the same rows in the
 * same total order. SQLite plans each but its own once, whatever the values are.
 * `limited-fetch.ts` finds out which to read by as it goes.
 */
export type Ways = {
  /** Built and formatted once for each way. */
  readonly query: (way: WayQuery) => ReturnType<typeof format>;
  /**
   * The indexes that find the rows, each by conditions that no other one seeks.
   * Which of them finds the fewest rows depends on the values.
   */
  readonly valueIndexes: readonly ValueIndex[];
  /**
   * Which way SQLite itself takes, or `undefined` if that depends on the values
   * of a fetch: it plans a SELECT anew for them if it has samples of the table,
   * and for the pattern of a LIKE.
   */
  readonly ownWay: Exclude<OwnWay, 'other'> | undefined;
  /** Which one it takes by the plan that `plan` gives. */
  readonly ownWayOf: (plan: string) => OwnWay;
  /** How many rows SQLite expects a walk of the whole order to pass. */
  readonly rows: number;
  /** How many columns a row has, each of which a sort copies. */
  readonly width: number;
  /** What the index of a walk gives of the order, and what it leaves to sort. */
  readonly walkOrder: Ordering;
  readonly tieOrder: Ordering;
};

/**
 * Walks the order as the ways do, or sorts the rows that one of the
 * {@link Ways.valueIndexes} finds, or reads them in any other way.
 */
export type OwnWay = 'walk' | 'sort' | 'other';

export type ValueIndex = {
  readonly name: string;
  /** Whether SQLite, left to itself, sorts the rows that it finds. */
  readonly isOwn: boolean;
  /**
   * Whether it gives the order too. Its rows are then read in the order, with
   * no need to sort them. The index of the walks may be such a one.
   */
  readonly givesOrder: boolean;
};

/**
 * The SELECT of a way. `own` is the SELECT itself, `plan` tells how SQLite reads
 * that for the values of a fetch, and `holds` how many rows an index finds. The
 * others but `walkByRows` use one of {@link Ways.valueIndexes} as well.
 */
export type WayQuery =
  | 'own'
  | 'plan'
  | 'walkByRows'
  | readonly [name: 'walkByIndexes' | 'sort' | 'holds', valueIndex: string];

/** More texts than the SELECTs of a table are expected to have. */
const MAX_TEXTS = 1000;

type PartialIndex = TableIndex & {readonly predicate: SQLQuery};

/** Finds the {@link Ways} of the SELECTs of one table. */
export class WaysFinder {
  readonly #tableName: string;
  readonly #columns: Readonly<Record<string, SchemaValue>>;
  readonly #indexes: readonly TableIndex[];
  readonly #partialIndexes: readonly PartialIndex[];
  readonly #choices = new Map<string, Choice | null>();
  readonly #hasAllRowsByText = new Map<string, boolean>();
  #rowid: string | undefined;
  #isSampled: boolean | undefined;

  constructor(
    tableName: string,
    columns: Readonly<Record<string, SchemaValue>>,
    indexes: readonly TableIndex[],
  ) {
    this.#tableName = tableName;
    this.#columns = columns;
    this.#indexes = indexes;
    this.#partialIndexes = indexes.filter(isPartial);
  }

  /**
   * The ways to read `select`, whose SQL is `text`, or `undefined` if there is
   * only SQLite's own, or if that finds the rows by a condition that the ways do
   * not. That takes a few plans of SQLite, and only for the first SELECT of a
   * text.
   */
  find(db: Database, select: Select, text: string): Ways | undefined {
    const asked = askedBy(select);
    const usable = this.#partialIndexes.filter(index =>
      this.#hasAllRows(db, index, asked.terms),
    );
    const choice = getOrInsertBounded(
      this.#choices,
      [text, ...usable.map(({name}) => name)].join('\0'),
      MAX_TEXTS,
      () =>
        this.#choose(
          db,
          asked,
          this.#indexes.filter(
            index => !isPartial(index) || usable.includes(index),
          ),
        ) ?? null,
    );
    if (choice === null || mayContradict(asked.terms)) {
      return undefined;
    }
    const isSampled = (this.#isSampled ??= hasSamples(db, this.#tableName));
    if (isSampled && hasTwoOfAKind(asked.terms)) {
      // The samples tell SQLite which of the two has fewer rows.
      return undefined;
    }
    const isPlannedForValues = isSampled || this.#mayFindByPattern(asked.terms);
    return this.#waysOf(
      isPlannedForValues ? {...choice, ownWay: undefined} : choice,
      asked,
    );
  }

  #mayFindByPattern(terms: readonly Term[]): boolean {
    return terms.some(
      ({condition, columns}) =>
        condition !== undefined &&
        mayFindByPattern(condition) &&
        this.#indexes.some(index =>
          columns.some(column => index.columns.includes(column)),
        ),
    );
  }

  /** Whether `index` has all the rows that meet `terms`. */
  #hasAllRows(
    db: Database,
    {name, predicate}: PartialIndex,
    terms: readonly Term[],
  ): boolean {
    const clause = compile(predicate);
    const compared = terms.filter(term =>
      readsOnly(term, column => clause.includes(compile(sql.ident(column)))),
    );
    if (compared.length === 0) {
      return false;
    }
    // SQLite tells whether a value implies the predicate only if it sees it.
    const where = compared.map(({sql: condition}) =>
      format(condition).values.some(value => value instanceof Binding)
        ? condition
        : sql.__dangerous__rawValue(compileInline(condition)),
    );
    const text = compile(buildIndexedByQuery(this.#tableName, name, where));
    return getOrInsertBounded(
      this.#hasAllRowsByText,
      text,
      MAX_TEXTS,
      () => readPlan(db, text) !== undefined,
    );
  }

  #choose(
    db: Database,
    asked: Asked,
    indexes: readonly TableIndex[],
  ): Choice | undefined {
    const {terms, order} = asked;
    if (
      order.length === 0 ||
      indexes.some(index => findsOneRowPerValue(index, terms))
    ) {
      return undefined;
    }
    const walks = indexes
      .flatMap(index => walkOf(index, asked) ?? [])
      .filter(walk => indexes.some(index => findsMore(index, terms, walk)))
      .sort((a, b) => b.terms.length - a.terms.length);
    if (walks.length === 0) {
      return undefined;
    }
    const own = this.#planOwn(db, asked, indexes);
    const rowid = (this.#rowid ??= readRowidName(db, this.#tableName));
    if (own === undefined || rowid === undefined) {
      return undefined;
    }
    for (const walk of walks) {
      if (own.way === 'walk' && walk.index.name !== own.index) {
        continue;
      }
      const sorts = this.#planSorts(db, asked, walk, indexes, own);
      const walked = sorts && this.#planWalk(db, asked, walk, sorts, rowid);
      if (walked && (own.way === 'sort' || walked.walkPlan === own.explain)) {
        return {...walked, orderIndex: walk.index, ownWay: own.way};
      }
    }
    return undefined;
  }

  #planOwn(
    db: Database,
    asked: Asked,
    indexes: readonly TableIndex[],
  ): OwnPlan | undefined {
    const query = this.#ownQuery(asked, predicatesOf(indexes));
    const plan = readPlan(db, compile(query));
    if (plan === undefined) {
      return undefined;
    }
    // A sort by a column that has one value alone is no full one.
    const walks =
      plan.sort !== 'full' &&
      indexes.some(
        index =>
          index.name === plan.index && walkOf(index, asked) !== undefined,
      );
    return {...plan, way: walks ? 'walk' : 'sort'};
  }

  /**
   * Finds the indexes by which SQLite finds the rows if it does not walk past
   * those that do not match. If each of them gives the order, it does not sort.
   */
  #planSorts(
    db: Database,
    asked: Asked,
    walk: Walk,
    indexes: readonly TableIndex[],
    own: OwnPlan,
  ): Sorted | undefined {
    const predicates = predicatesOf(indexes);
    const planOf = (query: SQLQuery) =>
      readPlan(db, formatPlannedOnce(query).text);
    const sorts: Seeking[] = [];
    for (const index of valueIndexesOf(asked, walk, indexes, own)) {
      const seeks = soughtTerms(index, asked.terms);
      if (sorts.some(other => seeks.every(t => other.seeks.includes(t)))) {
        // It finds no fewer rows than the other one.
        continue;
      }
      const isOwn = own.way === 'sort' && own.index === index.name;
      const sort = isOwn
        ? own
        : planOf(this.#sortQuery(asked, walk, index, predicates));
      const holds = planOf(this.#holdsQuery(asked, index));
      if (
        // Of two that seek by the same terms, SQLite takes the better one.
        sort?.index === index.name &&
        // It may count by another index, which then has the same rows.
        sort.seek !== undefined &&
        sort.seek === holds?.seek
      ) {
        const givesOrder = !isOwn && sort.sort !== 'full';
        sorts.push({index, isOwn, givesOrder, seeks, seek: sort.seek});
      }
    }
    // It may find them by a condition that is not known to find any, such as an
    // `or` of columns with an index each.
    const isKnown =
      own.way === 'walk' ||
      own.access === 'scan' ||
      sorts.some(({seek}) => seek === own.seek);
    return !isKnown || sorts.every(({givesOrder}) => givesOrder)
      ? undefined
      : {sorts, predicates};
  }

  /** Finds how much of the order the index of `walk` gives. */
  #planWalk(
    db: Database,
    asked: Asked,
    walk: Walk,
    sorted: Sorted,
    rowid: string,
  ): (Walked & Pick<Choice, 'walkPlan' | 'rows'>) | undefined {
    // A column of the index may be in another direction than the order has it.
    for (let {length} = walk; length > 0; length--) {
      const walked = {...sorted, rowid, length};
      // SQLite plans a walk by rows like one by any of the indexes: they differ
      // in a condition that no index serves.
      const [{index}] = sorted.sorts;
      const query = this.#walkQuery(asked, walk, walked, index);
      const plan = readPlan(db, formatPlannedOnce(query).text);
      if (plan?.index === walk.index.name && plan.sort === 'none') {
        return {...walked, rows: plan.rows, walkPlan: plan.explain};
      }
    }
    return undefined;
  }

  #waysOf(choice: Choice, asked: Asked): Ways {
    const {orderIndex, sorts, predicates, length, ownWay, walkPlan, rows} =
      choice;
    const walk = must(walkOf(orderIndex, asked));
    const build = (way: WayQuery): ReturnType<typeof format> => {
      switch (way) {
        case 'own':
          return format(this.#ownQuery(asked, predicates));
        case 'plan':
          return format(
            sql`EXPLAIN QUERY PLAN ${this.#ownQuery(asked, predicates)}`,
          );
        case 'walkByRows':
          return formatPlannedOnce(this.#walkQuery(asked, walk, choice));
      }
      const [query, valueIndex] = way;
      const {index} = must(sorts.find(({index}) => index.name === valueIndex));
      switch (query) {
        case 'walkByIndexes':
          return formatPlannedOnce(this.#walkQuery(asked, walk, choice, index));
        case 'sort':
          return formatPlannedOnce(
            this.#sortQuery(asked, walk, index, predicates),
          );
        case 'holds':
          return formatPlannedOnce(this.#holdsQuery(asked, index));
        default:
          unreachable(query);
      }
    };
    const queries = new Map<string, ReturnType<typeof format>>();
    return {
      query: way => getOrInsertComputed(queries, String(way), () => build(way)),
      valueIndexes: sorts.map(({index: {name}, isOwn, givesOrder}) => ({
        name,
        isOwn,
        givesOrder,
      })),
      ownWay,
      ownWayOf: plan => {
        if (plan === walkPlan) {
          return 'walk';
        }
        return sorts.some(
          ({seek, givesOrder}) => seek === seekOf(plan) && !givesOrder,
        )
          ? 'sort'
          : 'other';
      },
      rows,
      width: Object.keys(this.#columns).length,
      walkOrder: asked.order.slice(0, length),
      tieOrder: asked.order.slice(length),
    };
  }

  /** The SELECT itself, such that SQLite sees which partial indexes it can use. */
  #ownQuery(asked: Asked, predicates: readonly SQLQuery[]): SQLQuery {
    return predicates.length === 0
      ? asked.query
      : this.#rowsQuery(asked, [...predicates, ...asked.terms.map(termSQL)]);
  }

  /** Leaves SQLite only the conditions by which it seeks in `index`. */
  #sortQuery(
    asked: Asked,
    walk: Walk,
    index: TableIndex,
    predicates: readonly SQLQuery[],
  ): SQLQuery {
    const sought = soughtTerms(index, asked.terms);
    const terms = asked.terms.map(term => {
      if (!sought.includes(term)) {
        return withoutIndex(term.sql);
      }
      // The index of the walk would serve these, too.
      return isBoundBy(walk, term) ? term.sql : termMetByFew(term);
    });
    return this.#rowsQuery(asked, [...predicates, ...terms]);
  }

  #rowsQuery({order}: Asked, where: readonly SQLQuery[]): SQLQuery {
    return buildRowsQuery(this.#tableName, this.#columns, where, order);
  }

  /**
   * Counts the entries that SQLite passes in `index` if it seeks in it. Whether
   * they meet other conditions does not count, since it passes them to see that.
   */
  #holdsQuery({terms}: Asked, index: TableIndex): SQLQuery {
    return buildHoldsQuery(this.#tableName, [
      ...predicatesOf([index]),
      ...soughtTerms(index, terms).map(termMetByFew),
    ]);
  }

  /** @param valueIndex The one of a walk by the indexes. */
  #walkQuery(
    {terms, order}: Asked,
    walk: Walk,
    {sorts, rowid, length}: Walked,
    valueIndex?: TableIndex,
  ): SQLQuery {
    const told = (
      valueIndex ? [valueIndex] : sorts.map(({index}) => index)
    ).flatMap(index => toldBy(index, terms));
    return buildWalkQuery(this.#tableName, this.#columns, {
      rowid,
      bounds: [...predicatesOf([walk.index]), ...walk.terms.map(termSQL)],
      sought: valueIndex && toldConditions(valueIndex, terms),
      // Those that another index tells are first, so that the rest are
      // evaluated only for the rows that SQLite reads to sort them. Every row
      // within the bounds meets those of the start row, but for the first ones.
      matches: [
        ...new Set([
          ...told.filter(({isOfStart}) => !isOfStart),
          ...terms.filter(({isOfStart}) => !isOfStart),
          ...terms,
        ]),
      ]
        .filter(term => !walk.terms.includes(term))
        .map(termSQL),
      order: order.slice(0, length),
    });
  }
}

/** What a {@link Select} asks for. */
type Asked = Pick<Select, 'query' | 'order'> & {
  readonly terms: readonly Term[];
};

function askedBy(select: Select): Asked {
  const terms = select.terms();
  const held = new Set(terms.filter(isHeld).map(({columns}) => columns[0]));
  return {
    query: select.query,
    terms,
    // A column that is the same in every row orders none of them.
    order: select.order.filter(([field]) => !held.has(field)),
  };
}

/**
 * Whether no row may meet one of `terms`: by the values to which the others hold
 * its columns, or because it reads none. SQLite sees that before it reads a row.
 * The values of a constraint are not known yet, so they may be such ones.
 */
function mayContradict(terms: readonly Term[]): boolean {
  const holders = new Map(
    terms
      .filter(isHeld)
      .toReversed()
      .map(term => [term.columns[0], term]),
  );
  return terms.some(term => {
    const {columns, condition, isOfStart} = term;
    const held = columns.flatMap(column => holders.get(column) ?? []);
    if (isOfStart || held.length < columns.length || held.includes(term)) {
      return false;
    }
    const row: Record<string, ReadonlyJSONValue> = {};
    for (const holder of held) {
      const value = holder.compares === '=' ? holder.value : null;
      if (value === undefined) {
        return true;
      }
      assignProperty(row, holder.columns[0], value);
    }
    return condition === undefined || !createPredicate(condition)(row);
  });
}

/**
 * Whether a column is compared to two lists, or bounded twice on one side. The
 * bound of the start row is known to be the closer one.
 */
function hasTwoOfAKind(terms: readonly Term[]): boolean {
  const kinds = terms.flatMap(({compares, columns, isOfStart}) =>
    compares === 'in' || (!isOfStart && (compares === '>' || compares === '<'))
      ? columns.map(column => `${compares} ${column}`)
      : [],
  );
  return new Set(kinds).size < kinds.length;
}

/** An index by which SQLite finds the rows, and sorts them if need be. */
type Sort = Pick<ValueIndex, 'isOwn' | 'givesOrder'> & {
  readonly index: TableIndex;
  /** What SQLite says of the columns by which it seeks. */
  readonly seek: string;
};

/** With the terms by which it finds them. */
type Seeking = Sort & {readonly seeks: readonly Term[]};

type Sorted = {
  readonly sorts: readonly Sort[];
  /** The predicates of the partial indexes that have all the rows. */
  readonly predicates: readonly SQLQuery[];
};

type Walked = Sorted & {
  readonly rowid: string;
  /** How many columns of the order the index of the walk gives. */
  readonly length: number;
};

/** What the {@link Ways} of every SELECT of one text have in common. */
type Choice = Walked &
  Pick<Ways, 'ownWay' | 'rows'> & {
    readonly orderIndex: TableIndex;
    /** What SQLite says of its plan if it walks. */
    readonly walkPlan: string;
  };

type QueryPlan = ReturnType<typeof accessPlan> & {
  /** What SQLite says of how it finds the rows, and by what. */
  readonly explain: string;
  /** The part of it that names the columns by which it seeks, if it does. */
  readonly seek: string | undefined;
  /** The index that the rows are read by, or the table. */
  readonly index: string | undefined;
  /** How many rows SQLite expects to read. */
  readonly rows: number;
};

/** The plan of the SELECT itself. */
type OwnPlan = QueryPlan & {readonly way: Exclude<OwnWay, 'other'>};

/** As in `SEARCH issue USING INDEX issue_project (projectID=? AND created>?)`. */
const SEEK = /\(.*\)$/u;

function seekOf(explain: string): string | undefined {
  return SEEK.exec(explain)?.[0];
}

/**
 * SQLite's plan for `text`, whatever its parameters are, or `undefined` if it
 * cannot prepare it: the table may have no rowid, or the text too many
 * parameters. The statement is not kept, since most of them are never run.
 */
function readPlan(db: Database, text: string): QueryPlan | undefined {
  let statement: Statement;
  try {
    statement = db.prepare(text);
  } catch (e) {
    if (e instanceof SqliteError) {
      return undefined;
    }
    throw e;
  }
  const loops = getScanstatusLoops(statement);
  const loop = loops.find(({parentId}) => parentId === 0);
  return (
    loop && {
      ...accessPlan(loops),
      explain: loop.explain,
      seek: seekOf(loop.explain),
      index: statement.scanStatus(
        loop.idx,
        SQLite3Database.SQLITE_SCANSTAT_NAME,
        1,
      ),
      rows: loop.est,
    }
  );
}

function readRowidName(db: Database, tableName: string): string | undefined {
  const columns = db
    .prepare('SELECT lower(name) AS name FROM pragma_table_info(?)')
    .all<{name: string}>(tableName);
  return rowidName(new Set(columns.map(({name}) => name)));
}

/**
 * Whether SQLite has samples of the table's values. An `ANALYZE` takes them
 * unless it has a limit, as zero-cache's has.
 */
function hasSamples(db: Database, tableName: string): boolean {
  return (
    db
      .prepare(`SELECT 1 FROM sqlite_master WHERE name = 'sqlite_stat4'`)
      .get() !== undefined &&
    db
      .prepare('SELECT 1 FROM sqlite_stat4 WHERE tbl = ? LIMIT 1')
      .get(tableName) !== undefined
  );
}

/** A walk of an index that may give the order. */
type Walk = {
  readonly index: TableIndex;
  /** Those that decide where the walk starts and ends. */
  readonly terms: readonly Term[];
  /** How many columns of the order follow in the index. */
  readonly length: number;
};

function walkOf(index: TableIndex, {terms, order}: Asked): Walk | undefined {
  const held = index.columns.map(column =>
    terms.find(term => isHeld(term) && term.columns[0] === column),
  );
  const firstNotHeld = held.indexOf(undefined);
  const firstOther = order.findIndex(
    ([field], i) => field !== index.columns[firstNotHeld + i],
  );
  if (firstNotHeld === -1 || firstOther === 0) {
    return undefined;
  }
  const [[leading]] = order;
  const bounds = boundsOf(terms, leading);
  // SQLite finds the rows of a list's values one after the other, and would pass
  // all of those ahead of the start row.
  const list = bounds.some(({isOfStart}) => isOfStart)
    ? undefined
    : comparedToFewest(
        terms.filter(({columns}) => columns.length === 1),
        leading,
      );
  return {
    index,
    terms: [
      ...held.slice(0, firstNotHeld).filter(term => term !== undefined),
      ...(list ? [list] : bounds),
    ],
    length: firstOther === -1 ? order.length : firstOther,
  };
}

/**
 * The indexes that find rows by more than `walk` does, and its own if it finds
 * any by more than the start row. SQLite's own choice is first, and then those
 * that seek by more terms.
 */
function valueIndexesOf(
  {terms}: Asked,
  walk: Walk,
  indexes: readonly TableIndex[],
  own: QueryPlan,
): readonly TableIndex[] {
  const seeks = (index: TableIndex) => soughtTerms(index, terms).length;
  const isChosen = (index: TableIndex) =>
    index !== walk.index && index.name === own.index;
  return indexes
    .filter(
      index =>
        findsMore(index, terms, walk) ||
        (index === walk.index && walk.terms.some(({isOfStart}) => !isOfStart)),
    )
    .sort(
      (a, b) =>
        Number(isChosen(b)) - Number(isChosen(a)) || seeks(b) - seeks(a),
    );
}

/** Whether SQLite seeks in `index` by a term that does not bound `walk`. */
function findsMore(
  index: TableIndex,
  terms: readonly Term[],
  walk: Walk,
): boolean {
  return (
    index !== walk.index &&
    soughtTerms(index, terms).some(term => !isBoundBy(walk, term))
  );
}

/** Whether `term` reads only columns that bound `walk`. */
function isBoundBy({terms}: Walk, {columns}: Term): boolean {
  return columns.every(column =>
    terms.some(bound => bound.columns.includes(column)),
  );
}

/**
 * The terms by which SQLite seeks in `index`, and which an entry of it tells:
 * those of the columns that lead it.
 */
function soughtTerms(
  index: TableIndex,
  terms: readonly Term[],
): readonly Term[] {
  const told = toldBy(index, terms);
  const sought: Term[] = [];
  for (const column of index.columns) {
    if (column === null) {
      break;
    }
    const term = comparedToFewest(told, column);
    if (term === undefined) {
      return [...sought, ...boundsOf(told, column)];
    }
    if (!sought.includes(term)) {
      sought.push(term);
    }
  }
  return sought;
}

/** The term that compares `column` to the fewest values, if any does. */
function comparedToFewest(
  terms: readonly Term[],
  column: string,
): Term | undefined {
  const valuesOf = (term: Term) =>
    term.compares === 'in' ? term.listLength : 1;
  const [fewest] = terms
    .filter(
      term =>
        (isHeld(term) || term.compares === 'in') &&
        term.columns.includes(column),
    )
    .sort((a, b) => valuesOf(a) - valuesOf(b));
  return fewest;
}

/**
 * The terms that bound `column`, one on each side. That of the start row comes
 * before those of the filter, and is the closer one, as that row meets them.
 */
function boundsOf(terms: readonly Term[], column: string): readonly Term[] {
  const find = (kind: Term['compares']) =>
    terms.find(
      ({compares, columns}) => compares === kind && columns[0] === column,
    );
  return [find('>') ?? find('notNull'), find('<')].filter(
    term => term !== undefined,
  );
}

/** Whether `index` has a row at most for each value that `terms` ask for. */
function findsOneRowPerValue(
  {isUnique, columns}: TableIndex,
  terms: readonly Term[],
): boolean {
  return (
    isUnique &&
    columns.every(column =>
      terms.some(
        ({compares, columns}) =>
          (compares === '=' || compares === 'in') &&
          columns.some(compared => compared === column),
      ),
    )
  );
}

function isPartial(index: TableIndex): index is PartialIndex {
  return index.predicate !== undefined;
}

/** Whether `term` leaves its column one value. */
function isHeld({compares}: Term): boolean {
  return compares === '=' || compares === 'null';
}

/** The conditions that `index` tells, by which SQLite finds rows in it alone. */
function toldConditions(
  index: TableIndex,
  terms: readonly Term[],
): readonly SQLQuery[] {
  const sought = soughtTerms(index, terms);
  return [
    ...predicatesOf([index]),
    ...toldBy(index, terms).map(term =>
      sought.includes(term) ? termMetByFew(term) : withoutIndex(term.sql),
    ),
  ];
}

/** The terms that an entry of the index tells, without its row. */
function toldBy(index: TableIndex, terms: readonly Term[]): readonly Term[] {
  return terms.filter(term =>
    readsOnly(term, column => index.columns.includes(column)),
  );
}

function readsOnly(
  {columns}: Term,
  isRead: (column: string) => boolean,
): boolean {
  return columns.length > 0 && columns.every(isRead);
}

function predicatesOf(indexes: readonly TableIndex[]): readonly SQLQuery[] {
  return indexes.flatMap(({predicate}) => predicate ?? []);
}

function termSQL(term: Term): SQLQuery {
  return term.sql;
}

function termMetByFew(term: Term): SQLQuery {
  return metByFew(term.sql);
}
