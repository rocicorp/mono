import type {SQLQuery} from '@databases/sql';
import {assert, unreachable} from '../../shared/src/asserts.ts';
import {deepEqual, type ReadonlyJSONValue} from '../../shared/src/json.ts';
import {
  isLikeOperator,
  isNegatedOperator,
  jsonLiteralType,
  type JsonPathReference,
  type Ordering,
  type OrderPart,
  type SimpleCondition,
  type ValuePosition,
} from '../../zero-protocol/src/ast.ts';
import type {
  SchemaValue,
  ValueType,
} from '../../zero-schema/src/table-schema.ts';
import {valueTypeOf} from '../../zero-types/src/schema-value.ts';
import type {NoSubqueryCondition} from '../../zql/src/builder/filter.ts';
import type {Constraint} from '../../zql/src/ivm/constraint.ts';
import type {
  FetchRequest,
  MultiConstraint,
  Start,
} from '../../zql/src/ivm/operator.ts';
import {sql} from './internal/sql.ts';

/** A condition of a `WHERE`, with what tells whether an index serves it. */
export type Term = Comparison & {
  readonly sql: SQLQuery;
  /** The columns it reads. */
  readonly columns: readonly string[];
  /** The part of the fetch's filter that it is, if it is one. */
  readonly condition?: NoSubqueryCondition | undefined;
  /** Whether it says which rows come after the start row. */
  readonly isOfStart?: boolean | undefined;
};

/** How a {@link Term} compares its columns to values, if it does nothing else. */
type Comparison =
  /** Holds its one column to a value. That of a constraint is not known yet. */
  | {
      readonly compares: '=';
      readonly value?: ReadonlyJSONValue | undefined;
    }
  /** Holds its one column to NULL. */
  | {readonly compares: 'null'}
  /** Finds the values of a list. */
  | {readonly compares: 'in'; readonly listLength: number}
  /** Bounds its one column on one side. */
  | {readonly compares: '>' | '<'}
  /** Bounds it by NULL, which is below every value. */
  | {readonly compares: 'notNull'}
  | {readonly compares?: undefined};

/** One of the SELECTs of a fetch, and what it is made of. */
export type Select = {
  readonly query: SQLQuery;
  /** The conditions ANDed in the `WHERE`. */
  readonly terms: () => readonly Term[];
  /** The order of the rows, in the direction of the fetch. */
  readonly order: Ordering;
};

/**
 * Builds the SELECTs for a fetch. Running them in order and concatenating
 * their rows gives the fetch's rows, in order.
 *
 * There is a second SELECT only when the fetch starts at a non-NULL value of a
 * nullable leading sort column and walks towards its NULL group. The first
 * SELECT then leaves that group out so that SQLite can seek it (see
 * `gatherStartConstraints`), and the second fetches the group. NULLs sort
 * before every other value, so the group follows all of the first SELECT's
 * rows, and a fetch that stops early never needs to run the second.
 */
export function buildSelects(
  tableName: string,
  columns: Readonly<Record<string, SchemaValue>>,
  constraint: Constraint | undefined,
  filters: NoSubqueryCondition | undefined,
  order: Ordering | undefined,
  reverse: boolean | undefined,
  start: Start | undefined,
  multiConstraints?: readonly MultiConstraint[] | undefined,
  fetchFilters?: NoSubqueryCondition | undefined,
): readonly [Select] | readonly [Select, Select] {
  const from = sql`SELECT ${columnList(columns)} FROM ${sql.ident(tableName)}`;
  const leading = constraintTerms(constraint, multiConstraints, columns);

  // FilterStart can push down the same condition the source already has.
  // Repeating it can make SQLite sort instead of streaming in index order.
  const allFilters = [
    filters,
    deepEqual(filters, fetchFilters) ? undefined : fetchFilters,
  ].filter(f => f !== undefined);
  const trailing = allFilters.map(filtersToSQL);

  const fetchOrder = (order ?? []).map(([field, direction]): OrderPart => [
    field,
    reverse ? (direction === 'asc' ? 'desc' : 'asc') : direction,
  ]);
  const select = (
    startConstraint: StartConstraint | undefined,
    nullGroup: Term | undefined,
  ): Select => {
    const constraints = [
      ...leading.map(term => term.sql),
      ...(startConstraint ? [startToSQL(startConstraint)] : []),
      ...(nullGroup ? [nullGroup.sql] : []),
      ...trailing,
    ];
    const query =
      constraints.length > 0
        ? sql`${from} WHERE ${sql.join(constraints, sql` AND `)}`
        : from;
    return {
      query:
        fetchOrder.length > 0
          ? sql`${query} ${orderByToSQL(fetchOrder)}`
          : query,
      terms: () => [
        ...leading,
        ...(startConstraint ? startTerms(startConstraint, fetchOrder) : []),
        ...(nullGroup ? [nullGroup] : []),
        ...allFilters.flatMap(filterTerms),
      ],
      order: fetchOrder,
    };
  };

  if (!start) {
    return [select(undefined, undefined)];
  }

  assert(order !== undefined, 'start requires ordering');
  const startConstraint = gatherStartConstraints(
    start,
    reverse,
    order,
    columns,
  );
  const beforeNullGroup = select(startConstraint, undefined);
  const [leadingField] = order[0];
  if (
    !startConstraint.excludesNullGroup ||
    // The rest of the fetch would reject every row of the NULL group anyway.
    constraintsRejectNull(constraint, multiConstraints, leadingField) ||
    rejectsNull(filters, leadingField) ||
    rejectsNull(fetchFilters, leadingField)
  ) {
    return [beforeNullGroup];
  }
  return [
    beforeNullGroup,
    select(undefined, {
      sql: sql`${sql.ident(leadingField)} IS NULL`,
      columns: [leadingField],
      compares: 'null',
    }),
  ];
}

/** The SQL of {@link buildSelects}. */
export function buildSelectQueries(
  ...args: Parameters<typeof buildSelects>
): [SQLQuery] | [SQLQuery, SQLQuery] {
  const [select, nullGroup] = buildSelects(...args);
  return nullGroup ? [select.query, nullGroup.query] : [select.query];
}

function columnList(columns: Readonly<Record<string, SchemaValue>>): SQLQuery {
  return sql.join(
    Object.keys(columns).map(c => sql.ident(c)),
    sql`,`,
  );
}

/**
 * How many rows a walk of {@link buildWalkQuery} passes for each one that it
 * returns although it does not match. A prime, so that no pattern in which
 * rows are inserted and deleted leaves a table without them.
 */
export const ROWS_PER_BEAT = 127;

/** A walk of an order, with the conditions of its rows by what tells them. */
type Walk = {
  /** A name of the table's rowid. */
  readonly rowid: string;
  /** Told by the index that is walked, which has only rows that meet them. */
  readonly bounds: readonly SQLQuery[];
  /** Told by another index, without the row, in a walk by the indexes. */
  readonly sought?: readonly SQLQuery[] | undefined;
  /** All but `bounds`. */
  readonly matches: readonly SQLQuery[];
  /** What the index that is walked gives of the order. */
  readonly order: Ordering;
};

/**
 * The rows of `walk`, each followed by 1 if it matches. About one of
 * {@link ROWS_PER_BEAT} rows that do not match is returned too, followed by 0:
 * a walk hands back control however far apart its matches are.
 *
 * A walk by the indexes passes the rows that do not match `sought` by the rowids
 * that the index of those conditions finds, and reads only the other ones. One
 * of those that it reads in vain is followed by 2.
 */
export function buildWalkQuery(
  tableName: string,
  columns: Readonly<Record<string, SchemaValue>>,
  {rowid, bounds, sought, matches, order}: Walk,
): SQLQuery {
  const table = sql.ident(tableName);
  const row = sql.ident(rowid);
  const beat = sql`${row} % ${sql.__dangerous__rawValue(String(ROWS_PER_BEAT))} = 0`;
  // A `CASE` evaluates its conditions in order, which an `AND` does not.
  const passes = sought
    ? sql`CASE WHEN ${beat} THEN TRUE WHEN ${row} IN (SELECT ${row} FROM ${table} WHERE ${and(sought)}) THEN ${and(matches)} END`
    : sql`(${and(matches)} OR ${beat})`;
  const ofBeat = sought
    ? sql`CASE WHEN ${and(matches)} THEN 1 WHEN ${and(sought)} THEN 2 ELSE 0 END`
    : sql`${and(matches)} IS TRUE`;
  return sql`SELECT ${columnList(columns)},CASE WHEN ${beat} THEN ${ofBeat} ELSE TRUE END FROM ${table} WHERE ${joinAnd(
    [...bounds, passes],
  )} ${orderByToSQL(order)}`;
}

/** The rows that meet `where`. */
export function buildRowsQuery(
  tableName: string,
  columns: Readonly<Record<string, SchemaValue>>,
  where: readonly SQLQuery[],
  order: Ordering,
): SQLQuery {
  return sql`SELECT ${columnList(columns)} FROM ${sql.ident(tableName)} WHERE ${joinAnd(where)} ${orderByToSQL(order)}`;
}

/**
 * Finds the rows that meet `where` by the index of that name. SQLite refuses to
 * prepare it if that is a partial one that may not have all of them.
 */
export function buildIndexedByQuery(
  tableName: string,
  index: string,
  where: readonly SQLQuery[],
): SQLQuery {
  return sql`SELECT 1 FROM ${sql.ident(tableName)} INDEXED BY ${sql.ident(index)} WHERE ${joinAnd(where)}`;
}

/**
 * `condition`, which SQLite then uses no index for, see
 * https://www.sqlite.org/optoverview.html#disqualifying_where_clause_terms_using_unary_
 */
export function withoutIndex(condition: SQLQuery): SQLQuery {
  return sql`+(${condition})`;
}

/**
 * `condition`, which SQLite then expects few rows to meet, whatever its
 * statistics say, see https://www.sqlite.org/lang_corefunc.html#likelihood
 */
export function metByFew(condition: SQLQuery): SQLQuery {
  return sql`likelihood(${condition}, 0.000001)`;
}

/** Has a row if more rows meet `sought` than its last parameter says. */
export function buildHoldsQuery(
  tableName: string,
  sought: readonly SQLQuery[],
): SQLQuery {
  return sql`SELECT 1 FROM ${sql.ident(tableName)} WHERE ${and(
    sought,
  )} LIMIT 1 OFFSET ${sql.__dangerous__rawValue('?')}`;
}

function and(conditions: readonly SQLQuery[]): SQLQuery {
  return sql`(${joinAnd(conditions)})`;
}

function joinAnd(conditions: readonly SQLQuery[]): SQLQuery {
  return sql.join([...conditions], sql` AND `);
}

/**
 * `SELECT COUNT(*)` over the rows a fetch with `constraint` and `filters`
 * returns. Without an `ORDER BY`, SQLite counts entries of whichever index
 * covers the `WHERE` rather than reading and sorting the rows.
 */
export function buildCountQuery(
  tableName: string,
  columns: Record<string, SchemaValue>,
  constraint: Constraint | undefined,
  filters: NoSubqueryCondition | undefined,
): SQLQuery {
  const where = constraintsToSQL(constraint, columns);
  if (filters) {
    where.push(filtersToSQL(filters));
  }
  const select = sql`SELECT COUNT(*) FROM ${sql.ident(tableName)}`;
  return where.length > 0
    ? sql`${select} WHERE ${sql.join(where, sql` AND `)}`
    : select;
}

/**
 * The distinct values of `groupColumns` among the rows that pass `filters`,
 * each followed by its number of rows, in no particular order.
 */
export function buildGroupCountsQuery(
  tableName: string,
  groupColumns: readonly string[],
  filters: NoSubqueryCondition | undefined,
): SQLQuery {
  const cols = sql.join(
    groupColumns.map(c => sql.ident(c)),
    sql`, `,
  );
  const select = sql`SELECT ${cols}, COUNT(*) FROM ${sql.ident(tableName)}`;
  return filters
    ? sql`${select} WHERE ${filtersToSQL(filters)} GROUP BY ${cols}`
    : sql`${select} GROUP BY ${cols}`;
}

/**
 * {@link buildSelectQueries} for a fetch that needs only one SELECT, such as
 * one without a start row.
 */
export function buildSelectQuery(
  ...args: Parameters<typeof buildSelectQueries>
): SQLQuery {
  const [query, nullGroup] = buildSelectQueries(...args);
  assert(
    nullGroup === undefined,
    'The fetch needs a second SELECT for its NULL group; use buildSelectQueries',
  );
  return query;
}

/**
 * Whether `condition` is never true for a row whose `field` is NULL. Only a
 * comparison of `field` itself, alone or ANDed with other conditions, is
 * recognized. Every operator yields NULL for a NULL operand except `IS`,
 * `IS NOT` and `NOT IN`, which is true for an empty list.
 */
function rejectsNull(
  condition: NoSubqueryCondition | undefined,
  field: string,
): boolean {
  switch (condition?.type) {
    case undefined:
    case 'or':
      return false;
    case 'and':
      return condition.conditions.some(c => rejectsNull(c, field));
    case 'simple': {
      const {op, left, right} = condition;
      if (left.type !== 'column' || left.name !== field) {
        return false;
      }
      switch (op) {
        case 'IS':
          return right.type === 'literal' && right.value !== null;
        case 'IS NOT':
          return right.type === 'literal' && right.value === null;
        case 'NOT IN':
          return false;
        default:
          return true;
      }
    }
  }
}

/**
 * Whether the constraints of the fetch are never true for a row whose `field`
 * is NULL. {@link constraintsToSQL} compares the field with `=` and
 * {@link multiConstraintToSQL} with `IN`, neither of which is ever true for a
 * NULL operand, so the field being constrained at all is enough.
 */
function constraintsRejectNull(
  constraint: Constraint | undefined,
  multiConstraints: readonly MultiConstraint[] | undefined,
  field: string,
): boolean {
  if (constraint && field in constraint) {
    return true;
  }
  // `multiConstraintToSQL` takes its key list from the first entry and asserts
  // that the rest match it.
  return multiConstraints?.some(mc => mc.length > 0 && field in mc[0]) === true;
}

/** The terms of a fetch's constraints, see {@link Select.terms}. */
function constraintTerms(
  constraint: Constraint | undefined,
  multiConstraints: readonly MultiConstraint[] | undefined,
  columns: Readonly<Record<string, SchemaValue>>,
): readonly Term[] {
  const keys = Object.keys(constraint ?? {});
  const terms = constraintsToSQL(constraint, columns).map((sql, i): Term => ({
    sql,
    columns: [keys[i]],
    compares: '=',
  }));
  for (const mc of multiConstraints ?? []) {
    if (mc.length > 0) {
      const keys = Object.keys(mc[0]);
      terms.push({
        sql: multiConstraintToSQL(mc, columns),
        columns: keys,
        ...(mc.length === 1 && keys.length === 1
          ? {compares: '='}
          : {compares: 'in', listLength: mc.length}),
      });
    }
  }
  return terms;
}

/** The terms of a fetch's filter, see {@link Select.terms}. */
function filterTerms(condition: NoSubqueryCondition): readonly Term[] {
  if (
    condition.type === 'and' ||
    (condition.type === 'or' && condition.conditions.length === 1)
  ) {
    return condition.conditions.flatMap(c => filterTerms(c));
  }
  return [
    {
      sql: filtersToSQL(condition),
      columns: [...new Set(conditionColumns(condition))],
      ...comparison(condition),
      condition,
    },
  ];
}

function conditionColumns(condition: NoSubqueryCondition): readonly string[] {
  if (condition.type !== 'simple') {
    return condition.conditions.flatMap(c => conditionColumns(c));
  }
  const {left} = condition;
  switch (left.type) {
    case 'column':
      return [left.name];
    case 'json':
      return [left.value.name];
    case 'literal':
    case 'static':
      return [];
    default:
      unreachable(left);
  }
}

/** The pattern of a LIKE whose matches all begin with the same character. */
const LITERAL_BEGINNING = /^[^%_]/su;

/**
 * Whether an index may find the texts that begin as a pattern of `condition`
 * does. SQLite plans a SELECT anew for that, once it sees the pattern.
 */
export function mayFindByPattern(condition: NoSubqueryCondition): boolean {
  if (condition.type !== 'simple') {
    return condition.conditions.some(c => mayFindByPattern(c));
  }
  const {op, left, right} = condition;
  return (
    op === 'LIKE' &&
    left.type === 'column' &&
    right.type === 'literal' &&
    typeof right.value === 'string' &&
    LITERAL_BEGINNING.test(right.value)
  );
}

function comparison(condition: NoSubqueryCondition): Comparison {
  if (condition.type !== 'simple') {
    // SQLite finds the values of one column in an `or` like those of a list, see
    // https://www.sqlite.org/optoverview.html#or_optimizations
    const isList =
      condition.type === 'or' &&
      condition.conditions.every(c => comparison(c).compares === '=') &&
      new Set(conditionColumns(condition)).size === 1;
    return isList
      ? {compares: 'in', listLength: condition.conditions.length}
      : {};
  }
  const {op, left, right} = condition;
  if (left.type !== 'column' || right.type !== 'literal') {
    return {};
  }
  const {value} = right;
  switch (op) {
    case '=':
      return {compares: '=', value};
    case 'IS':
      return value === null ? {compares: 'null'} : {compares: '=', value};
    case 'IS NOT':
      return value === null ? {compares: 'notNull'} : {};
    case 'IN':
      // `comparisonToSQL` compares the value of a list of one with `=`.
      if (!Array.isArray(value)) {
        return {};
      }
      return value.length === 1
        ? {compares: '=', value: value[0]}
        : {compares: 'in', listLength: value.length};
    case '>':
    case '>=':
      return {compares: '>'};
    case '<':
    case '<=':
      return {compares: '<'};
    default:
      return {};
  }
}

function constraintsToSQL(
  constraint: Constraint | undefined,
  columns: Record<string, SchemaValue>,
) {
  if (!constraint) {
    return [];
  }

  const constraints: SQLQuery[] = [];
  for (const [key, value] of Object.entries(constraint)) {
    constraints.push(
      sql`${sql.ident(key)} = ${toSQLiteBinding(value, columns[key].type)}`,
    );
  }

  return constraints;
}

/**
 * Builds a single batched IN clause from a `MultiConstraint`. All entries
 * are assumed to share the same shape (the keys of the first entry);
 * FlippedJoin derives them from the same parentKey for all children.
 *
 * Single-column form: `col IN (?, ?, ?)`
 * Compound form:      `(a, b) IN (VALUES (?, ?), (?, ?), …)`
 *
 * NOTE: SQLite optimizes `col IN (literal-list)` using the column's index;
 * verified via EXPLAIN QUERY PLAN — see query-builder.test.ts.
 */
export function multiConstraintToSQL(
  multiConstraint: MultiConstraint,
  columns: Record<string, SchemaValue>,
): SQLQuery {
  assert(multiConstraint.length > 0, 'multiConstraint must be non-empty');
  // All entries share the same keys; pull the column list from the first.
  const keys = Object.keys(multiConstraint[0]);
  assert(keys.length > 0, 'multiConstraint entries must have at least one key');
  // Subsequent entries must share the first entry's shape — the SQL form
  // is `(col_a, col_b, …) IN VALUES (…)`, with one binding per key per
  // entry. Heterogeneous keys would silently produce incorrect bindings.
  for (let i = 1; i < multiConstraint.length; i++) {
    const entry = multiConstraint[i];
    assert(
      Object.keys(entry).length === keys.length && keys.every(k => k in entry),
      () =>
        `multiConstraint entries must share the same keys (entry 0: [${keys.join(
          ',',
        )}], entry ${i}: [${Object.keys(entry).join(',')}])`,
    );
  }

  if (keys.length === 1) {
    const key = keys[0];
    const colType = columns[key].type;
    return sql`${sql.ident(key)} IN (${sql.join(
      multiConstraint.map(c => sql`${toSQLiteBinding(c[key], colType)}`),
      sql`,`,
    )})`;
  }

  // Compound: `(col_a, col_b, …) IN (VALUES (?, ?, …), …)`
  const colList = sql`(${sql.join(
    keys.map(k => sql.ident(k)),
    sql`,`,
  )})`;
  const rows = multiConstraint.map(
    c =>
      sql`(${sql.join(
        keys.map(k => sql`${toSQLiteBinding(c[k], columns[k].type)}`),
        sql`,`,
      )})`,
  );
  return sql`${colList} IN (VALUES ${sql.join(rows, sql`,`)})`;
}

function orderByToSQL(order: Ordering): SQLQuery {
  return sql`ORDER BY ${sql.join(
    order.map(
      ([field, direction]) =>
        sql`${sql.ident(field)} ${sql.__dangerous__rawValue(direction)}`,
    ),
    sql`, `,
  )}`;
}

/**
 * Converts filters (conditions) to SQL WHERE clause.
 * This applies all filters present in the AST for a query to the source.
 */
export function filtersToSQL(filters: NoSubqueryCondition): SQLQuery {
  switch (filters.type) {
    case 'simple':
      return simpleConditionToSQL(filters);
    case 'and':
      return filters.conditions.length > 0
        ? sql`(${sql.join(
            filters.conditions.map(condition => filtersToSQL(condition)),
            sql` AND `,
          )})`
        : sql`TRUE`;
    case 'or':
      return filters.conditions.length > 0
        ? sql`(${sql.join(
            filters.conditions.map(condition => filtersToSQL(condition)),
            sql` OR `,
          )})`
        : sql`FALSE`;
  }
}

function simpleConditionToSQL(filter: SimpleCondition): SQLQuery {
  if (filter.left.type === 'json') {
    const json = jsonPathConditionToSQL(filter, filter.left);
    if (json) {
      return json;
    }
  }
  return comparisonToSQL(filter, valuePositionToSQL(filter.left));
}

/**
 * The longest `IN` list whose values are bound one by one. SQLite cannot see
 * the values of a list it reads with `json_each`: it plans for 25 values of
 * average frequency, and so can pass over the index that seeks a few rare
 * ones. Bound values it looks up in its statistics, as it does for `=`.
 * Running the statement costs about the same either way at any length, so
 * this only bounds the statement's text.
 */
const MAX_BOUND_IN_VALUES = 1000;

/**
 * Renders `filter`'s operator and right operand against an already-rendered
 * left operand.
 */
function comparisonToSQL(filter: SimpleCondition, left: SQLQuery): SQLQuery {
  const {op} = filter;
  if (op === 'IN' || op === 'NOT IN') {
    switch (filter.right.type) {
      case 'literal': {
        const {value} = filter.right;
        if (
          op === 'IN' &&
          Array.isArray(value) &&
          value.length > 0 &&
          value.length <= MAX_BOUND_IN_VALUES
        ) {
          const values = value.map(
            v => sql`${toSQLiteType(v, valueTypeOf(v))}`,
          );
          // SQLite parses `x IN (?)` as `x = +?`, and the `+` keeps it from
          // looking the value up in its statistics.
          return values.length === 1
            ? sql`${left} = ${values[0]}`
            : sql`${left} IN (${sql.join(values, sql`,`)})`;
        }
        return sql`${left} ${sql.__dangerous__rawValue(
          filter.op,
        )} (SELECT value FROM json_each(${JSON.stringify(value)}))`;
      }
      case 'static':
        throw new Error(
          'Static parameters must be replaced before conversion to SQL',
        );
    }
  }
  if (
    op === 'LIKE' ||
    op === 'NOT LIKE' ||
    op === 'ILIKE' ||
    op === 'NOT ILIKE'
  ) {
    return likeConditionToSQL(filter, left);
  }

  if (
    (op === 'IS' || op === 'IS NOT') &&
    filter.right.type === 'literal' &&
    filter.right.value === null
  ) {
    return sql`${left} ${sql.__dangerous__rawValue(op)} NULL`;
  }

  return sql`${left} ${sql.__dangerous__rawValue(
    filter.op,
  )} ${valuePositionToSQL(filter.right)}`;
}

const ASCII = /^\p{ASCII}*$/u;

// The only characters whose toLowerCase() holds an ASCII character: the Kelvin
// sign lowers to `k`, and `İ` to `i` and a combining dot, which is two
// characters for `_` to match.
const KELVIN = '\u212a';
const CAPITAL_I_WITH_DOT = '\u0130';
// The pattern characters those can match differently: k, i, and `_`.
const KELVIN_MATCHES = /k/i;
const CAPITAL_I_WITH_DOT_MATCHES = /[i_]/i;

function likeConditionToSQL(filter: SimpleCondition, left: SQLQuery): SQLQuery {
  const {op, right} = filter;
  // Mirror the in-memory IVM matcher (zql/src/builder/like.ts):
  //  * LIKE is case-sensitive. SQLite's GLOB is case-sensitive and its LIKE
  //    is not, so LIKE compiles to GLOB (see likeToGlob).
  //  * ILIKE lowers both operands. The IVM matcher uses toLowerCase(), and
  //    here the Unicode-aware lower() that @rocicorp/zero-sqlite3 provides
  //    via ICU. lower() is slow, since it looks up every character of every
  //    row, so an ASCII pattern uses SQLite's LIKE, which folds the case of
  //    ASCII letters only. That agrees unless the text holds a character
  //    that lowers to an ASCII one the pattern can match, so those rows go
  //    through lower().
  //  * Backslash is the default escape character in Postgres and in the IVM
  //    matcher, but SQLite has no default, so we specify `ESCAPE '\'`
  //    explicitly. The SQL literal '\' is a single backslash (SQLite does not
  //    process backslash escapes inside string literals).
  const negation = sql.__dangerous__rawValue(
    op === 'NOT LIKE' || op === 'NOT ILIKE' ? 'NOT ' : '',
  );
  const value = right.type === 'literal' ? right.value : undefined;
  if (op === 'LIKE' || op === 'NOT LIKE') {
    const pattern =
      typeof value === 'string'
        ? sql`${likeToGlob(value)}`
        : valuePositionToSQL(right);
    return sql`${left} ${negation}GLOB ${pattern}`;
  }
  const pattern = valuePositionToSQL(right);
  const lowered = sql`lower(${left}) ${negation}LIKE lower(${pattern}) ESCAPE '\\'`;
  if (typeof value !== 'string' || !ASCII.test(value)) {
    return lowered;
  }
  const like = sql`${left} ${negation}LIKE ${pattern} ESCAPE '\\'`;
  const guards: SQLQuery[] = [];
  if (KELVIN_MATCHES.test(value)) {
    guards.push(sql`instr(${left}, ${KELVIN})`);
  }
  if (CAPITAL_I_WITH_DOT_MATCHES.test(value)) {
    guards.push(sql`instr(${left}, ${CAPITAL_I_WITH_DOT})`);
  }
  if (guards.length === 0) {
    return like;
  }
  return sql`(CASE WHEN ${sql.join(guards, sql` OR `)} THEN ${lowered} ELSE ${like} END)`;
}

/**
 * The GLOB pattern that matches what `pattern` matches as a LIKE with `\` as
 * the escape character. GLOB has no escape character, so a literal `*`, `?`
 * or `[` goes in brackets.
 */
function likeToGlob(pattern: string): string {
  return pattern.replace(/\\?./gsu, token => {
    if (token === '%') {
      return '*';
    }
    if (token === '_') {
      return '?';
    }
    const c = token.length > 1 && token[0] === '\\' ? token.slice(1) : token;
    return c === '*' || c === '?' || c === '[' ? `[${c}]` : c;
  });
}

/** The extraction of a JSON path leaf (the path string is a bound parameter). */
function jsonExtract(ref: JsonPathReference): SQLQuery {
  return sql`json_extract(${sql.ident(ref.value.name)}, ${jsonPathExpr(
    ref.path,
  )})`;
}

/** The SQLite `json_type()` names a leaf may have for a JSON literal type. */
function jsonTypeNames(
  t: 'string' | 'number' | 'boolean',
): readonly [string, ...string[]] {
  switch (t) {
    case 'string':
      return ['text'];
    case 'number':
      return ['integer', 'real'];
    case 'boolean':
      return ['true', 'false'];
  }
}

/**
 * Compiles a comparison whose left operand is a JSON path, type-strictly, per
 * the semantics documented on {@link JsonPathReference} (shared with the
 * in-memory predicate and the Postgres compiler). Returns `undefined` where
 * the generic rendering already agrees with the predicate.
 *
 * A bare `json_extract` would not be strict: SQLite returns booleans as 1/0 (so
 * `true` = 1), orders any TEXT above any number (`'n/a' > 5`), and coerces
 * numbers for LIKE. Gating the extraction on `json_type()` makes a mismatched
 * leaf NULL, which a positive comparison excludes. Negated operators get an
 * explicit CASE because NULL would exclude there too, where a mismatch must
 * match: `json_type()` is NULL for a missing key and `'null'` for a JSON null,
 * so one `COALESCE` covers the null guard without a second extraction.
 *
 * `IN`/`NOT IN` with a `null` literal is constant-false (as in the predicate),
 * and an empty `NOT IN` matches every non-null leaf (bare `NULL NOT IN ()` is
 * TRUE).
 */
function jsonPathConditionToSQL(
  filter: SimpleCondition,
  left: JsonPathReference,
): SQLQuery | undefined {
  const {op, right} = filter;
  if (right.type !== 'literal') {
    return undefined;
  }
  if ((op === 'IN' || op === 'NOT IN') && right.value === null) {
    return sql`FALSE`;
  }
  const col = sql.ident(left.value.name);
  const path = jsonPathExpr(left.path);
  const raw = sql`json_extract(${col}, ${path})`;
  let cond = filter;
  let t = jsonLiteralType(right.value);
  if (
    isLikeOperator(op) &&
    right.value !== null &&
    !Array.isArray(right.value)
  ) {
    // The LIKE family compares text, so the leaf must be a string whatever
    // the literal's type, and the pattern is the literal's text form, as in
    // the in-memory predicate (`String(pattern)`) and the Postgres compiler.
    // Gating on the literal's type instead would let SQLite's text coercion
    // match `3 LIKE 3` on a numeric leaf that the predicate rejects.
    t = 'string';
    cond = {...filter, right: {type: 'literal', value: String(right.value)}};
  }
  if (t === undefined) {
    // Only an empty list reaches here (a null literal has no type either, but
    // the generic NULL comparison is already constant-false for it).
    return op === 'NOT IN' ? sql`${raw} IS NOT NULL` : undefined;
  }
  const types = jsonTypeNames(t);
  if (!isNegatedOperator(op)) {
    const typeList = sql.join(
      types.map(x => sql`${x}`),
      sql`, `,
    );
    return comparisonToSQL(
      cond,
      sql`(CASE WHEN json_type(${col}, ${path}) IN (${typeList}) THEN ${raw} END)`,
    );
  }
  // One WHEN per accepted type name (a number leaf is 'integer' or 'real');
  // only one branch runs per row.
  const cmp = comparisonToSQL(cond, raw);
  const whens = sql.join(
    types.map(x => sql`WHEN ${x} THEN ${cmp}`),
    sql` `,
  );
  return sql`(CASE COALESCE(json_type(${col}, ${path}), 'null') WHEN 'null' THEN 0 ${whens} ELSE 1 END)`;
}

/**
 * Builds a SQLite JSON path string (e.g. `$.a.b[0]`) from a path of object
 * keys and array indices. Object keys are emitted as JSON string literals
 * (`JSON.stringify`): SQLite parses a double-quoted path label with JSON
 * escapes, so `"` and `\` inside a key must be backslash-escaped. SQL-style
 * `""` doubling is not understood and yields NULL or a "bad JSON path" error.
 */
function jsonPathExpr(path: readonly (string | number)[]): string {
  let s = '$';
  for (const seg of path) {
    s += typeof seg === 'number' ? `[${seg}]` : `.${JSON.stringify(seg)}`;
  }
  return s;
}

function valuePositionToSQL(value: ValuePosition): SQLQuery {
  switch (value.type) {
    case 'column':
      return sql.ident(value.name);
    case 'json':
      return jsonExtract(value);
    case 'literal':
      return sql`${toSQLiteType(value.value, valueTypeOf(value.value))}`;
    case 'static':
      throw new Error(
        'Static parameters must be replaced before conversion to SQL',
      );
    default:
      unreachable(value);
  }
}

export function toSQLiteType(v: unknown, type: ValueType): unknown {
  switch (type) {
    case 'boolean':
      return v === null ? null : v ? 1 : 0;
    case 'number':
    case 'string':
    case 'null':
      return v;
    case 'json':
      return JSON.stringify(v);
  }
}

/**
 * A placeholder for a fetch's value that {@link buildSelectQueries} passes
 * through to the bindings of its SELECTs, where `toSQLiteType` would convert
 * the value itself. It lets a fetch's SQL text be built once and reused for
 * every fetch of the same shape (see `fetch-sql.ts`).
 */
export class Binding {
  readonly get: (req: FetchRequest) => unknown;
  constructor(get: (req: FetchRequest) => unknown) {
    this.get = get;
  }
}

function toSQLiteBinding(v: unknown, type: ValueType): unknown {
  return v instanceof Binding ? v : toSQLiteType(v, type);
}

function nullableAwareEquality(
  field: string,
  value: unknown,
  columnType: SchemaValue,
): SQLQuery {
  if (value === null) {
    // A NULL bound value proves the column is nullable regardless of the
    // column metadata, and `=` never matches NULL — `IS` selects the NULL
    // tie-break group a cursor anchored on a NULL value needs.
    return sql`${sql.ident(field)} IS NULL`;
  }
  // Use = instead of IS for non-nullable columns to enable better
  // index usage in SQLite.
  return columnType.optional === true
    ? sql`${sql.ident(field)} IS ${value}`
    : sql`${sql.ident(field)} = ${value}`;
}

function nullableAwareRangeComparison(
  field: string,
  value: unknown,
  operator: '>' | '<',
  columnType: SchemaValue,
  /**
   * Whether an entailed bound ANDed in front of the disjunction already
   * excludes the column's NULL group, which a second SELECT then fetches (see
   * {@link gatherStartConstraints}).
   */
  nullGroupExcluded: boolean,
): SQLQuery {
  if (value === null) {
    return operator === '>' ? sql`${sql.ident(field)} IS NOT NULL` : sql`FALSE`;
  }

  // For non-nullable columns, skip IS NULL checks to avoid breaking
  // SQLite's MULTI-INDEX OR optimization, which falls back to a full
  // table scan when any OR branch involves NULL.
  // See: https://github.com/rocicorp/mono/pull/5542
  const comparison = sql`${sql.ident(field)} ${sql.__dangerous__rawValue(
    operator,
  )} ${value}`;
  if (columnType.optional !== true) {
    return comparison;
  }

  // The bound is non-NULL here. NULLs sort before every non-NULL value, so
  // `>` already excludes them and needs no guard, while `<` must admit the
  // NULL group explicitly — a bare `col < ?` would silently drop NULL rows
  // from a backward walk. Unless the NULL group is excluded and fetched on its
  // own: the guard is dead then, and a NULL inside an OR is what costs SQLite
  // the MULTI-INDEX OR optimization in the first place.
  return operator === '>' || nullGroupExcluded
    ? comparison
    : sql`(${sql.ident(field)} IS NULL OR ${comparison})`;
}

/** The rows that a fetch's start row leaves. */
type StartConstraint = {
  /**
   * The bound on the leading column of the order, which an index can seek. It
   * follows from `position`, and there is none if the column's value is NULL.
   */
  readonly bound: Term | undefined;
  /** Whether a row is past the start row, in parentheses. */
  readonly position: SQLQuery;
  /**
   * Whether the rows past the start row include the leading column's NULL
   * group, which `position` leaves out and must then be fetched separately.
   */
  readonly excludesNullGroup: boolean;
};

function startToSQL({bound, position}: StartConstraint): SQLQuery {
  return bound ? sql`(${bound.sql} AND ${position})` : position;
}

function startTerms(
  {bound, position}: StartConstraint,
  order: Ordering,
): readonly Term[] {
  return [
    ...(bound ? [{...bound, isOfStart: true}] : []),
    {sql: position, columns: order.map(([field]) => field), isOfStart: true},
  ];
}

type SargableLeadingStartBound = {
  readonly bound: Term;
  /**
   * Whether `bound` excludes the column's NULL group, which belongs to the
   * rows the start walks over and must then be fetched separately.
   */
  readonly excludesNullGroup: boolean;
};

function sargableLeadingStartBound(
  field: string,
  value: unknown,
  operator: '>' | '<',
  columnType: SchemaValue,
): SargableLeadingStartBound | undefined {
  // A NULL bound value proves the column is nullable regardless of the
  // column metadata, and a bare range bound is not sound there: `col >= NULL`
  // is never true, so instead of being redundant it would annihilate the
  // whole start constraint.
  if (value === null) {
    return undefined;
  }

  const inclusiveOperator = operator === '>' ? '>=' : '<=';
  return {
    bound: {
      sql: sql`${sql.ident(field)} ${sql.__dangerous__rawValue(
        inclusiveOperator,
      )} ${value}`,
      columns: [field],
      compares: operator,
    },
    // For `>`, NULLs sort before the non-NULL bound, so `col >= value` remains
    // sound on a nullable column. For `<`, the rows before the bound include
    // the whole NULL group, which `col <= value` drops. SQLite cannot seek
    // `col IS NULL OR col <= value` as one index range, so the caller fetches
    // that group separately.
    excludesNullGroup: columnType.optional === true && operator === '<',
  };
}

/**
 * The ordering could be complex such as:
 * `ORDER BY a ASC, b DESC, c ASC`
 *
 * In those cases, we need to encode the constraints as various
 * `OR` clauses.
 *
 * E.g.,
 *
 * to get the row after (a = 1, b = 2, c = 3) would be:
 *
 * `WHERE a > 1 OR (a = 1 AND b < 2) OR (a = 1 AND b = 2 AND c > 3)`
 *
 * - after vs before flips the comparison operators.
 * - inclusive adds a final `OR` clause for the exact match.
 *
 * SQLite cannot seek an index with that disjunction, so a redundant, entailed
 * bound on the leading column is ANDed in front of it (e.g. `a >= 1 AND ...`).
 *
 * When the leading column is nullable and the walk heads towards lower values
 * (`<`), the rows the start walks over include the whole NULL group, which
 * that bound drops. `excludesNullGroup` is set then, and the group is left out
 * of the disjunction too — every row the returned constraint admits has
 * `a <= ?`, so it and `a IS NULL` partition those rows, and the caller fetches
 * the NULL group with a second SELECT.
 */
function gatherStartConstraints(
  start: Start,
  reverse: boolean | undefined,
  order: Ordering,
  columnTypes: Record<string, SchemaValue>,
): StartConstraint {
  const constraints: SQLQuery[] = [];
  const {row: from, basis} = start;
  let leadingBound: SargableLeadingStartBound | undefined;

  for (let i = 0; i < order.length; i++) {
    const group: SQLQuery[] = [];
    const [iField, iDirection] = order[i];
    for (let j = 0; j <= i; j++) {
      if (j === i) {
        const columnType = columnTypes[iField];
        const constraintValue = toSQLiteBinding(
          from[iField] ?? null,
          columnType.type,
        );
        const operator =
          iDirection === 'asc' ? (reverse ? '<' : '>') : reverse ? '>' : '<';
        let nullGroupExcluded = false;
        if (i === 0) {
          leadingBound = sargableLeadingStartBound(
            iField,
            constraintValue,
            operator,
            columnType,
          );
          nullGroupExcluded = leadingBound?.excludesNullGroup === true;
        }
        group.push(
          nullableAwareRangeComparison(
            iField,
            constraintValue,
            operator,
            columnType,
            nullGroupExcluded,
          ),
        );
      } else {
        const [jField] = order[j];
        const columnType = columnTypes[jField];
        const value = toSQLiteBinding(from[jField] ?? null, columnType.type);
        group.push(nullableAwareEquality(jField, value, columnType));
      }
    }
    constraints.push(sql`(${sql.join(group, sql` AND `)})`);
  }

  if (basis === 'at') {
    constraints.push(
      sql`(${sql.join(
        order.map(([field]) => {
          const columnType = columnTypes[field];
          const value = toSQLiteBinding(from[field] ?? null, columnType.type);
          return nullableAwareEquality(field, value, columnType);
        }),
        sql` AND `,
      )})`,
    );
  }

  return {
    bound: leadingBound?.bound,
    position: sql`(${sql.join(constraints, sql` OR `)})`,
    excludesNullGroup: leadingBound?.excludesNullGroup === true,
  };
}
