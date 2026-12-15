import {unreachable} from '../../../shared/src/asserts.ts';
import {hasOwn} from '../../../shared/src/has-own.ts';
import type {ReadonlyJSONObject} from '../../../shared/src/json.ts';
import {must} from '../../../shared/src/must.ts';
import {assignProperty} from '../../../shared/src/objects.ts';
import {aggregateValue} from '../../../zero-protocol/src/ast.ts';
import type {Row, Value} from '../../../zero-protocol/src/data.ts';
import {
  type DeleteOp,
  type InsertOp,
  type UpdateOp,
  type UpsertOp,
} from '../../../zero-protocol/src/mutation.ts';
import type {TableSchema} from '../../../zero-schema/src/table-schema.ts';
import type {Schema} from '../../../zero-types/src/schema.ts';
import {
  AGGREGATE_COUNT_COLUMN,
  AGGREGATE_KEY_COLUMN,
  AGGREGATE_ROWS_COLUMN,
  AGGREGATE_SUM_COLUMN,
  AGGREGATE_VALUE_COLUMN,
} from '../../../zql/src/ivm/aggregate.ts';
import {groupKey, groupValues} from '../../../zql/src/ivm/group-by.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeEdit,
  makeSourceChangeRemove,
} from '../../../zql/src/ivm/source.ts';
import {consume} from '../../../zql/src/ivm/stream.ts';
import type {AggregateRow, MutationTransaction} from './client-store.ts';
import type {IVMSourceBranch, OptimisticAggregate} from './ivm-branch.ts';
export type {TableMutator} from '../../../zql/src/mutate/crud.ts';

function numberOr0(v: unknown): number {
  return typeof v === 'number' ? v : 0;
}

/**
 * The value a child row contributes to a sum/avg: its field, or the JSON leaf
 * at the aggregate's path (see `aggregateValue`).
 */
function contribution(agg: OptimisticAggregate, row: Row | undefined): unknown {
  return row === undefined ? undefined : aggregateValue(agg, row);
}

/** A child row's contribution as a number (null/absent ⇒ 0, SQL-style). */
function fieldNumber(agg: OptimisticAggregate, row: Row | undefined): number {
  return numberOr0(contribution(agg, row));
}

/** Whether a child row contributes a non-null number to a sum/avg. */
function contributes(agg: OptimisticAggregate, row: Row | undefined): boolean {
  return typeof contribution(agg, row) === 'number';
}

/**
 * The new aggregate row after a child change (`oldRow`→`newRow`: insert has only
 * `newRow`, delete only `oldRow`, update both), or `undefined` if unchanged.
 */
function nextAggregateRow(
  agg: OptimisticAggregate,
  curRow: Row,
  oldRowRaw: Row | undefined,
  newRowRaw: Row | undefined,
): Row | undefined {
  // A child row contributes only if it matches the aggregate's `where`
  // predicate (if any). Treating a non-matching row as absent lets all the
  // delta math below — count ±1, sum/avg ±field — naturally handle rows
  // entering or leaving the filtered set on an update (old matched / new
  // doesn't ⇒ −delta, and vice versa).
  const {predicate} = agg;
  const oldRow =
    predicate && oldRowRaw && !predicate(oldRowRaw) ? undefined : oldRowRaw;
  const newRow =
    predicate && newRowRaw && !predicate(newRowRaw) ? undefined : newRowRaw;
  const value = curRow[AGGREGATE_VALUE_COLUMN];
  switch (agg.fn) {
    case 'count': {
      const delta = (newRow ? 1 : 0) - (oldRow ? 1 : 0);
      return delta === 0
        ? undefined
        : {...curRow, [AGGREGATE_VALUE_COLUMN]: numberOr0(value) + delta};
    }
    case 'sum':
    case 'avg': {
      if (agg.field === undefined) {
        return undefined;
      }
      // The synced row carries the sum of non-null values and their count, so
      // adjust both and derive the value: SQL's sum/avg ignore nulls and are
      // null over no contributors. A group's row also carries its number of
      // rows, nulls included, except one stored before it did, which gets it
      // when the server next sends the group.
      const sumDelta = fieldNumber(agg, newRow) - fieldNumber(agg, oldRow);
      const countDelta =
        (contributes(agg, newRow) ? 1 : 0) - (contributes(agg, oldRow) ? 1 : 0);
      const hasRows = hasOwn(curRow, AGGREGATE_ROWS_COLUMN);
      const rowsDelta = hasRows ? (newRow ? 1 : 0) - (oldRow ? 1 : 0) : 0;
      if (sumDelta === 0 && countDelta === 0 && rowsDelta === 0) {
        return undefined;
      }
      const sum = numberOr0(curRow[AGGREGATE_SUM_COLUMN]) + sumDelta;
      const count = numberOr0(curRow[AGGREGATE_COUNT_COLUMN]) + countDelta;
      const result = agg.fn === 'sum' ? sum : sum / count;
      const next: Record<string, Value> = {
        ...curRow,
        [AGGREGATE_VALUE_COLUMN]: count > 0 ? result : null,
        [AGGREGATE_SUM_COLUMN]: sum,
        [AGGREGATE_COUNT_COLUMN]: count,
      };
      if (hasRows) {
        next[AGGREGATE_ROWS_COLUMN] =
          numberOr0(curRow[AGGREGATE_ROWS_COLUMN]) + rowsDelta;
      }
      return next;
    }
    // `min`/`max` are non-invertible; they update on the server poke.
    case 'min':
    case 'max':
      return undefined;
    default:
      unreachable(agg.fn);
  }
}

/**
 * The aggregate row a child row contributes to, or `undefined` when a
 * correlation value is null: such a child has no parent, so it is in no
 * aggregate. A grouped query's row is its group's, whose values can be null.
 */
function aggregateRowFor(
  tx: MutationTransaction,
  agg: OptimisticAggregate,
  child: Row,
): AggregateRow | undefined {
  if (agg.grouped) {
    return tx.aggregateRow(agg.aggTableName, {
      [AGGREGATE_KEY_COLUMN]: groupKey(groupValues(child, agg.childField)),
    });
  }
  const keyRow: Record<string, Value> = {};
  for (let i = 0; i < agg.childField.length; i++) {
    const value = child[agg.childField[i]];
    if (value === null || value === undefined) {
      return undefined;
    }
    assignProperty(keyRow, agg.keyField[i], value);
  }
  return tx.aggregateRow(agg.aggTableName, keyRow);
}

/**
 * Writes the aggregate row `aggRow` as moved by one child change, if that
 * row is on the client (its parent is in some query's result). The row is
 * also pushed to the transaction's branch, so a query the mutator runs after
 * the change reads the new value.
 *
 * A grouped query's row is the group's: a row joining a group that isn't on
 * the client adds it, and the last row leaving one removes it.
 */
async function applyAggregateDelta(
  ivmBranch: IVMSourceBranch,
  agg: OptimisticAggregate,
  aggRow: AggregateRow,
  oldRow: Row | undefined,
  newRow: Row | undefined,
): Promise<void> {
  // The branch holds the row when a view of its query reads it.
  const source = ivmBranch.getSource(agg.aggTableName);
  const cur = await aggRow.get();
  if (cur === undefined) {
    const added = agg.grouped ? newGroupRow(agg, oldRow, newRow) : undefined;
    if (added !== undefined) {
      await aggRow.set(added);
      if (source) {
        consume(source.push(makeSourceChangeAdd(added)));
      }
    }
    return;
  }
  const updated = nextAggregateRow(agg, cur, oldRow, newRow);
  if (updated === undefined) {
    return;
  }
  const inBranch = source?.data.has(cur) ?? false;
  if (agg.grouped && groupRowCount(agg, updated) === 0) {
    await aggRow.delete();
    if (inBranch) {
      consume(must(source).push(makeSourceChangeRemove(cur)));
    }
    return;
  }
  await aggRow.set(updated);
  if (inBranch) {
    consume(must(source).push(makeSourceChangeEdit(updated, cur)));
  }
}

/**
 * The number of rows of the group whose synced row is `row`, or `undefined`
 * for a sum/avg row stored before the rows carried it.
 */
function groupRowCount(agg: OptimisticAggregate, row: Row): Value {
  return row[
    agg.fn === 'count' ? AGGREGATE_VALUE_COLUMN : AGGREGATE_ROWS_COLUMN
  ];
}

/**
 * The row of a group of a grouped query that isn't on the client, when the
 * change from `oldRow` to `newRow` makes `newRow` its first row: `newRow`
 * passes the query's `where` and `oldRow` wasn't counted in the group
 * already. Otherwise `undefined`.
 */
function newGroupRow(
  agg: OptimisticAggregate,
  oldRow: Row | undefined,
  newRow: Row | undefined,
): Row | undefined {
  const counted = (row: Row | undefined): row is Row =>
    row !== undefined && (!agg.predicate || agg.predicate(row));
  if (!counted(newRow) || counted(oldRow)) {
    return undefined;
  }
  const values = groupValues(newRow, agg.childField);
  // The group with no rows, which `newRow` then joins.
  const empty: Record<string, Value> = {};
  agg.keyField.forEach((col, i) => assignProperty(empty, col, values[i]));
  empty[AGGREGATE_KEY_COLUMN] = groupKey(values);
  if (agg.fn === 'count') {
    empty[AGGREGATE_VALUE_COLUMN] = 0;
  } else {
    empty[AGGREGATE_VALUE_COLUMN] = null;
    empty[AGGREGATE_SUM_COLUMN] = 0;
    empty[AGGREGATE_COUNT_COLUMN] = 0;
    empty[AGGREGATE_ROWS_COLUMN] = 0;
  }
  return nextAggregateRow(agg, empty, undefined, newRow);
}

/**
 * Optimistically adjust any synced aggregates whose child rows live in `table`
 * when a child row is locally inserted/deleted/updated. The adjusted value is
 * written to the store (the aggregate's synthetic row, identified by the
 * child's correlation field) inside the mutator's transaction — so the view
 * updates immediately, and the rebase reconciles it against the server's
 * authoritative value when it pokes back (the pending mutation's delta is
 * replayed while pending and absorbed into the base once confirmed — no
 * double-count). An aggregate row that is not on the client is left alone,
 * except that a grouped query's row is added by the first row of its group.
 */
async function applyOptimisticAggregateDeltas(
  tx: MutationTransaction,
  ivmBranch: IVMSourceBranch | undefined,
  table: string,
  oldRow: Row | undefined,
  newRow: Row | undefined,
): Promise<void> {
  if (!ivmBranch) {
    return;
  }
  for (const agg of ivmBranch.getOptimisticAggregates(table)) {
    const oldAgg = oldRow && aggregateRowFor(tx, agg, oldRow);
    const newAgg = newRow && aggregateRowFor(tx, agg, newRow);
    if (oldAgg !== undefined && newAgg !== undefined && oldAgg.is(newAgg)) {
      await applyAggregateDelta(ivmBranch, agg, oldAgg, oldRow, newRow);
    } else {
      // The child leaves one parent's aggregate and joins another's (either
      // side may be none: an insert, a delete, or a correlation value that
      // was or becomes null).
      if (oldAgg !== undefined) {
        await applyAggregateDelta(ivmBranch, agg, oldAgg, oldRow, undefined);
      }
      if (newAgg !== undefined) {
        await applyAggregateDelta(ivmBranch, agg, newAgg, undefined, newRow);
      }
    }
  }
}

function defaultOptionalFieldsToNull(
  schema: TableSchema,
  value: ReadonlyJSONObject,
): ReadonlyJSONObject {
  let rv = value;
  for (const name in schema.columns) {
    if (rv[name] === undefined) {
      rv = {...rv, [name]: null};
    }
  }
  return rv;
}

export async function insert(
  tx: MutationTransaction,
  arg: InsertOp,
  schema: Schema,
  ivmBranch: IVMSourceBranch | undefined,
): Promise<void> {
  const row = tx.row(arg.tableName, arg.value);
  if (!(await row.has())) {
    const val = defaultOptionalFieldsToNull(
      schema.tables[arg.tableName],
      arg.value,
    );
    await row.set(val);
    if (ivmBranch) {
      consume(
        must(ivmBranch.getSource(arg.tableName)).push(makeSourceChangeAdd(val)),
      );
    }
    await applyOptimisticAggregateDeltas(
      tx,
      ivmBranch,
      arg.tableName,
      undefined,
      val,
    );
  }
}

export async function upsert(
  tx: MutationTransaction,
  arg: InsertOp | UpsertOp,
  schema: Schema,
  ivmBranch: IVMSourceBranch | undefined,
): Promise<void> {
  const row = tx.row(arg.tableName, arg.value);
  if (await row.has()) {
    await update(tx, {...arg, op: 'update'}, ivmBranch);
  } else {
    await insert(tx, {...arg, op: 'insert'}, schema, ivmBranch);
  }
}

export async function update(
  tx: MutationTransaction,
  arg: UpdateOp,
  ivmBranch: IVMSourceBranch | undefined,
): Promise<void> {
  const row = tx.row(arg.tableName, arg.value);
  const prev = await row.get();
  if (prev === undefined) {
    return;
  }
  const update = arg.value;
  const next = {...(prev as ReadonlyJSONObject)};
  for (const k in update) {
    if (update[k] !== undefined) {
      next[k] = update[k];
    }
  }
  await row.set(next);
  if (ivmBranch) {
    consume(
      must(ivmBranch.getSource(arg.tableName)).push(
        makeSourceChangeEdit(next, prev),
      ),
    );
  }
  await applyOptimisticAggregateDeltas(
    tx,
    ivmBranch,
    arg.tableName,
    prev,
    next,
  );
}

async function deleteImpl(
  tx: MutationTransaction,
  arg: DeleteOp,
  ivmBranch: IVMSourceBranch | undefined,
): Promise<void> {
  const row = tx.row(arg.tableName, arg.value);
  const prev = await row.get();
  if (prev === undefined) {
    return;
  }
  await row.delete();
  if (ivmBranch) {
    consume(
      must(ivmBranch.getSource(arg.tableName)).push(
        makeSourceChangeRemove(prev),
      ),
    );
  }
  await applyOptimisticAggregateDeltas(
    tx,
    ivmBranch,
    arg.tableName,
    prev,
    undefined,
  );
}

export {deleteImpl as delete};
