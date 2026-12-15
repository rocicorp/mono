import {describe, expect, test} from 'vitest';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import {makeTransactionMutate} from '../../../../zql/src/mutate/crud.ts';
import {makeCRUDExecutor} from '../crud.ts';
import {TransactionImpl} from '../custom.ts';
import {IVMSourceBranch} from '../ivm-branch.ts';
import {
  BranchMutationTransaction,
  MutationTransactionOverError,
  readRow,
  RowKeyError,
  RowKeys,
  RowMap,
  writeRow,
} from './mutation-transaction.ts';
import {
  aggregateTables,
  schema,
  testLogContext,
  zql,
} from './store-test-utils.ts';

const keys = new RowKeys(schema.tables);

function newBranch(rows: Record<string, Row[]> = {}): IVMSourceBranch {
  const branch = new IVMSourceBranch(schema.tables);
  for (const [table, tableRows] of Object.entries(rows)) {
    for (const row of tableRows) {
      writeRow(branch, table, undefined, row);
    }
  }
  return branch;
}

function newTransaction(
  branch: IVMSourceBranch,
  init: Partial<
    ConstructorParameters<typeof BranchMutationTransaction>[0]
  > = {},
) {
  return new BranchMutationTransaction({
    branch,
    keys,
    clientID: 'c1',
    mutationID: 7,
    reason: 'optimistic',
    token: 'token',
    isQueryGot: id => id === 'got',
    ...init,
  });
}

const issue1 = {id: 'i1', title: 'one', open: true, rank: 1, ownerID: null};

describe('RowKeys', () => {
  test('a single key column is its value, several are one string', () => {
    expect(keys.id('issue', issue1)).toBe('i1');
    expect(keys.id('counter', {id: 5})).toBe(5);
    expect(keys.id('member', {userID: 'u', issueID: 'i', role: 'r'})).toBe(
      '["i","u"]',
    );
    expect(
      keys.keyOf('member', {userID: 'u', issueID: 'i', role: 'r'}),
    ).toEqual({issueID: 'i', userID: 'u'});
  });

  test('the key of an aggregate row is what its table name says', () => {
    // A top-level aggregate's and a group's: `_0_key`.
    expect(
      keys.id(aggregateTables.issueCount, {['_0_key']: 0, ['_0_value']: 3}),
    ).toBe(0);
    expect(
      keys.id(aggregateTables.issuesByOpen, {
        open: true,
        ['_0_key']: 'true',
        ['_0_value']: 3,
      }),
    ).toBe('true');
    // A relationship aggregate's: every column that is not the value's.
    expect(
      keys.id(aggregateTables.commentCount, {
        ['issue_id']: 'i1',
        ['_0_value']: 3,
        ['_0_version']: '01',
      }),
    ).toBe('i1');
    expect(keys.id(aggregateTables.commentCount, {['issue_id']: 'i1'})).toBe(
      'i1',
    );
  });

  test('a key value that is not a string, a number or a boolean throws', () => {
    expect(() => keys.id('issue', {id: null})).toThrow(RowKeyError);
    expect(() => keys.id('issue', {title: 'no id'})).toThrow(
      'The value of key column id of table issue is undefined',
    );
    expect(() => keys.id('member', {issueID: 'i', userID: {a: 1}})).toThrow(
      RowKeyError,
    );
    expect(() => keys.id('nope', {id: 1})).toThrow('There is no table nope');
  });
});

test('RowMap keeps a value per row of a table', () => {
  const map = new RowMap<string>();
  map.set('a', 1, 'a1');
  map.set('a', '1', 'a-one');
  map.set('b', 1, 'b1');
  map.set('a', 1, 'a1 again');
  expect(map.size).toBe(3);
  expect(map.get('a', 1)).toBe('a1 again');
  expect(map.get('a', '1')).toBe('a-one');
  expect(map.has('b', 1)).toBe(true);
  expect(map.has('b', 2)).toBe(false);
  expect([...map.entries()]).toEqual([
    ['a', 1, 'a1 again'],
    ['a', '1', 'a-one'],
    ['b', 1, 'b1'],
  ]);
  expect([...map.values()]).toEqual(['a1 again', 'a-one', 'b1']);
});

describe('a row of a table', () => {
  test('reads the branch, and what it writes is in the branch', async () => {
    const branch = newBranch({issue: [issue1]});
    const tx = newTransaction(branch);
    const row = tx.row('issue', {id: 'i1'});
    expect(await row.has()).toBe(true);
    expect(await row.get()).toEqual(issue1);

    const closed = {...issue1, open: false};
    await row.set(closed);
    expect(await row.get()).toEqual(closed);
    expect(readRow(branch, 'issue', {id: 'i1'})).toEqual(closed);
    // Another handle of the same row sees it.
    expect(await tx.row('issue', closed).get()).toEqual(closed);

    await row.delete();
    expect(await row.has()).toBe(false);
    expect(await row.get()).toBeUndefined();
    expect(branch.getSource('issue')?.data.size).toBe(0);
    // Deleting what is not there does nothing.
    await row.delete();

    const other = tx.row('issue', {id: 'i2'});
    expect(await other.has()).toBe(false);
    await other.set({...issue1, id: 'i2'});
    expect(branch.getSource('issue')?.data.toArray()).toEqual([
      {...issue1, id: 'i2'},
    ]);
  });

  test('a compound primary key', async () => {
    const m = {issueID: 'i1', userID: 'u1', role: 'owner'};
    const branch = newBranch({
      member: [m, {issueID: 'i1', userID: 'u2', role: 'guest'}],
    });
    const tx = newTransaction(branch);
    // The columns in any order, with columns that are not of the key.
    const row = tx.row('member', {role: '?', userID: 'u1', issueID: 'i1'});
    expect(await row.get()).toEqual(m);
    await row.set({...m, role: 'admin'});
    await tx.row('member', {issueID: 'i1', userID: 'u2'}).delete();
    expect(branch.getSource('member')?.data.toArray()).toEqual([
      {...m, role: 'admin'},
    ]);
    expect([...tx.writes.values()]).toEqual([
      {table: 'member', key: {issueID: 'i1', userID: 'u1'}, before: m},
      {
        table: 'member',
        key: {issueID: 'i1', userID: 'u2'},
        before: {issueID: 'i1', userID: 'u2', role: 'guest'},
      },
    ]);
  });

  test('what a row was before the transaction is kept once, per row', async () => {
    const branch = newBranch({issue: [issue1]});
    const tx = newTransaction(branch);
    const row = tx.row('issue', {id: 'i1'});
    await row.set({...issue1, rank: 2});
    await row.set({...issue1, rank: 3});
    await row.delete();
    await row.set({...issue1, rank: 4});
    const added = tx.row('issue', {id: 'i2'});
    await added.set({...issue1, id: 'i2'});
    await added.delete();
    // Read, and deleted while not there: not written.
    await tx.row('issue', {id: 'i3'}).get();
    await tx.row('issue', {id: 'i3'}).delete();

    expect([...tx.writes.values()]).toEqual([
      {table: 'issue', key: {id: 'i1'}, before: issue1},
      {table: 'issue', key: {id: 'i2'}, before: undefined},
    ]);
  });

  test('a row cannot be set to a row with another key', async () => {
    const branch = newBranch({issue: [issue1]});
    const tx = newTransaction(branch);
    await expect(
      tx.row('issue', {id: 'i1'}).set({...issue1, id: 'i2'}),
    ).rejects.toThrow(RowKeyError);
    expect(branch.getSource('issue')?.data.toArray()).toEqual([issue1]);
    expect(tx.writes.size).toBe(0);
  });

  test('a bad key value or an unknown table throws when the row is asked for', () => {
    const tx = newTransaction(newBranch());
    expect(() => tx.row('issue', {id: null})).toThrow(RowKeyError);
    expect(() => tx.row('issue', {})).toThrow(RowKeyError);
    expect(() => tx.row('nope', {id: 'x'})).toThrow('There is no table nope');
    expect(() => tx.row(aggregateTables.issueCount, {['_0_key']: 0})).toThrow(
      RowKeyError,
    );
  });

  test('the rows the sources keep cannot be changed by who set them', async () => {
    const branch = newBranch();
    const tx = newTransaction(branch);
    const mine = {id: 'l', items: [1, 2]};
    await tx.row('list', mine).set(mine);
    expect(() => {
      mine.items.push(3);
    }).toThrow(TypeError);
    expect(readRow(branch, 'list', {id: 'l'})).toEqual({
      id: 'l',
      items: [1, 2],
    });
  });
});

describe('a row of an aggregate table', () => {
  const count = (value: number) => ({['_0_key']: 0, ['_0_value']: value});

  test('a top-level aggregate', async () => {
    const branch = newBranch({[aggregateTables.issueCount]: [count(3)]});
    const tx = newTransaction(branch);
    const row = tx.aggregateRow(aggregateTables.issueCount, {['_0_key']: 0});
    expect(await row.get()).toEqual(count(3));
    await row.set(count(4));
    expect(
      readRow(branch, aggregateTables.issueCount, {['_0_key']: 0}),
    ).toEqual(count(4));
    await row.delete();
    expect(await row.get()).toBeUndefined();
    expect([...tx.writes.values()]).toEqual([
      {
        table: aggregateTables.issueCount,
        key: {['_0_key']: 0},
        before: count(3),
      },
    ]);
  });

  test('a relationship aggregate, also when the branch has no source for it yet', async () => {
    const table = aggregateTables.commentCount;
    const branch = newBranch();
    expect(branch.getSource(table)).toBeUndefined();
    const tx = newTransaction(branch);
    const row = tx.aggregateRow(table, {['issue_id']: 'i1'});
    expect(await row.get()).toBeUndefined();
    await row.delete();
    await row.set({['issue_id']: 'i1', ['_0_value']: 1});
    expect(await row.get()).toEqual({['issue_id']: 'i1', ['_0_value']: 1});
    // The source was made as a later sync of the table makes it.
    expect(branch.getSource(table)?.tableSchema.primaryKey).toEqual([
      'issue_id',
    ]);
    await tx
      .aggregateRow(table, {['issue_id']: 'i2'})
      .set({['issue_id']: 'i2', ['_0_value']: 5});
    expect(branch.getSource(table)?.data.toArray()).toEqual([
      {['issue_id']: 'i1', ['_0_value']: 1},
      {['issue_id']: 'i2', ['_0_value']: 5},
    ]);
  });

  test('a group, which has columns beside its key', async () => {
    const table = aggregateTables.issuesByOpen;
    const group = {open: true, ['_0_key']: 'true', ['_0_value']: 2};
    const tx = newTransaction(newBranch());
    const row = tx.aggregateRow(table, {['_0_key']: 'true'});
    await row.set(group);
    expect(await tx.aggregateRow(table, {['_0_key']: 'true'}).get()).toEqual(
      group,
    );
    expect(await tx.aggregateRow(table, {['_0_key']: 'false'}).get()).toBe(
      undefined,
    );
  });

  test('two are the same row when they are of the same table and key', () => {
    const tx = newTransaction(newBranch());
    const table = aggregateTables.commentCount;
    const row = tx.aggregateRow(table, {['issue_id']: 'i1'});
    expect(row.is(tx.aggregateRow(table, {['issue_id']: 'i1'}))).toBe(true);
    expect(row.is(tx.aggregateRow(table, {['issue_id']: 'i2'}))).toBe(false);
    // A string and a number are different keys.
    const keyed = tx.aggregateRow(aggregateTables.issueCount, {['_0_key']: 0});
    expect(
      keyed.is(tx.aggregateRow(aggregateTables.issueCount, {['_0_key']: '0'})),
    ).toBe(false);
    expect(
      keyed.is(tx.aggregateRow(aggregateTables.issuesByOpen, {['_0_key']: 0})),
    ).toBe(false);
    // Not the row of another transaction.
    const other = newTransaction(newBranch());
    expect(row.is(other.aggregateRow(table, {['issue_id']: 'i1'}))).toBe(false);
  });

  test('throws for a table that is not an aggregate table, and for a bad key', () => {
    const tx = newTransaction(newBranch());
    expect(() => tx.aggregateRow('issue', {id: 'i1'})).toThrow(RowKeyError);
    expect(() =>
      tx.aggregateRow(aggregateTables.issueCount, {['_0_key']: null}),
    ).toThrow(RowKeyError);
  });
});

test('the properties of the transaction', async () => {
  const branch = newBranch();
  const tx = newTransaction(branch, {reason: 'rebase'});
  expect(tx.clientID).toBe('c1');
  expect(tx.mutationID).toBe(7);
  expect(tx.reason).toBe('rebase');
  expect(tx.token).toBe('token');
  expect(tx.ivmBranch).toBe(branch);
  expect(await tx.isQueryGot('got')).toBe(true);
  expect(await tx.isQueryGot('other')).toBe(false);
});

test('a row of a transaction that is over throws', async () => {
  const branch = newBranch({issue: [issue1]});
  const tx = newTransaction(branch);
  const row = tx.row('issue', {id: 'i1'});
  tx.end();
  await expect(row.get()).rejects.toThrow(MutationTransactionOverError);
  await expect(row.has()).rejects.toThrow(MutationTransactionOverError);
  await expect(row.set({...issue1, rank: 9})).rejects.toThrow(
    MutationTransactionOverError,
  );
  await expect(row.delete()).rejects.toThrow(MutationTransactionOverError);
  expect(branch.getSource('issue')?.data.toArray()).toEqual([issue1]);
});

describe('the mutators of today over this transaction', () => {
  // `tx.run` of a custom mutator needs nothing changed: it reads the branch
  // of the transaction, which is where the rows of the transaction write.
  test('queries of TransactionImpl read what the rows wrote', async () => {
    const branch = newBranch({issue: [issue1]});
    const tx = newTransaction(branch);
    const impl = new TransactionImpl(testLogContext().lc, tx, schema);
    expect(await impl.run(zql.issue.where('open', true))).toHaveLength(1);
    await tx.row('issue', {id: 'i1'}).set({...issue1, open: false});
    await tx.row('issue', {id: 'i2'}).set({...issue1, id: 'i2'});
    expect(
      (await impl.run(zql.issue.where('open', true))).map(i => i.id),
    ).toEqual(['i2']);
  });

  // What `crud-impl.ts` does when it is given no branch to push to is all
  // there is to do: the row of the transaction has written the branch.
  test('crud-impl without a branch to push to', async () => {
    const branch = newBranch({issue: [issue1]});
    const tx = newTransaction(branch);
    const mutate = makeTransactionMutate(
      schema,
      makeCRUDExecutor(tx, schema, undefined),
    );
    await mutate.issue.insert({id: 'i2', title: 'two', open: true, rank: 2});
    await mutate.issue.update({id: 'i1', title: 'uno'});
    await mutate.member.upsert({issueID: 'i1', userID: 'u1', role: 'owner'});
    await mutate.member.upsert({issueID: 'i1', userID: 'u1', role: 'admin'});
    await mutate.issue.delete({id: 'i2'});
    expect(branch.getSource('issue')?.data.toArray()).toEqual([
      {...issue1, title: 'uno'},
    ]);
    expect(branch.getSource('member')?.data.toArray()).toEqual([
      {issueID: 'i1', userID: 'u1', role: 'admin'},
    ]);
  });

  // And what it does today when it is given the branch of the transaction:
  // the write it pushes is one the row has made already.
  test('crud-impl with the branch of the transaction writes twice', async () => {
    const tx = newTransaction(newBranch());
    const impl = new TransactionImpl(testLogContext().lc, tx, schema);
    await expect(
      impl.mutate.issue.insert({id: 'i2', title: 'two', open: true, rank: 2}),
    ).rejects.toThrow();
  });
});

test('writeRow pushes nothing for equal rows', () => {
  const branch = newBranch({issue: [issue1]});
  const source = branch.getSource('issue');
  const pushed: unknown[] = [];
  const input = source?.connect([['id', 'asc']]);
  input?.setOutput({
    push: change => {
      pushed.push(change);
      return [];
    },
  });
  writeRow(branch, 'issue', issue1, {...issue1});
  writeRow(branch, 'issue', undefined, undefined);
  expect(pushed).toEqual([]);
  writeRow(branch, 'issue', issue1, {...issue1, rank: 2});
  expect(pushed).toHaveLength(1);
  expect(() => writeRow(branch, 'nope', undefined, {id: 1})).toThrow(
    RowKeyError,
  );
});
