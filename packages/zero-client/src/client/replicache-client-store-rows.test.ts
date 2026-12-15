import {describe, expect, test} from 'vitest';
import type {
  InternalDiffOperation,
  NoIndexDiff,
} from '../../../replicache/src/btree/node.ts';
import {newWriteLocal} from '../../../replicache/src/db/write.ts';
import * as FormatVersion from '../../../replicache/src/format-version-enum.ts';
import type {FrozenJSONValue} from '../../../replicache/src/frozen-json.ts';
import {SYNC_HEAD_NAME} from '../../../replicache/src/sync/sync-head-name.ts';
import type {ReadonlyJSONObject} from '../../../shared/src/json.ts';
import {createSilentLogContext} from '../../../shared/src/logging-test-utils.ts';
import {must} from '../../../shared/src/must.ts';
import {schema} from '../../../zql/src/query/test/test-schemas.ts';
import type {RowChange} from './client-store.ts';
import {IVMSourceBranch} from './ivm-branch.ts';
import {AGGREGATES_KEY_PREFIX, ENTITIES_KEY_PREFIX} from './keys.ts';
import {
  forkToHead,
  initFromStore,
  readRowDiffs,
  rowChangesFromDiffs,
} from './replicache-client-store.ts';
import {createDb} from './test/create-db.ts';

// The parts of the Replicache adapter that feed the IVM sources: reading the
// rows of a commit, diffing two commits, and turning diffs of keys into
// changes to rows.

let timestamp = 42;
const lc = createSilentLogContext();

test('initFromStore', async () => {
  const branch = new IVMSourceBranch(schema.tables);
  const {dagStore, syncHash} = await createDb(
    [
      [
        `${ENTITIES_KEY_PREFIX}issue/sdf`,
        {
          id: 'sdf',
          title: 'test',
          description: 'test',
          closed: false,
          ownerId: null,
          createdAt: 1743018138477,
        },
      ],
    ],
    timestamp++,
  );
  await initFromStore(branch, syncHash, dagStore);

  expect([
    ...must(branch.getSource('issue'))
      .connect([['id', 'asc']])
      .fetch({}),
  ]).toMatchInlineSnapshot(`
    [
      {
        "relationships": {},
        "row": {
          "closed": false,
          "createdAt": 1743018138477,
          "description": "test",
          "id": "sdf",
          "ownerId": null,
          "title": "test",
        },
      },
    ]
  `);
});

describe('forkToHead', () => {
  test('handles when desiredHead is the same as expectedHead', async () => {
    const branch = new IVMSourceBranch(schema.tables);
    const {dagStore, syncHash} = await createDb(
      [
        [
          `${ENTITIES_KEY_PREFIX}issue/sdf`,
          {
            id: 'sdf',
            title: 'test',
            description: 'test',
            closed: false,
            ownerId: null,
            createdAt: 1743018138477,
          },
        ],
      ],
      timestamp++,
    );
    await initFromStore(branch, syncHash, dagStore);
    await forkToHead(branch, dagStore, syncHash);
    expect([
      ...must(branch.getSource('issue'))
        .connect([['id', 'asc']])
        .fetch({}),
    ]).toMatchInlineSnapshot(`
      [
        {
          "relationships": {},
          "row": {
            "closed": false,
            "createdAt": 1743018138477,
            "description": "test",
            "id": "sdf",
            "ownerId": null,
            "title": "test",
          },
        },
      ]
    `);
  });

  test('returns a fork that matches the desired head', async () => {
    const branch = new IVMSourceBranch(schema.tables);
    const {dagStore, syncHash} = await createDb([], timestamp++);
    await initFromStore(branch, syncHash, dagStore);

    const w = await newWriteLocal(
      syncHash,
      'mutator_name',
      JSON.stringify([]),
      null,
      await dagStore.write(),
      timestamp++,
      'client-id',
      FormatVersion.Latest,
    );
    await w.put(lc, `${ENTITIES_KEY_PREFIX}issue/sdf`, {
      id: 'sdf',
      title: 'test',
      description: 'test',
      closed: false,
      ownerId: null,
    } as unknown as FrozenJSONValue);
    const head = await w.commit(SYNC_HEAD_NAME);

    const fork = await forkToHead(branch, dagStore, head);
    expect([
      ...must(fork.getSource('issue'))
        .connect([['id', 'asc']])
        .fetch({}),
    ]).toMatchInlineSnapshot(`
      [
        {
          "relationships": {},
          "row": {
            "closed": false,
            "description": "test",
            "id": "sdf",
            "ownerId": null,
            "title": "test",
          },
        },
      ]
    `);

    // can also re-wind the fork to the original head
    const fork2 = await forkToHead(fork, dagStore, syncHash);
    expect([
      ...must(fork2.getSource('issue'))
        .connect([['id', 'asc']])
        .fetch({}),
    ]).toMatchInlineSnapshot(`
      []
    `);
  });
});

describe('readRowDiffs', () => {
  const prefixes = [AGGREGATES_KEY_PREFIX, ENTITIES_KEY_PREFIX];

  type Puts = Parameters<typeof createDb>[0];

  /** `count` keys under `prefix`. */
  function rows(prefix: string, count: number): Puts {
    const puts: [string, unknown][] = [];
    for (let i = 0; i < count; i++) {
      puts.push([`${prefix}t/${String(i).padStart(6, '0')}`, {id: i}]);
    }
    return puts as Puts;
  }

  // Keys that sort immediately around the two prefixes without being under
  // either. A read that starts or stops one entry off picks one of these up.
  const neighbours = [
    ['a', 1],
    ['a.', 1],
    ['a0', 1],
    ['d/c/h', 1],
    ['e', 1],
    ['e.', 1],
    ['e0', 1],
    ['f/x', 1],
    ['g/h', 1],
    ['m/c/1', 1],
  ] as unknown as Puts;

  test.each<[name: string, puts: Puts]>([
    ['an empty store', []],
    ['no rows under either prefix', neighbours],
    ['only table rows', rows('e/', 5)],
    ['only aggregate rows', [...rows('a/', 5), ...neighbours]],
    ['both', [...rows('e/', 5), ...rows('a/', 3), ...neighbours]],
    // Enough rows that both ranges cross leaves.
    ['both, across leaves', [...rows('e/', 900), ...rows('a/', 600)]],
  ])('%s', async (_name, puts) => {
    const {dagStore, syncHash} = await createDb(puts, timestamp++);
    const expected: InternalDiffOperation[] = puts
      .filter(([key]) => prefixes.some(p => key.startsWith(p)))
      // Aggregate rows first, then table rows, each in key order.
      .toSorted(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([key, value]) => ({
        op: 'add',
        key,
        newValue: value as unknown as FrozenJSONValue,
      }));
    expect(await readRowDiffs(dagStore, syncHash)).toEqual(expected);
  });
});

describe('rowChangesFromDiffs', () => {
  const e = ENTITIES_KEY_PREFIX;
  const a = AGGREGATES_KEY_PREFIX;

  test('no diffs are no changes', () => {
    expect(rowChangesFromDiffs([])).toEqual([]);
  });

  test('add, del and change of a table row', () => {
    const row = {id: 'i1', title: 'one'};
    const edited = {id: 'i1', title: 'uno'};
    expect(
      rowChangesFromDiffs([{op: 'add', key: `${e}issue/i1`, newValue: row}]),
    ).toEqual([{type: 'add', table: 'issue', rows: [row]}]);
    expect(
      rowChangesFromDiffs([{op: 'del', key: `${e}issue/i1`, oldValue: row}]),
    ).toEqual([{type: 'remove', table: 'issue', row}]);
    expect(
      rowChangesFromDiffs([
        {op: 'change', key: `${e}issue/i1`, oldValue: row, newValue: edited},
      ]),
    ).toEqual([{type: 'edit', table: 'issue', row: edited, oldRow: row}]);
  });

  test('the rows are the values of the diffs themselves', () => {
    const row = {id: 'i1'};
    const oldRow = {id: 'i2', title: 'a'};
    const newRow = {id: 'i2', title: 'b'};
    const changes = rowChangesFromDiffs([
      {op: 'add', key: `${e}issue/i1`, newValue: row},
      {op: 'change', key: `${e}issue/i2`, oldValue: oldRow, newValue: newRow},
      {op: 'del', key: `${e}issue/i3`, oldValue: row},
    ]);
    const [added, edited, removed] = changes;
    expect(added.type === 'add' && added.rows[0]).toBe(row);
    expect(edited.type === 'edit' && edited.row).toBe(newRow);
    expect(edited.type === 'edit' && edited.oldRow).toBe(oldRow);
    expect(removed.type === 'remove' && removed.row).toBe(row);
  });

  // The table of an aggregate row is the name in its key with the
  // `aggregate:` the key leaves out.
  test.each<
    [kind: string, keyName: string, table: string, row: ReadonlyJSONObject]
  >([
    ['top-level', 'q1', 'aggregate:q1', {_0_key: 0, _0_value: 3}],
    [
      'relationship',
      'q1:comments',
      'aggregate:q1:comments',
      {issueID: 'i1', _0_value: 2, _0_version: '01'},
    ],
    [
      'grouped',
      'q1:#group',
      'aggregate:q1:#group',
      {_0_key: '["o1"]', ownerID: 'o1', _0_value: 2, _0_sum: 4, _0_count: 2},
    ],
  ])(
    'add, del and change of a %s aggregate row',
    (_kind, keyName, table, row) => {
      const edited = {...row, _0_value: 9};
      const key = `${a}${keyName}/k`;
      expect(rowChangesFromDiffs([{op: 'add', key, newValue: row}])).toEqual([
        {type: 'add', table, rows: [row]},
      ]);
      expect(rowChangesFromDiffs([{op: 'del', key, oldValue: row}])).toEqual([
        {type: 'remove', table, row},
      ]);
      expect(
        rowChangesFromDiffs([
          {op: 'change', key, oldValue: row, newValue: edited},
        ]),
      ).toEqual([{type: 'edit', table, row: edited, oldRow: row}]);
    },
  );

  test('a run of adds of one table is one change, in key order', () => {
    expect(
      rowChangesFromDiffs([
        {op: 'add', key: `${e}issue/1`, newValue: {id: '1'}},
        {op: 'add', key: `${e}issue/2`, newValue: {id: '2'}},
        {op: 'add', key: `${e}issue/3`, newValue: {id: '3'}},
        {op: 'add', key: `${e}label/1`, newValue: {id: 'l1'}},
        {op: 'add', key: `${e}label/2`, newValue: {id: 'l2'}},
      ]),
    ).toEqual([
      {type: 'add', table: 'issue', rows: [{id: '1'}, {id: '2'}, {id: '3'}]},
      {type: 'add', table: 'label', rows: [{id: 'l1'}, {id: 'l2'}]},
    ]);
  });

  test('a table whose name another starts with has its own run', () => {
    expect(
      rowChangesFromDiffs([
        {op: 'add', key: `${a}q/1`, newValue: {id: 'q'}},
        {op: 'add', key: `${a}q:comments/1`, newValue: {id: 'qc'}},
        {op: 'add', key: `${e}issue/1`, newValue: {id: '1'}},
        {op: 'add', key: `${e}issueLabel/1`, newValue: {id: 'il1'}},
      ]).map(c => [c.table, c.type === 'add' && c.rows.length]),
    ).toEqual([
      ['aggregate:q', 1],
      ['aggregate:q:comments', 1],
      ['issue', 1],
      ['issueLabel', 1],
    ]);
  });

  test('a del or a change ends a run of adds, and the adds after it start another', () => {
    expect(
      rowChangesFromDiffs([
        {op: 'add', key: `${e}issue/1`, newValue: {id: '1'}},
        {op: 'add', key: `${e}issue/2`, newValue: {id: '2'}},
        {op: 'del', key: `${e}issue/3`, oldValue: {id: '3'}},
        {op: 'add', key: `${e}issue/4`, newValue: {id: '4'}},
        {
          op: 'change',
          key: `${e}issue/5`,
          oldValue: {id: '5', title: 'a'},
          newValue: {id: '5', title: 'b'},
        },
        {op: 'add', key: `${e}issue/6`, newValue: {id: '6'}},
        {op: 'add', key: `${e}issue/7`, newValue: {id: '7'}},
      ]),
    ).toEqual([
      {type: 'add', table: 'issue', rows: [{id: '1'}, {id: '2'}]},
      {type: 'remove', table: 'issue', row: {id: '3'}},
      {type: 'add', table: 'issue', rows: [{id: '4'}]},
      {
        type: 'edit',
        table: 'issue',
        row: {id: '5', title: 'b'},
        oldRow: {id: '5', title: 'a'},
      },
      {type: 'add', table: 'issue', rows: [{id: '6'}, {id: '7'}]},
    ]);
  });

  test('aggregate rows come before table rows, and keys under neither prefix are left out', () => {
    // In key order, as Replicache reports diffs. The keys that are not rows
    // sort before, between and after the two prefixes.
    const diffs: NoIndexDiff = [
      {op: 'add', key: 'a', newValue: 1},
      {op: 'add', key: 'a.', newValue: 1},
      {op: 'add', key: `${a}q/0`, newValue: {_0_key: 0, _0_value: 1}},
      {
        op: 'del',
        key: `${a}q:comments/i1`,
        oldValue: {issueID: 'i1', _0_value: 2},
      },
      {op: 'add', key: 'a0', newValue: 1},
      {op: 'add', key: 'd/c1/h1', newValue: null},
      {op: 'del', key: 'd/c1/h2', oldValue: null},
      {op: 'add', key: 'e', newValue: 1},
      {op: 'add', key: 'e.', newValue: 1},
      {op: 'add', key: `${e}issue/i1`, newValue: {id: 'i1'}},
      {
        op: 'change',
        key: `${e}label/l1`,
        oldValue: {id: 'l1', name: 'a'},
        newValue: {id: 'l1', name: 'b'},
      },
      {op: 'add', key: 'e0', newValue: 1},
      {op: 'add', key: 'g/h1', newValue: null},
      {op: 'change', key: 'g/h2', oldValue: null, newValue: null},
      {op: 'add', key: 'm/c1/1', newValue: {}},
    ];
    const expected: RowChange[] = [
      {type: 'add', table: 'aggregate:q', rows: [{_0_key: 0, _0_value: 1}]},
      {
        type: 'remove',
        table: 'aggregate:q:comments',
        row: {issueID: 'i1', _0_value: 2},
      },
      {type: 'add', table: 'issue', rows: [{id: 'i1'}]},
      {
        type: 'edit',
        table: 'label',
        row: {id: 'l1', name: 'b'},
        oldRow: {id: 'l1', name: 'a'},
      },
    ];
    expect(rowChangesFromDiffs(diffs)).toEqual(expected);
  });

  test('diffs with no row among them are no changes', () => {
    expect(
      rowChangesFromDiffs([
        {op: 'add', key: 'd/c1/h1', newValue: null},
        {op: 'add', key: 'g/h1', newValue: null},
        {op: 'del', key: 'm/c1/1', oldValue: {}},
      ]),
    ).toEqual([]);
  });

  test('the rows that are read from a store are one add per table, aggregates first', async () => {
    const {dagStore, syncHash} = await createDb(
      [
        [`${e}label/l2`, {id: 'l2', name: 'two'}],
        [`${e}label/l1`, {id: 'l1', name: 'one'}],
        [`${e}issueLabel/x`, {issueId: 'i1', labelId: 'l1'}],
        [`${a}q/0`, {id: 'a', name: 'aggregate'}],
        ['g/h1', {id: 'g', name: 'not a row'}],
      ],
      timestamp++,
    );
    expect(rowChangesFromDiffs(await readRowDiffs(dagStore, syncHash))).toEqual(
      [
        {
          type: 'add',
          table: 'aggregate:q',
          rows: [{id: 'a', name: 'aggregate'}],
        },
        {
          type: 'add',
          table: 'issueLabel',
          rows: [{issueId: 'i1', labelId: 'l1'}],
        },
        {
          type: 'add',
          table: 'label',
          rows: [
            {id: 'l1', name: 'one'},
            {id: 'l2', name: 'two'},
          ],
        },
      ],
    );
  });
});
