import {createEffect} from 'solid-js';
import {createStore} from 'solid-js/store';
import {expect, test, vi} from 'vitest';
import {testLogConfig} from '../../otel/src/test-log-config.ts';
import {createSilentLogContext} from '../../shared/src/logging-test-utils.ts';
import {resolver} from '../../shared/src/resolver.ts';
import {stringCompare} from '../../shared/src/string-compare.ts';
import {
  AGGREGATE_KEY_COLUMN,
  AGGREGATE_VALUE_COLUMN,
} from '../../zql/src/ivm/aggregate.ts';
import {
  makeAddChange,
  makeChildChange,
  makeEditChange,
  makeRemoveChange,
} from '../../zql/src/ivm/change.ts';
import {Join} from '../../zql/src/ivm/join.ts';
import {MemorySource} from '../../zql/src/ivm/memory-source.ts';
import {MemoryStorage} from '../../zql/src/ivm/memory-storage.ts';
import type {Input} from '../../zql/src/ivm/operator.ts';
import type {SourceSchema} from '../../zql/src/ivm/schema.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeEdit,
  makeSourceChangeRemove,
} from '../../zql/src/ivm/source.ts';
import {consume} from '../../zql/src/ivm/stream.ts';
import {Take} from '../../zql/src/ivm/take.ts';
import {createSource} from '../../zql/src/ivm/test/source-factory.ts';
import {idSymbol, refCountSymbol, unreachable} from './bindings.ts';
import {SolidView, createSolidViewFactory, type State} from './solid-view.ts';
import {createViewStore} from './view-store.ts';
import type {EntryList} from './zero.ts';
import {
  createSchema,
  number,
  string,
  table,
  type Change,
  type Query,
} from './zero.ts';

const lc = createSilentLogContext();

test('basics', () => {
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'a'})));
  consume(ms.push(makeSourceChangeAdd({a: 2, b: 'b'})));

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };
  const format = {singular: false, relationships: {}};
  const onDestroy = () => {};
  const queryComplete = true;
  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  new SolidView(
    ms.connect([
      ['b', 'asc'],
      ['a', 'asc'],
    ]),
    onTransactionCommit,
    format,
    onDestroy,
    queryComplete,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0 = [
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
  ];
  expect(data()).toEqual(data0);

  expect(state[1]).toEqual({type: 'complete'});

  consume(ms.push(makeSourceChangeAdd({a: 3, b: 'c'})));
  expect(data()).toEqual(data0);
  commit();

  const data1 = [
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
    {a: 3, b: 'c', [refCountSymbol]: 1, [idSymbol]: '3'},
  ];
  expect(data()).toEqual(data1);

  consume(ms.push(makeSourceChangeRemove({a: 2, b: 'b'})));
  consume(ms.push(makeSourceChangeRemove({a: 1, b: 'a'})));

  expect(data()).toEqual(data1);
  commit();

  const data2 = [{a: 3, b: 'c', [refCountSymbol]: 1, [idSymbol]: '3'}];
  expect(data()).toEqual(data2);

  consume(ms.push(makeSourceChangeRemove({a: 3, b: 'c'})));

  expect(data()).toEqual(data2);
  commit();

  expect(data()).toEqual([]);
});

test('single-format', () => {
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'a'})));

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  new SolidView(
    ms.connect([
      ['b', 'asc'],
      ['a', 'asc'],
    ]),
    onTransactionCommit,
    {singular: true, relationships: {}},
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0 = {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'};
  expect(data()).toEqual(data0);

  // trying to add another element should be an error
  // pipeline should have been configured with a limit of one
  expect(() => {
    consume(ms.push(makeSourceChangeAdd({a: 2, b: 'b'})));
    commit();
  }).toThrow(
    "Singular relationship '' should not have multiple rows. You may need to declare this relationship with the `many` helper instead of the `one` helper in your schema.",
  );

  // Adding the same element is not an error in the ArrayView but it is an error
  // in the Source. This case is tested in view-apply-change.ts.

  consume(ms.push(makeSourceChangeRemove({a: 1, b: 'a'})));
  expect(data()).toEqual(data0);
  commit();

  expect(data()).toEqual(undefined);
});

test('hydrate-empty', () => {
  const ms = createSource(
    lc,
    testLogConfig,
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );

  const format = {singular: false, relationships: {}};
  const onDestroy = () => {};
  const queryComplete = true;

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  new SolidView(
    ms.connect([
      ['b', 'asc'],
      ['a', 'asc'],
    ]),
    () => {},
    format,
    onDestroy,
    queryComplete,
    () => {},
    createViewStore(setState),
    () => {},
  );

  expect(data()).toEqual([]);
});

test.each([
  ['count', 0],
  ['sum', null],
  ['avg', null],
  ['min', null],
  ['max', null],
] as const)(
  'a top-level %s reads its empty value until its row arrives',
  (fn, empty) => {
    const ms = createSource(
      lc,
      testLogConfig,
      'table',
      {
        [AGGREGATE_KEY_COLUMN]: {type: 'number'},
        [AGGREGATE_VALUE_COLUMN]: {type: 'number', optional: true},
      },
      [AGGREGATE_KEY_COLUMN],
    );
    let commit: () => void = () => {};
    const [state, setState] = createStore<State>([
      {
        '': undefined,
      },
      {type: 'unknown'},
    ]);
    const data = () => state[0][''];

    new SolidView(
      ms.connect([[AGGREGATE_KEY_COLUMN, 'asc']]),
      cb => {
        commit = cb;
      },
      {singular: true, relationships: {}, aggregate: {fn}},
      () => {},
      true,
      () => {},
      createViewStore(setState),
      () => {},
    );
    expect(data()).toBe(empty);

    const row = {[AGGREGATE_KEY_COLUMN]: 0, [AGGREGATE_VALUE_COLUMN]: 3};
    consume(ms.push(makeSourceChangeAdd(row)));
    commit();
    expect(data()).toBe(3);

    consume(ms.push(makeSourceChangeRemove(row)));
    commit();
    expect(data()).toBe(empty);
  },
);

test('tree', () => {
  const ms = createSource(
    lc,
    testLogConfig,
    'table',
    {id: {type: 'number'}, name: {type: 'string'}, childID: {type: 'number'}},
    ['id'],
  );
  consume(ms.push(makeSourceChangeAdd({id: 1, name: 'foo', childID: 2})));
  consume(ms.push(makeSourceChangeAdd({id: 2, name: 'foobar', childID: null})));
  consume(ms.push(makeSourceChangeAdd({id: 3, name: 'mon', childID: 4})));
  consume(ms.push(makeSourceChangeAdd({id: 4, name: 'monkey', childID: null})));

  const join = new Join({
    parent: ms.connect([
      ['name', 'asc'],
      ['id', 'asc'],
    ]),
    child: ms.connect([
      ['name', 'desc'],
      ['id', 'desc'],
    ]),
    parentKey: ['childID'],
    childKey: ['id'],
    relationshipName: 'children',
    hidden: false,
    system: 'client',
  });

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  new SolidView(
    join,
    onTransactionCommit,
    {
      singular: false,
      relationships: {children: {singular: false, relationships: {}}},
    },
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0 = [
    {
      id: 1,
      name: 'foo',
      childID: 2,
      children: [
        {
          id: 2,
          name: 'foobar',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      name: 'foobar',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    {
      id: 3,
      name: 'mon',
      childID: 4,
      children: [
        {
          id: 4,
          name: 'monkey',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '4',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
    {
      id: 4,
      name: 'monkey',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '4',
    },
  ];
  expect(data()).toEqual(data0);

  // add parent with child
  consume(ms.push(makeSourceChangeAdd({id: 5, name: 'chocolate', childID: 2})));
  expect(data()).toEqual(data0);
  commit();
  const data1 = [
    {
      id: 5,
      name: 'chocolate',
      childID: 2,
      children: [
        {
          id: 2,
          name: 'foobar',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '5',
    },
    {
      id: 1,
      name: 'foo',
      childID: 2,
      children: [
        {
          id: 2,
          name: 'foobar',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      name: 'foobar',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    {
      id: 3,
      name: 'mon',
      childID: 4,
      children: [
        {
          id: 4,
          name: 'monkey',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '4',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
    {
      id: 4,
      name: 'monkey',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '4',
    },
  ];
  expect(data()).toEqual(data1);

  // remove parent with child
  consume(
    ms.push(makeSourceChangeRemove({id: 5, name: 'chocolate', childID: 2})),
  );
  expect(data()).toEqual(data1);
  commit();
  const data2 = [
    {
      id: 1,
      name: 'foo',
      childID: 2,
      children: [
        {
          id: 2,
          name: 'foobar',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      name: 'foobar',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    {
      id: 3,
      name: 'mon',
      childID: 4,
      children: [
        {
          id: 4,
          name: 'monkey',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '4',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
    {
      id: 4,
      name: 'monkey',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '4',
    },
  ];
  expect(data()).toEqual(data2);

  // remove just child
  consume(
    ms.push(
      makeSourceChangeRemove({
        id: 2,
        name: 'foobar',
        childID: null,
      }),
    ),
  );
  expect(data()).toEqual(data2);
  commit();
  const data3 = [
    {
      id: 1,
      name: 'foo',
      childID: 2,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 3,
      name: 'mon',
      childID: 4,
      children: [
        {
          id: 4,
          name: 'monkey',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '4',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
    {
      id: 4,
      name: 'monkey',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '4',
    },
  ];
  expect(data()).toEqual(data3);

  // add child
  consume(
    ms.push(
      makeSourceChangeAdd({
        id: 2,
        name: 'foobaz',
        childID: null,
      }),
    ),
  );
  expect(data()).toEqual(data3);
  commit();
  expect(data()).toEqual([
    {
      id: 1,
      name: 'foo',
      childID: 2,
      children: [
        {
          id: 2,
          name: 'foobaz',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      name: 'foobaz',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    {
      id: 3,
      name: 'mon',
      childID: 4,
      children: [
        {
          id: 4,
          name: 'monkey',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '4',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
    {
      id: 4,
      name: 'monkey',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '4',
    },
  ]);
});

test('tree-single', () => {
  const ms = createSource(
    lc,
    testLogConfig,
    'table',
    {id: {type: 'number'}, name: {type: 'string'}, childID: {type: 'number'}},
    ['id'],
  );
  consume(ms.push(makeSourceChangeAdd({id: 1, name: 'foo', childID: 2})));
  consume(ms.push(makeSourceChangeAdd({id: 2, name: 'foobar', childID: null})));

  const take = new Take(
    ms.connect([
      ['name', 'asc'],
      ['id', 'asc'],
    ]),
    new MemoryStorage(),
    1,
  );

  const join = new Join({
    parent: take,
    child: ms.connect([
      ['name', 'desc'],
      ['id', 'desc'],
    ]),
    parentKey: ['childID'],
    childKey: ['id'],
    relationshipName: 'child',
    hidden: false,
    system: 'client',
  });

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  new SolidView(
    join,
    onTransactionCommit,
    {
      singular: true,
      relationships: {child: {singular: true, relationships: {}}},
    },
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0 = {
    id: 1,
    name: 'foo',
    childID: 2,
    child: {
      id: 2,
      name: 'foobar',
      childID: null,
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    [refCountSymbol]: 1,
    [idSymbol]: '1',
  };
  expect(data()).toEqual(data0);

  // remove the child
  consume(
    ms.push(makeSourceChangeRemove({id: 2, name: 'foobar', childID: null})),
  );

  expect(data()).toEqual(data0);
  commit();

  const data1 = {
    id: 1,
    name: 'foo',
    childID: 2,
    child: undefined,
    [refCountSymbol]: 1,
    [idSymbol]: '1',
  };
  expect(data()).toEqual(data1);

  // remove the parent
  consume(ms.push(makeSourceChangeRemove({id: 1, name: 'foo', childID: 2})));

  expect(data()).toEqual(data1);
  commit();
  expect(data()).toEqual(undefined);
});

test('collapse', () => {
  const schema: SourceSchema = {
    tableName: 'issue',
    primaryKey: ['id'],
    system: 'client',
    columns: {
      id: {type: 'number'},
      name: {type: 'string'},
    },
    sort: [['id', 'asc']],
    isHidden: false,
    compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
    relationships: {
      labels: {
        tableName: 'issueLabel',
        primaryKey: ['id'],
        sort: [['id', 'asc']],
        system: 'client',
        columns: {
          id: {type: 'number'},
          issueId: {type: 'number'},
          labelId: {type: 'number'},
          extra: {type: 'string'},
        },
        isHidden: true,
        compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
        relationships: {
          labels: {
            tableName: 'label',
            primaryKey: ['id'],
            columns: {
              id: {type: 'number'},
              name: {type: 'string'},
            },
            isHidden: false,
            sort: [['id', 'asc']],
            system: 'client',
            compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
            relationships: {},
          },
        },
      },
    },
  };

  const input: Input = {
    fetch() {
      return [];
    },
    destroy() {},
    getSchema() {
      return schema;
    },
    setOutput() {},
  };

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  const view = new SolidView(
    input,
    onTransactionCommit,
    {
      singular: false,
      relationships: {labels: {singular: false, relationships: {}}},
    },
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0: unknown[] = [];
  expect(data()).toEqual(data0);

  const changeSansType = {
    node: {
      row: {
        id: 1,
        name: 'issue',
      },
      relationships: {
        labels: () => [
          {
            row: {
              id: 1,
              issueId: 1,
              labelId: 1,
              extra: 'a',
            },
            relationships: {
              labels: () => [
                {
                  row: {
                    id: 1,
                    name: 'label',
                  },
                  relationships: {},
                },
              ],
            },
          },
        ],
      },
    },
  } as const;

  consume(view.push(makeAddChange(changeSansType.node)));
  expect(data()).toEqual(data0);
  commit();

  const data1 = [
    {
      id: 1,
      labels: [
        {
          id: 1,
          name: 'label',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
      ],
      name: 'issue',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
  ];
  expect(data()).toEqual(data1);

  consume(view.push(makeRemoveChange(changeSansType.node)));
  expect(data()).toEqual(data1);
  commit();

  const data2: unknown[] = [];
  expect(data()).toEqual(data2);

  consume(view.push(makeAddChange(changeSansType.node)));
  // no commit

  expect(data()).toEqual(data2);

  consume(
    view.push(
      makeChildChange(
        {
          row: {
            id: 1,
            name: 'issue',
          },
          relationships: {
            labels: () => [
              {
                row: {
                  id: 1,
                  issueId: 1,
                  labelId: 1,
                  extra: 'a',
                },
                relationships: {
                  labels: () => [
                    {
                      row: {
                        id: 1,
                        name: 'label',
                      },
                      relationships: {},
                    },
                  ],
                },
              },
              {
                row: {
                  id: 2,
                  issueId: 1,
                  labelId: 2,
                  extra: 'b',
                },
                relationships: {
                  labels: () => [
                    {
                      row: {
                        id: 2,
                        name: 'label2',
                      },
                      relationships: {},
                    },
                  ],
                },
              },
            ],
          },
        },
        {
          relationshipName: 'labels',
          change: makeAddChange({
            row: {
              id: 2,
              issueId: 1,
              labelId: 2,
              extra: 'b',
            },
            relationships: {
              labels: () => [
                {
                  row: {
                    id: 2,
                    name: 'label2',
                  },
                  relationships: {},
                },
              ],
            },
          }),
        },
      ),
    ),
  );

  expect(data()).toEqual(data2);
  commit();

  const data3 = [
    {
      id: 1,
      labels: [
        {
          id: 1,
          name: 'label',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
        {
          id: 2,
          name: 'label2',
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      name: 'issue',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
  ];
  expect(data()).toEqual(data3);

  // edit the hidden row
  consume(
    view.push(
      makeChildChange(
        {
          row: {
            id: 1,
            name: 'issue',
          },
          relationships: {
            labels: () => [
              {
                row: {
                  id: 1,
                  issueId: 1,
                  labelId: 1,
                  extra: 'a',
                },
                relationships: {
                  labels: () => [
                    {
                      row: {
                        id: 1,
                        name: 'label',
                      },
                      relationships: {},
                    },
                  ],
                },
              },
              {
                row: {
                  id: 2,
                  issueId: 1,
                  labelId: 2,
                  extra: 'b2',
                },
                relationships: {
                  labels: () => [
                    {
                      row: {
                        id: 2,
                        name: 'label2',
                      },
                      relationships: {},
                    },
                  ],
                },
              },
            ],
          },
        },
        {
          relationshipName: 'labels',
          change: makeEditChange(
            {
              row: {
                id: 2,
                issueId: 1,
                labelId: 2,
                extra: 'b2',
              },
              relationships: {
                labels: () => [
                  {
                    row: {
                      id: 2,
                      name: 'label2',
                    },
                    relationships: {},
                  },
                ],
              },
            },
            {
              row: {
                id: 2,
                issueId: 1,
                labelId: 2,
                extra: 'b',
              },
              relationships: {
                labels: () => [
                  {
                    row: {
                      id: 2,
                      name: 'label2',
                    },
                    relationships: {},
                  },
                ],
              },
            },
          ),
        },
      ),
    ),
  );
  expect(data()).toEqual(data3);
  commit();

  const state4 = [
    {
      id: 1,
      labels: [
        {
          id: 1,
          name: 'label',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
        {
          id: 2,
          name: 'label2',
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      name: 'issue',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
  ];
  expect(data()).toEqual(state4);

  // edit the leaf
  consume(
    view.push(
      makeChildChange(
        {
          row: {
            id: 1,
            name: 'issue',
          },
          relationships: {
            labels: () => [
              {
                row: {
                  id: 1,
                  issueId: 1,
                  labelId: 1,
                  extra: 'a',
                },
                relationships: {
                  labels: () => [
                    {
                      row: {
                        id: 1,
                        name: 'label',
                      },
                      relationships: {},
                    },
                  ],
                },
              },
              {
                row: {
                  id: 2,
                  issueId: 1,
                  labelId: 2,
                  extra: 'b2',
                },
                relationships: {
                  labels: () => [
                    {
                      row: {
                        id: 2,
                        name: 'label2x',
                      },
                      relationships: {},
                    },
                  ],
                },
              },
            ],
          },
        },
        {
          relationshipName: 'labels',
          change: makeChildChange(
            {
              row: {
                id: 2,
                issueId: 1,
                labelId: 2,
                extra: 'b2',
              },
              relationships: {
                labels: () => [
                  {
                    row: {
                      id: 2,
                      name: 'label2x',
                    },
                    relationships: {},
                  },
                ],
              },
            },
            {
              relationshipName: 'labels',
              change: makeEditChange(
                {
                  row: {
                    id: 2,
                    name: 'label2x',
                  },
                  relationships: {},
                },
                {
                  row: {
                    id: 2,
                    name: 'label2',
                  },
                  relationships: {},
                },
              ),
            },
          ),
        },
      ),
    ),
  );
  expect(data()).toEqual(state4);
  commit();

  expect(data()).toEqual([
    {
      id: 1,
      labels: [
        {
          id: 1,
          name: 'label',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
        {
          id: 2,
          name: 'label2x',
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      name: 'issue',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
  ]);
});

test('collapse-single', () => {
  const schema: SourceSchema = {
    tableName: 'issue',
    primaryKey: ['id'],
    system: 'client',
    columns: {
      id: {type: 'number'},
      name: {type: 'string'},
    },
    sort: [['id', 'asc']],
    isHidden: false,
    compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
    relationships: {
      labels: {
        tableName: 'issueLabel',
        primaryKey: ['id'],
        sort: [['id', 'asc']],
        system: 'client',
        columns: {
          id: {type: 'number'},
          issueId: {type: 'number'},
          labelId: {type: 'number'},
        },
        isHidden: true,
        compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
        relationships: {
          labels: {
            tableName: 'label',
            primaryKey: ['id'],
            system: 'client',
            columns: {
              id: {type: 'number'},
              name: {type: 'string'},
            },
            isHidden: false,
            sort: [['id', 'asc']],
            compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
            relationships: {},
          },
        },
      },
    },
  };

  const input = {
    cleanup() {
      return [];
    },
    fetch() {
      return [];
    },
    destroy() {},
    getSchema() {
      return schema;
    },
    setOutput() {},
    push(change: Change) {
      consume(view.push(change));
    },
  };

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  const view = new SolidView(
    input,
    onTransactionCommit,
    {
      singular: false,
      relationships: {labels: {singular: true, relationships: {}}},
    },
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0: unknown[] = [];
  expect(data()).toEqual(data0);

  const changeSansType = {
    node: {
      row: {
        id: 1,
        name: 'issue',
      },
      relationships: {
        labels: () => [
          {
            row: {
              id: 1,
              issueId: 1,
              labelId: 1,
            },
            relationships: {
              labels: () => [
                {
                  row: {
                    id: 1,
                    name: 'label',
                  },
                  relationships: {},
                },
              ],
            },
          },
        ],
      },
    },
  } as const;
  consume(view.push(makeAddChange(changeSansType.node)));

  expect(data()).toEqual(data0);
  commit();

  expect(data()).toEqual([
    {
      id: 1,
      labels: {
        id: 1,
        name: 'label',
        [refCountSymbol]: 1,
        [idSymbol]: '1',
      },
      name: 'issue',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
  ]);
});

test('basic with edit pushes', () => {
  const ms = createSource(
    lc,
    testLogConfig,
    'table',
    {id: {type: 'number'}, b: {type: 'string'}},
    ['id'],
  );
  consume(ms.push(makeSourceChangeAdd({id: 1, b: 'a'})));
  consume(ms.push(makeSourceChangeAdd({id: 2, b: 'b'})));

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  new SolidView(
    ms.connect([['id', 'asc']]),
    onTransactionCommit,
    {singular: false, relationships: {}},
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0 = [
    {id: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {id: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
  ];
  expect(data()).toEqual(data0);

  consume(ms.push(makeSourceChangeEdit({id: 2, b: 'b2'}, {id: 2, b: 'b'})));

  expect(data()).toEqual(data0);
  commit();

  const data1 = [
    {id: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {id: 2, b: 'b2', [refCountSymbol]: 1, [idSymbol]: '2'},
  ];
  expect(data()).toEqual(data1);

  consume(ms.push(makeSourceChangeEdit({id: 3, b: 'b3'}, {id: 2, b: 'b2'})));

  expect(data()).toEqual(data1);
  commit();
  expect(data()).toEqual([
    {id: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {id: 3, b: 'b3', [refCountSymbol]: 1, [idSymbol]: '3'},
  ]);
});

test('edit trigger reactivity at the column level', () => {
  const ms = createSource(
    lc,
    testLogConfig,
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'a'})));
  consume(ms.push(makeSourceChangeAdd({a: 2, b: 'b'})));

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''] as EntryList;

  const row0Log: unknown[] = [];
  const row1Log: unknown[] = [];
  const row0ALog: unknown[] = [];
  const row0BLog: unknown[] = [];
  const row1ALog: unknown[] = [];
  const row1BLog: unknown[] = [];

  function clearLog() {
    row0Log.length = 0;
    row1Log.length = 0;
    row0ALog.length = 0;
    row0BLog.length = 0;
    row1ALog.length = 0;
    row1BLog.length = 0;
  }

  new SolidView(
    ms.connect([['a', 'asc']]),
    onTransactionCommit,
    {singular: false, relationships: {}},
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  createEffect(() => {
    row0Log.push(data()[0]);
  });
  createEffect(() => {
    row1Log.push(data()[1]);
  });
  createEffect(() => {
    row0ALog.push(data()[0]?.a);
  });
  createEffect(() => {
    row0BLog.push(data()[0]?.b);
  });
  createEffect(() => {
    row1ALog.push(data()[1]?.a);
  });
  createEffect(() => {
    row1BLog.push(data()[1]?.b);
  });

  const data0 = [
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
  ];
  expect(data()).toEqual(data0);
  expect(row0Log).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);
  expect(row1Log).toEqual([
    {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
  ]);
  expect(row0ALog).toEqual([1]);
  expect(row0BLog).toEqual(['a']);
  expect(row1ALog).toEqual([2]);
  expect(row1BLog).toEqual(['b']);

  clearLog();

  consume(ms.push(makeSourceChangeEdit({a: 2, b: 'b2'}, {a: 2, b: 'b'})));

  expect(data()).toEqual(data0);
  commit();

  const data1 = [
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {a: 2, b: 'b2', [refCountSymbol]: 1, [idSymbol]: '2'},
  ];
  expect(data()).toEqual(data1);
  expect(row0Log).toEqual([]);
  expect(row1Log).toEqual([]);
  expect(row0ALog).toEqual([]);
  expect(row0BLog).toEqual([]);
  expect(row1ALog).toEqual([]);
  expect(row1BLog).toEqual(['b2']);

  clearLog();

  consume(ms.push(makeSourceChangeEdit({a: 3, b: 'b3'}, {a: 2, b: 'b2'})));

  expect(data()).toEqual(data1);
  commit();
  const data2 = [
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {a: 3, b: 'b3', [refCountSymbol]: 1, [idSymbol]: '3'},
  ];
  expect(data()).toEqual(data2);
  expect(row0Log).toEqual([]);
  // PK change (a: 2→3) means idSymbol changes ('2'→'3').
  // reconcile treats different keys as remove+add (correct: different PK = different entity).
  // row1Log sees the "new" row because the old row object was replaced.
  expect(row1Log).toEqual([
    {a: 3, b: 'b3', [refCountSymbol]: 1, [idSymbol]: '3'},
  ]);
  expect(row0ALog).toEqual([]);
  expect(row0BLog).toEqual([]);
  expect(row1ALog).toEqual([3]);
  expect(row1BLog).toEqual(['b3']);

  clearLog();

  consume(ms.push(makeSourceChangeEdit({a: 0, b: 'b3'}, {a: 3, b: 'b3'})));

  expect(data()).toEqual(data2);
  commit();
  const data3 = [
    {a: 0, b: 'b3', [refCountSymbol]: 1, [idSymbol]: '0'},
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ];
  expect(data()).toEqual(data3);
  expect(row0Log).toEqual([
    {a: 0, b: 'b3', [refCountSymbol]: 1, [idSymbol]: '0'},
  ]);
  expect(row1Log).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);
  expect(row0ALog).toEqual([0]);
  expect(row0BLog).toEqual(['b3']);
  expect(row1ALog).toEqual([1]);
  expect(row1BLog).toEqual(['a']);
});

test('tree edit', () => {
  const ms = createSource(
    lc,
    testLogConfig,
    'table',
    {
      id: {type: 'number'},
      name: {type: 'string'},
      data: {type: 'string'},
      childID: {type: 'number'},
    },
    ['id'],
  );
  for (const row of [
    {id: 1, name: 'foo', data: 'a', childID: 2},
    {id: 2, name: 'foobar', data: 'b', childID: null},
    {id: 3, name: 'mon', data: 'c', childID: 4},
    {id: 4, name: 'monkey', data: 'd', childID: null},
  ] as const) {
    consume(ms.push(makeSourceChangeAdd(row)));
  }

  const join = new Join({
    parent: ms.connect([
      ['name', 'asc'],
      ['id', 'asc'],
    ]),
    child: ms.connect([
      ['name', 'desc'],
      ['id', 'desc'],
    ]),
    parentKey: ['childID'],
    childKey: ['id'],
    relationshipName: 'children',
    hidden: false,
    system: 'client',
  });

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  new SolidView(
    join,
    onTransactionCommit,
    {
      singular: false,
      relationships: {children: {singular: false, relationships: {}}},
    },
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0 = [
    {
      id: 1,
      name: 'foo',
      data: 'a',
      childID: 2,
      children: [
        {
          id: 2,
          name: 'foobar',
          data: 'b',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      name: 'foobar',
      data: 'b',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    {
      id: 3,
      name: 'mon',
      data: 'c',
      childID: 4,
      children: [
        {
          id: 4,
          name: 'monkey',
          data: 'd',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '4',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
    {
      id: 4,
      name: 'monkey',
      data: 'd',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '4',
    },
  ];
  expect(data()).toEqual(data0);

  // Edit root
  consume(
    ms.push(
      makeSourceChangeEdit(
        {id: 1, name: 'foo', data: 'a2', childID: 2},
        {id: 1, name: 'foo', data: 'a', childID: 2},
      ),
    ),
  );

  expect(data()).toEqual(data0);
  commit();

  const data1 = [
    {
      id: 1,
      name: 'foo',
      data: 'a2',
      childID: 2,
      children: [
        {
          id: 2,
          name: 'foobar',
          data: 'b',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      name: 'foobar',
      data: 'b',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    {
      id: 3,
      name: 'mon',
      data: 'c',
      childID: 4,
      children: [
        {
          id: 4,
          name: 'monkey',
          data: 'd',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '4',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
    {
      id: 4,
      name: 'monkey',
      data: 'd',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '4',
    },
  ];
  expect(data()).toEqual(data1);

  // Edit leaf
  consume(
    ms.push(
      makeSourceChangeEdit(
        {
          id: 4,
          name: 'monkey',
          data: 'd2',
          childID: null,
        },
        {
          id: 4,
          name: 'monkey',
          data: 'd',
          childID: null,
        },
      ),
    ),
  );

  expect(data()).toEqual(data1);

  commit();

  const data2 = [
    {
      id: 1,
      name: 'foo',
      data: 'a2',
      childID: 2,
      children: [
        {
          id: 2,
          name: 'foobar',
          data: 'b',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      name: 'foobar',
      data: 'b',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    {
      id: 3,
      name: 'mon',
      data: 'c',
      childID: 4,
      children: [
        {
          id: 4,
          name: 'monkey',
          data: 'd2',
          childID: null,
          [refCountSymbol]: 1,
          [idSymbol]: '4',
        },
      ],
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
    {
      id: 4,
      name: 'monkey',
      data: 'd2',
      childID: null,
      children: [],
      [refCountSymbol]: 1,
      [idSymbol]: '4',
    },
  ];

  expect(data()).toEqual(data2);
});

test('edit to change the order', () => {
  const ms = createSource(
    lc,
    testLogConfig,
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );
  for (const row of [
    {a: 10, b: 'a'},
    {a: 20, b: 'b'},
    {a: 30, b: 'c'},
  ] as const) {
    consume(ms.push(makeSourceChangeAdd(row)));
  }

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  new SolidView(
    ms.connect([['a', 'asc']]),
    onTransactionCommit,
    {singular: false, relationships: {}},
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0 = [
    {a: 10, b: 'a', [refCountSymbol]: 1, [idSymbol]: '10'},
    {a: 20, b: 'b', [refCountSymbol]: 1, [idSymbol]: '20'},
    {a: 30, b: 'c', [refCountSymbol]: 1, [idSymbol]: '30'},
  ];
  expect(data()).toEqual(data0);

  consume(ms.push(makeSourceChangeEdit({a: 5, b: 'b2'}, {a: 20, b: 'b'})));

  expect(data()).toEqual(data0);
  commit();

  const data1 = [
    {a: 5, b: 'b2', [refCountSymbol]: 1, [idSymbol]: '5'},
    {a: 10, b: 'a', [refCountSymbol]: 1, [idSymbol]: '10'},
    {a: 30, b: 'c', [refCountSymbol]: 1, [idSymbol]: '30'},
  ];
  expect(data()).toEqual(data1);

  consume(ms.push(makeSourceChangeEdit({a: 4, b: 'b3'}, {a: 5, b: 'b2'})));

  expect(data()).toEqual(data1);
  commit();

  const data2 = [
    {a: 4, b: 'b3', [refCountSymbol]: 1, [idSymbol]: '4'},
    {a: 10, b: 'a', [refCountSymbol]: 1, [idSymbol]: '10'},
    {a: 30, b: 'c', [refCountSymbol]: 1, [idSymbol]: '30'},
  ];
  expect(data()).toEqual(data2);

  consume(ms.push(makeSourceChangeEdit({a: 20, b: 'b4'}, {a: 4, b: 'b3'})));

  expect(data()).toEqual(data2);
  commit();

  expect(data()).toEqual([
    {a: 10, b: 'a', [refCountSymbol]: 1, [idSymbol]: '10'},
    {a: 20, b: 'b4', [refCountSymbol]: 1, [idSymbol]: '20'},
    {a: 30, b: 'c', [refCountSymbol]: 1, [idSymbol]: '30'},
  ]);
});

test('edit to preserve relationships', () => {
  const schema: SourceSchema = {
    tableName: 'issue',
    primaryKey: ['id'],
    system: 'client',
    columns: {id: {type: 'number'}, title: {type: 'string'}},
    sort: [['id', 'asc']],
    isHidden: false,
    compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
    relationships: {
      labels: {
        tableName: 'label',
        primaryKey: ['id'],
        system: 'client',
        columns: {id: {type: 'number'}, name: {type: 'string'}},
        sort: [['name', 'asc']],
        isHidden: false,
        compareRows: (r1, r2) =>
          stringCompare(r1.name as string, r2.name as string),
        relationships: {},
      },
    },
  };

  const input: Input = {
    getSchema() {
      return schema;
    },
    fetch() {
      return [];
    },
    setOutput() {},
    destroy() {
      unreachable();
    },
  };

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  const view = new SolidView(
    input,
    onTransactionCommit,
    {
      singular: false,
      relationships: {labels: {singular: false, relationships: {}}},
    },
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0: unknown[] = [];
  expect(data()).toEqual(data0);

  view.push(
    makeAddChange({
      row: {id: 1, title: 'issue1'},
      relationships: {
        labels: () => [
          {
            row: {id: 1, name: 'label1'},
            relationships: {},
          },
        ],
      },
    }),
  );

  expect(data()).toEqual(data0);

  view.push(
    makeAddChange({
      row: {id: 2, title: 'issue2'},
      relationships: {
        labels: () => [
          {
            row: {id: 2, name: 'label2'},
            relationships: {},
          },
        ],
      },
    }),
  );

  expect(data()).toEqual(data0);
  commit();
  const data1 = [
    {
      id: 1,
      labels: [
        {
          id: 1,
          name: 'label1',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
      ],
      title: 'issue1',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      labels: [
        {
          id: 2,
          name: 'label2',
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      title: 'issue2',
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
  ];
  expect(data()).toEqual(data1);

  view.push(
    makeEditChange(
      {row: {id: 1, title: 'issue1 changed'}, relationships: {}},
      {row: {id: 1, title: 'issue1'}, relationships: {}},
    ),
  );

  expect(data()).toEqual(data1);
  commit();

  const data2 = [
    {
      id: 1,
      labels: [
        {
          id: 1,
          name: 'label1',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
      ],
      title: 'issue1 changed',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
    {
      id: 2,
      labels: [
        {
          id: 2,
          name: 'label2',
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      title: 'issue2',
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
  ];
  expect(data()).toEqual(data2);

  // And now edit to change order
  view.push(
    makeEditChange(
      {row: {id: 3, title: 'issue1 is now issue3'}, relationships: {}},
      {row: {id: 1, title: 'issue1 changed'}, relationships: {}},
    ),
  );

  expect(data()).toEqual(data2);
  commit();

  expect(data()).toEqual([
    {
      id: 2,
      labels: [
        {
          id: 2,
          name: 'label2',
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      title: 'issue2',
      [refCountSymbol]: 1,
      [idSymbol]: '2',
    },
    {
      id: 3,
      labels: [
        {
          id: 1,
          name: 'label1',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
      ],
      title: 'issue1 is now issue3',
      [refCountSymbol]: 1,
      [idSymbol]: '3',
    },
  ]);
});

test('edit leaf', () => {
  const schema: SourceSchema = {
    tableName: 'issue',
    primaryKey: ['id'],
    system: 'client',
    columns: {
      id: {type: 'number'},
      name: {type: 'string'},
    },
    sort: [['id', 'asc']],
    isHidden: false,
    compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
    relationships: {
      labels: {
        tableName: 'issueLabel',
        primaryKey: ['id'],
        sort: [['id', 'asc']],
        system: 'client',
        columns: {
          id: {type: 'number'},
          issueId: {type: 'number'},
          labelId: {type: 'number'},
          extra: {type: 'string'},
        },
        isHidden: false,
        compareRows: (r1, r2) => (r1.id as number) - (r2.id as number),
        relationships: {},
      },
    },
  };

  const input: Input = {
    fetch() {
      return [];
    },
    destroy() {},
    getSchema() {
      return schema;
    },
    setOutput() {},
  };

  let commit: () => void = () => {};
  const onTransactionCommit = (cb: () => void): void => {
    commit = cb;
  };

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];

  const view = new SolidView(
    input,
    onTransactionCommit,
    {
      singular: false,
      relationships: {labels: {singular: false, relationships: {}}},
    },
    () => {},
    true,
    () => {},
    createViewStore(setState),
    () => {},
  );

  const data0: unknown[] = [];
  expect(data()).toEqual(data0);

  const changeSansType = {
    node: {
      row: {
        id: 1,
        name: 'issue',
      },
      relationships: {
        labels: () => [
          {
            row: {
              id: 1,
              issueId: 1,
              labelId: 1,
              extra: 'a',
            },
            relationships: {},
          },
        ],
      },
    },
  } as const;

  view.push(makeAddChange(changeSansType.node));
  expect(data()).toEqual(data0);
  commit();

  const data1 = [
    {
      id: 1,
      labels: [
        {
          id: 1,
          issueId: 1,
          labelId: 1,
          extra: 'a',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
      ],
      name: 'issue',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
  ];
  expect(data()).toEqual(data1);

  view.push(makeRemoveChange(changeSansType.node));
  expect(data()).toEqual(data1);
  commit();

  const data2: unknown[] = [];
  expect(data()).toEqual(data2);

  view.push(makeAddChange(changeSansType.node));
  // no commit

  expect(data()).toEqual(data2);

  view.push(
    makeChildChange(
      {
        row: {
          id: 1,
          name: 'issue',
        },
        relationships: {
          labels: () => [
            {
              row: {
                id: 1,
                issueId: 1,
                labelId: 1,
                extra: 'a',
              },
              relationships: {},
            },
            {
              row: {
                id: 2,
                issueId: 1,
                labelId: 2,
                extra: 'b',
              },
              relationships: {},
            },
          ],
        },
      },
      {
        relationshipName: 'labels',
        change: makeAddChange({
          row: {
            id: 2,
            issueId: 1,
            labelId: 2,
            extra: 'b',
          },
          relationships: {},
        }),
      },
    ),
  );

  expect(data()).toEqual(data2);
  commit();

  const data3 = [
    {
      id: 1,
      labels: [
        {
          id: 1,
          issueId: 1,
          labelId: 1,
          extra: 'a',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
        {
          id: 2,
          issueId: 1,
          labelId: 2,
          extra: 'b',
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      name: 'issue',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
  ];
  expect(data()).toEqual(data3);

  // edit leaf
  view.push(
    makeChildChange(
      {
        row: {
          id: 1,
          name: 'issue',
        },
        relationships: {
          labels: () => [
            {
              row: {
                id: 1,
                issueId: 1,
                labelId: 1,
                extra: 'a',
              },
              relationships: {},
            },
            {
              row: {
                id: 2,
                issueId: 1,
                labelId: 2,
                extra: 'b2',
              },
              relationships: {},
            },
          ],
        },
      },
      {
        relationshipName: 'labels',
        change: makeEditChange(
          {
            row: {
              id: 2,
              issueId: 1,
              labelId: 2,
              extra: 'b2',
            },
            relationships: {},
          },
          {
            row: {
              id: 2,
              issueId: 1,
              labelId: 2,
              extra: 'b',
            },
            relationships: {},
          },
        ),
      },
    ),
  );
  expect(data()).toEqual(data3);
  commit();

  expect(data()).toEqual([
    {
      id: 1,
      labels: [
        {
          id: 1,
          issueId: 1,
          labelId: 1,
          extra: 'a',
          [refCountSymbol]: 1,
          [idSymbol]: '1',
        },
        {
          id: 2,
          issueId: 1,
          labelId: 2,
          extra: 'b2',
          [refCountSymbol]: 1,
          [idSymbol]: '2',
        },
      ],
      name: 'issue',
      [refCountSymbol]: 1,
      [idSymbol]: '1',
    },
  ]);
});

test('queryComplete promise', async () => {
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'a'})));
  consume(ms.push(makeSourceChangeAdd({a: 2, b: 'b'})));

  const queryCompleteResolver = resolver<true>();

  const onTransactionCommit = () => {};

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const data = () => state[0][''];
  const resultDetails = () => state[1];

  new SolidView(
    ms.connect([
      ['b', 'asc'],
      ['a', 'asc'],
    ]),
    onTransactionCommit,
    {singular: false, relationships: {}},
    () => {},
    queryCompleteResolver.promise,
    () => {},
    createViewStore(setState),
    () => {},
  );

  expect(data()).toMatchInlineSnapshot(`
    [
      {
        "a": 1,
        "b": "a",
        Symbol(rc): 1,
        Symbol(id): "1",
      },
      {
        "a": 2,
        "b": "b",
        Symbol(rc): 1,
        Symbol(id): "2",
      },
    ]
  `);

  expect(resultDetails()).toEqual({type: 'unknown'});

  queryCompleteResolver.resolve(true);
  await Promise.resolve();
  expect(resultDetails()).toEqual({type: 'complete'});
});

test('cached result type', async () => {
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'a'})));

  const queryCompleteResolver = resolver<true>();

  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const resultDetails = () => state[1];

  const view = new SolidView(
    ms.connect([['a', 'asc']]),
    () => {},
    {singular: false, relationships: {}},
    () => {},
    queryCompleteResolver.promise,
    () => {},
    createViewStore(setState),
    () => {},
  );

  // The store holds a previous connection's confirmed result.
  view.markCached();
  expect(resultDetails()).toEqual({type: 'cached'});
  expect(state[0]['']).toMatchObject([{a: 1, b: 'a'}]);

  // The got key was evicted before this connection confirmed it, then the
  // persisted set was reloaded.
  view.unmarkCached();
  expect(resultDetails()).toEqual({type: 'unknown'});
  view.markCached();
  expect(resultDetails()).toEqual({type: 'cached'});

  // A confirmation on this connection supersedes it and is never downgraded.
  queryCompleteResolver.resolve(true);
  await Promise.resolve();
  expect(resultDetails()).toEqual({type: 'complete'});
  view.markCached();
  view.unmarkCached();
  expect(resultDetails()).toEqual({type: 'complete'});
});

test('cached result type waits for uncommitted rows', () => {
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );

  let commit: () => void = () => {};
  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);

  const view = new SolidView(
    ms.connect([['a', 'asc']]),
    cb => {
      commit = cb;
    },
    {singular: false, relationships: {}},
    () => {},
    resolver<true>().promise,
    () => {},
    createViewStore(setState),
    () => {},
  );

  // Rows pushed but not yet committed, as during a deferred attach.
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'a'})));
  view.markCached();
  expect(state[1]).toEqual({type: 'unknown'});
  expect(state[0]['']).toEqual([]);

  // The claim lands together with the rows.
  commit();
  expect(state[1]).toEqual({type: 'cached'});
  expect(state[0]['']).toMatchObject([{a: 1, b: 'a'}]);

  // With nothing pending the transition is immediate.
  view.unmarkCached();
  expect(state[1]).toEqual({type: 'unknown'});

  // The last transition requested before a commit wins.
  consume(ms.push(makeSourceChangeAdd({a: 2, b: 'b'})));
  view.markCached();
  view.unmarkCached();
  view.markCached();
  expect(state[1]).toEqual({type: 'unknown'});
  commit();
  expect(state[1]).toEqual({type: 'cached'});
  expect(state[0]['']).toMatchObject([{a: 1}, {a: 2}]);
});

test('holdData makes a result type transition wait for the commit without rows', () => {
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );

  let commit: () => void = () => {};
  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);

  const view = new SolidView(
    ms.connect([['a', 'asc']]),
    cb => {
      commit = cb;
    },
    {singular: false, relationships: {}},
    () => {},
    resolver<true>().promise,
    () => {},
    createViewStore(setState),
    () => {},
  );

  // A deferred hydration that produced no rows: nothing is uncommitted, but
  // the view is released together with others at the commit.
  view.holdData();
  view.markCached();
  expect(state[1]).toEqual({type: 'unknown'});
  commit();
  expect(state[1]).toEqual({type: 'cached'});

  // The hold ended with the commit.
  view.unmarkCached();
  expect(state[1]).toEqual({type: 'unknown'});
});

test('holdData makes an error wait for the commit', async () => {
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );

  let commit: () => void = () => {};
  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);
  const queryComplete = resolver<true>();

  const view = new SolidView(
    ms.connect([['a', 'asc']]),
    cb => {
      commit = cb;
    },
    {singular: false, relationships: {}},
    () => {},
    queryComplete.promise,
    () => {},
    createViewStore(setState),
    () => {},
  );

  // A deferred attach that fails in an early slice rejects while the rest of
  // the batch is still being hydrated.
  view.holdData();
  queryComplete.reject({error: 'app', id: 'q', name: 'q', message: 'boom'});
  await new Promise(resolve => setTimeout(resolve, 0));
  expect(state[1]).toEqual({type: 'unknown'});
  commit();
  expect(state[1]).toMatchObject({type: 'error', error: {message: 'boom'}});
});

const schema = createSchema({
  tables: [
    table('test')
      .columns({
        a: number(),
        b: string(),
      })
      .primaryKey('a'),
  ],
});

type TestReturn = {
  a: number;
  b: string;
};

test('factory', () => {
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );
  ms.push(makeSourceChangeAdd({a: 1, b: 'a'}));
  ms.push(makeSourceChangeAdd({a: 2, b: 'b'}));

  const onDestroy = vi.fn();
  const onTransactionCommit = vi.fn();

  const [_, setState] = createStore<State>([
    {
      '': undefined,
    },
    {type: 'unknown'},
  ]);

  const view: SolidView = createSolidViewFactory(createViewStore(setState))(
    undefined as unknown as Query<'test', typeof schema, TestReturn>,
    ms.connect([
      ['b', 'asc'],
      ['a', 'asc'],
    ]),
    {singular: false, relationships: {}},
    onDestroy,
    onTransactionCommit,
    true,
    () => {},
  );

  expect(onTransactionCommit).toHaveBeenCalledTimes(1);
  expect(view).toBeDefined();
  expect(onDestroy).not.toHaveBeenCalled();
  view.destroy();
  expect(onDestroy).toHaveBeenCalledTimes(1);
});

test('a destroyed view does not publish the completion of its query', async () => {
  // The store outlives the view: useQuery hands the same one to the view of
  // the next query. A query that completes, or fails, after its view was
  // destroyed must not be reported as the outcome of that next query.
  const ms = new MemorySource(
    'table',
    {a: {type: 'number'}, b: {type: 'string'}},
    ['a'],
  );
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'a'})));

  const [state, setState] = createStore<State>([
    {'': undefined},
    {type: 'unknown'},
  ]);
  const newView = (queryComplete: Promise<true>) =>
    new SolidView(
      ms.connect([['a', 'asc']]),
      () => {},
      {singular: false, relationships: {}},
      () => {},
      queryComplete,
      () => {},
      createViewStore(setState),
      () => {},
    );

  for (const settle of ['resolve', 'reject'] as const) {
    const first = resolver<true>();
    const view = newView(first.promise);
    if (settle === 'resolve') {
      first.resolve(true);
    } else {
      first.reject({error: 'app', id: 'q', name: 'q', message: 'no'});
    }
    view.destroy();

    newView(resolver<true>().promise);
    await new Promise(r => setTimeout(r, 0));
    expect(state[1]).toEqual({type: 'unknown'});
  }
});
