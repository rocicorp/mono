import {LogContext, type LogSink} from '@rocicorp/logger';
import {
  afterEach,
  beforeEach,
  describe,
  expect,
  test,
  vi,
  type Mock,
} from 'vitest';
import type {IndexKey} from '../../../replicache/src/db/index.ts';
import {
  makeScanResult,
  type ScanResult,
} from '../../../replicache/src/scan-iterator.ts';
import type {
  ScanIndexOptions,
  ScanNoIndexOptions,
  ScanOptions,
} from '../../../replicache/src/scan-options.ts';
import {
  type DeepReadonly,
  type ReadTransaction,
} from '../../../replicache/src/transactions.ts';
import type {ReadonlyJSONValue} from '../../../shared/src/json.ts';
import {createSilentLogContext} from '../../../shared/src/logging-test-utils.ts';
import * as v from '../../../shared/src/valita.ts';
import type {AST} from '../../../zero-protocol/src/ast.ts';
import type {ChangeDesiredQueriesMessage} from '../../../zero-protocol/src/change-desired-queries.ts';
import type {ErroredQuery} from '../../../zero-protocol/src/custom-queries.ts';
import {ErrorKind} from '../../../zero-protocol/src/error-kind.ts';
import {upPutOpSchema} from '../../../zero-protocol/src/queries-patch.ts';
import {
  hashOfAST,
  hashOfNameAndArgs,
} from '../../../zero-protocol/src/query-hash.ts';
import type {GotCallback} from '../../../zql/src/query/query-delegate.ts';
import {schema} from '../../../zql/src/query/test/test-schemas.ts';
import {MAX_TTL_MS, type TTL} from '../../../zql/src/query/ttl.ts';
import {ClientErrorKind} from './client-error-kind.ts';
import {testClientStore} from './client-store-test-utils.ts';
import {ClientError} from './error.ts';
import {toGotQueriesKey} from './keys.ts';
import {MutationTracker} from './mutation-tracker.ts';
import {QueryManager, UPDATE_SAMPLE_RATE} from './query-manager.ts';

const slowMaterializeThreshold = Infinity; // Disable slow materialization logs for tests.

function createExperimentalWatchMock() {
  return vi.fn();
}

const ackMutations = () => {};
const onFatalError = () => {};

const queryChangeThrottleMs = 10;
const lc = createSilentLogContext();
test('add', () => {
  const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };
  queryManager.addLegacy(ast, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '12fshk4151m9cn',
          ast: {
            table: 'issues',
            where: undefined,
            orderBy: [['id', 'asc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  queryManager.addLegacy(ast, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
});

test('add and remove a custom query', () => {
  const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  const ast: AST = {
    table: 'issue',
  };
  const rm1 = queryManager.addCustom(
    ast,
    {name: 'customQuery', args: [1]},
    '1m',
  );
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '0c5kpya05ymm4b',
          name: 'customQuery',
          args: [1],
          ttl: 60000,
        },
      ],
    },
  ]);

  const rm2 = queryManager.addCustom(
    ast,
    {name: 'customQuery', args: [1]},
    '1m',
  );
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);

  rm2();
  queryManager.flushBatch();
  const rm3 = queryManager.addCustom(
    ast,
    {name: 'customQuery', args: [1]},
    '1m',
  );
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  rm1();
  queryManager.flushBatch();
  rm3();
  queryManager.flushBatch();
  queryManager.addCustom(ast, {name: 'customQuery', args: [1]}, '1m');
  queryManager.flushBatch();
  // once for del, another for put
  expect(send).toBeCalledTimes(3);

  send.mockClear();

  // now update the custom query
  queryManager.updateCustom({name: 'customQuery', args: [1]}, '2m');
  queryManager.flushBatch();
  // update event sent
  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '0c5kpya05ymm4b',
          name: 'customQuery',
          args: [1],
          ttl: 120000,
        },
      ],
    },
  ]);

  queryManager.updateCustom({name: 'customQuery', args: [1]}, '1m');
  queryManager.flushBatch();
  // send not called with lower ttl
  expect(send).toBeCalledTimes(1);
});

test('add renamed fields', () => {
  const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  const ast: AST = {
    table: 'issue',
    where: {
      type: 'and',
      conditions: [
        {
          type: 'simple',
          left: {
            type: 'column',
            name: 'ownerId',
          },
          op: 'IS NOT',
          right: {
            type: 'literal',
            value: 'null',
          },
        },
        {
          type: 'correlatedSubquery',
          related: {
            correlation: {
              parentField: ['id'],
              childField: ['issueId'],
            },
            subquery: {
              table: 'comment',
            },
          },
          op: 'EXISTS',
        },
      ],
    },
    related: [
      {
        correlation: {
          parentField: ['ownerId'],
          childField: ['id'],
        },
        subquery: {
          table: 'user',
        },
      },
    ],
    orderBy: [
      ['ownerId', 'desc'],
      ['id', 'asc'],
    ],
    start: {
      row: {id: '123', ownerId: 'foobar'},
      exclusive: false,
    },
  };

  queryManager.addLegacy(ast, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send.mock.calls[0][0]).toMatchInlineSnapshot(`
    [
      "changeDesiredQueries",
      {
        "desiredQueriesPatch": [
          {
            "args": undefined,
            "ast": {
              "aggregate": undefined,
              "alias": undefined,
              "groupBy": undefined,
              "limit": undefined,
              "orderBy": [
                [
                  "owner_id",
                  "desc",
                ],
                [
                  "id",
                  "asc",
                ],
              ],
              "related": [
                {
                  "aggregate": undefined,
                  "correlation": {
                    "childField": [
                      "id",
                    ],
                    "parentField": [
                      "owner_id",
                    ],
                  },
                  "hidden": undefined,
                  "subquery": {
                    "aggregate": undefined,
                    "alias": undefined,
                    "groupBy": undefined,
                    "limit": undefined,
                    "orderBy": undefined,
                    "related": undefined,
                    "schema": undefined,
                    "start": undefined,
                    "table": "users",
                    "where": undefined,
                  },
                  "system": undefined,
                },
              ],
              "schema": undefined,
              "start": {
                "exclusive": false,
                "row": {
                  "id": "123",
                  "owner_id": "foobar",
                },
              },
              "table": "issues",
              "where": {
                "conditions": [
                  {
                    "left": {
                      "name": "owner_id",
                      "type": "column",
                    },
                    "op": "IS NOT",
                    "right": {
                      "type": "literal",
                      "value": "null",
                    },
                    "type": "simple",
                  },
                  {
                    "flip": undefined,
                    "op": "EXISTS",
                    "related": {
                      "aggregate": undefined,
                      "correlation": {
                        "childField": [
                          "issue_id",
                        ],
                        "parentField": [
                          "id",
                        ],
                      },
                      "hidden": undefined,
                      "subquery": {
                        "aggregate": undefined,
                        "alias": undefined,
                        "groupBy": undefined,
                        "limit": undefined,
                        "orderBy": undefined,
                        "related": undefined,
                        "schema": undefined,
                        "start": undefined,
                        "table": "comments",
                        "where": undefined,
                      },
                      "system": undefined,
                    },
                    "scalar": undefined,
                    "type": "correlatedSubquery",
                  },
                ],
                "type": "and",
              },
            },
            "hash": "0lqpte300mr6il",
            "name": undefined,
            "op": "put",
            "ttl": 600000,
          },
        ],
      },
    ]
  `);
});

test('remove, recent queries max size 0', () => {
  const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  const remove1 = queryManager.addLegacy(ast, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '12fshk4151m9cn',
          ast: {
            table: 'issues',
            where: undefined,
            orderBy: [['id', 'asc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  const remove2 = queryManager.addLegacy(ast, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);

  remove1();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  remove2();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(2);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'del',
          hash: '12fshk4151m9cn',
        },
      ],
    },
  ]);

  remove2();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(2);
});

test('remove, max recent queries size 2', () => {
  const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 2;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  const ast1: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  const ast2: AST = {
    table: 'issue',
    orderBy: [['id', 'desc']],
  };

  const ast3: AST = {
    table: 'user',
    orderBy: [['id', 'asc']],
  };

  const ast4: AST = {
    table: 'user',
    orderBy: [['id', 'desc']],
  };

  const remove1Ast1 = queryManager.addLegacy(ast1, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '12fshk4151m9cn',
          ast: {
            table: 'issues',
            where: undefined,
            orderBy: [['id', 'asc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  const remove2Ast1 = queryManager.addLegacy(ast1, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);

  const removeAst2 = queryManager.addLegacy(ast2, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(2);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '0exun0d0iqan4l',
          ast: {
            table: 'issues',
            where: undefined,
            orderBy: [['id', 'desc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  const removeAst3 = queryManager.addLegacy(ast3, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(3);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '14mt91l1cqiemy',
          ast: {
            table: 'users',
            where: undefined,
            orderBy: [['id', 'asc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  const removeAst4 = queryManager.addLegacy(ast4, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '02bmi980t323gc',
          ast: {
            table: 'users',
            where: undefined,
            orderBy: [['id', 'desc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  remove1Ast1();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);
  remove2Ast1();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);

  removeAst2();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);

  removeAst3();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(5);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'del',
          hash: '12fshk4151m9cn',
        },
      ],
    },
  ]);

  removeAst4();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(6);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'del',
          hash: '0exun0d0iqan4l',
        },
      ],
    },
  ]);
});

test('add/remove/add/remove changes lru order max recent queries size 2', () => {
  const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 2;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  const ast1: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  const ast2: AST = {
    table: 'issue',
    orderBy: [['id', 'desc']],
  };

  const ast3: AST = {
    table: 'user',
    orderBy: [['id', 'asc']],
  };

  const ast4: AST = {
    table: 'user',
    orderBy: [['id', 'desc']],
  };

  const remove1Ast1 = queryManager.addLegacy(ast1, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '12fshk4151m9cn',
          ast: {
            table: 'issues',
            where: undefined,
            orderBy: [['id', 'asc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  const removeAst2 = queryManager.addLegacy(ast2, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(2);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '0exun0d0iqan4l',
          ast: {
            table: 'issues',
            where: undefined,
            orderBy: [['id', 'desc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  const removeAst3 = queryManager.addLegacy(ast3, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(3);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '14mt91l1cqiemy',
          ast: {
            table: 'users',
            where: undefined,
            orderBy: [['id', 'asc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  const removeAst4 = queryManager.addLegacy(ast4, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: '02bmi980t323gc',
          ast: {
            table: 'users',
            where: undefined,
            orderBy: [['id', 'desc']],
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  remove1Ast1();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);

  const remove2Ast1 = queryManager.addLegacy(ast1, 'forever');
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);

  removeAst2();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);

  remove2Ast1();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(4);

  removeAst3();
  queryManager.flushBatch();

  expect(send).toBeCalledTimes(5);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'del',
          hash: '0exun0d0iqan4l',
        },
      ],
    },
  ]);

  removeAst4();
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(6);
  expect(send).toHaveBeenLastCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'del',
          hash: '12fshk4151m9cn',
        },
      ],
    },
  ]);
});

function getTestScanAsyncIterator(
  entries: (readonly [key: string, value: ReadonlyJSONValue])[],
) {
  return async function* (fromKey: string) {
    for (const [key, value] of entries) {
      if (key >= fromKey) {
        yield [key, value] as const;
      }
    }
  };
}

class TestTransaction implements ReadTransaction {
  readonly clientID = 'client1';
  readonly environment = 'client';
  readonly location = 'client';
  scanEntries: (readonly [key: string, value: ReadonlyJSONValue])[] = [];
  scanCalls: ScanOptions[] = [];

  get(_key: string): Promise<ReadonlyJSONValue | undefined> {
    throw new Error('unexpected call to get');
  }
  has(_key: string): Promise<boolean> {
    throw new Error('unexpected call to has');
  }
  isEmpty(): Promise<boolean> {
    throw new Error('unexpected call to isEmpty');
  }
  scan(options: ScanIndexOptions): ScanResult<IndexKey, ReadonlyJSONValue>;
  scan(options?: ScanNoIndexOptions): ScanResult<string, ReadonlyJSONValue>;
  scan(options?: ScanOptions): ScanResult<IndexKey | string, ReadonlyJSONValue>;

  scan<V extends ReadonlyJSONValue>(
    options: ScanIndexOptions,
  ): ScanResult<IndexKey, DeepReadonly<V>>;
  scan<V extends ReadonlyJSONValue>(
    options?: ScanNoIndexOptions,
  ): ScanResult<string, DeepReadonly<V>>;
  scan<V extends ReadonlyJSONValue>(
    options?: ScanOptions,
  ): ScanResult<IndexKey | string, DeepReadonly<V>>;

  scan(
    options: ScanOptions = {},
  ): ScanResult<IndexKey | string, ReadonlyJSONValue> {
    this.scanCalls.push(options);
    return makeScanResult(options, getTestScanAsyncIterator(this.scanEntries));
  }
}

describe('getQueriesPatch', () => {
  test('basics', async () => {
    const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
    const maxRecentQueriesSize = 0;
    const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(undefined, () => testReadTransaction),
      maxRecentQueriesSize,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalError,
    );
    // hash: 12fshk4151m9cn
    const ast1: AST = {
      table: 'issue',
      orderBy: [['id', 'asc']],
    };
    queryManager.addLegacy(ast1, 'forever');
    queryManager.flushBatch();
    // hash 0exun0d0iqan4l
    const ast2: AST = {
      table: 'issue',
      orderBy: [['id', 'desc']],
    };
    queryManager.addLegacy(ast2, 'forever');
    queryManager.flushBatch();

    const testReadTransaction = new TestTransaction();
    testReadTransaction.scanEntries = [
      ['d/client1/12fshk4151m9cn', 'unused'],
      ['d/client1/shouldBeDeleted', 'unused'],
    ];

    const patch = await queryManager.getQueriesPatch();
    expect(patch).toEqual(
      new Map(
        [
          {
            op: 'del',
            hash: 'shouldBeDeleted',
          },
          {
            op: 'put',
            hash: '0exun0d0iqan4l',
            ast: {
              table: 'issues',
              orderBy: [['id', 'desc']],
            } satisfies AST,
            ttl: MAX_TTL_MS,
          },
        ].map(x => [x.hash, x] as const),
      ),
    );
    expect(testReadTransaction.scanCalls).toEqual([{prefix: 'd/client1/'}]);
  });

  describe('add a second query with same hash', () => {
    let send: Mock<(arg: ChangeDesiredQueriesMessage) => void>;
    let queryManager: QueryManager;
    let testReadTransaction: TestTransaction;

    beforeEach(() => {
      send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
      const maxRecentQueriesSize = 0;
      const mutationTracker = new MutationTracker(
        lc,
        ackMutations,
        onFatalError,
      );
      queryManager = new QueryManager(
        lc,
        mutationTracker,
        'client1',
        schema.tables,
        send,
        testClientStore(undefined, () => testReadTransaction),
        maxRecentQueriesSize,
        queryChangeThrottleMs,
        slowMaterializeThreshold,
        onFatalError,
      );
    });

    async function add(ttl: TTL): Promise<number | undefined> {
      // hash 0exun0d0iqan4l
      const ast: AST = {
        table: 'issue',
        orderBy: [['id', 'desc']],
      };
      queryManager.addLegacy(ast, ttl);
      queryManager.flushBatch();

      testReadTransaction = new TestTransaction();
      testReadTransaction.scanEntries = [];
      const patch = await queryManager.getQueriesPatch();
      expect(testReadTransaction.scanCalls).toEqual([{prefix: 'd/client1/'}]);
      const op = patch.get('0exun0d0iqan4l');
      v.assert(op, upPutOpSchema);
      return op.ttl;
    }

    test('with first having a ttl', async () => {
      expect(await add(1000)).toBe(1000);
      expect(send).toBeCalledTimes(1);
      expect(send.mock.calls[0]).toMatchInlineSnapshot(`
        [
          [
            "changeDesiredQueries",
            {
              "desiredQueriesPatch": [
                {
                  "args": undefined,
                  "ast": {
                    "aggregate": undefined,
                    "alias": undefined,
                    "groupBy": undefined,
                    "limit": undefined,
                    "orderBy": [
                      [
                        "id",
                        "desc",
                      ],
                    ],
                    "related": undefined,
                    "schema": undefined,
                    "start": undefined,
                    "table": "issues",
                    "where": undefined,
                  },
                  "hash": "0exun0d0iqan4l",
                  "name": undefined,
                  "op": "put",
                  "ttl": 1000,
                },
              ],
            },
          ],
        ]
      `);

      send.mockClear();
      expect(await add(2000)).toBe(2000);
      expect(send).toBeCalledTimes(1);
      expect(send.mock.calls[0]).toMatchInlineSnapshot(`
        [
          [
            "changeDesiredQueries",
            {
              "desiredQueriesPatch": [
                {
                  "args": undefined,
                  "ast": {
                    "aggregate": undefined,
                    "alias": undefined,
                    "groupBy": undefined,
                    "limit": undefined,
                    "orderBy": [
                      [
                        "id",
                        "desc",
                      ],
                    ],
                    "related": undefined,
                    "schema": undefined,
                    "start": undefined,
                    "table": "issues",
                    "where": undefined,
                  },
                  "hash": "0exun0d0iqan4l",
                  "name": undefined,
                  "op": "put",
                  "ttl": 2000,
                },
              ],
            },
          ],
        ]
      `);

      send.mockClear();
      expect(await add(500)).toBe(2000);
      expect(send).toBeCalledTimes(0);

      send.mockClear();
      expect(await add('forever')).toBe(MAX_TTL_MS);
      expect(send).toBeCalledTimes(1);
    });

    test('with first NOT having a ttl', async () => {
      expect(await add('none')).toBe(0);
      expect(send).toBeCalledTimes(1);
      expect(send.mock.calls[0]).toMatchInlineSnapshot(`
        [
          [
            "changeDesiredQueries",
            {
              "desiredQueriesPatch": [
                {
                  "args": undefined,
                  "ast": {
                    "aggregate": undefined,
                    "alias": undefined,
                    "groupBy": undefined,
                    "limit": undefined,
                    "orderBy": [
                      [
                        "id",
                        "desc",
                      ],
                    ],
                    "related": undefined,
                    "schema": undefined,
                    "start": undefined,
                    "table": "issues",
                    "where": undefined,
                  },
                  "hash": "0exun0d0iqan4l",
                  "name": undefined,
                  "op": "put",
                  "ttl": 0,
                },
              ],
            },
          ],
        ]
      `);

      send.mockClear();
      expect(await add('none')).toBe(0);
      expect(send).toBeCalledTimes(0);

      send.mockClear();
      expect(await add(1000)).toBe(1000);
      expect(send).toBeCalledTimes(1);
      expect(send.mock.calls[0]).toMatchInlineSnapshot(`
        [
          [
            "changeDesiredQueries",
            {
              "desiredQueriesPatch": [
                {
                  "args": undefined,
                  "ast": {
                    "aggregate": undefined,
                    "alias": undefined,
                    "groupBy": undefined,
                    "limit": undefined,
                    "orderBy": [
                      [
                        "id",
                        "desc",
                      ],
                    ],
                    "related": undefined,
                    "schema": undefined,
                    "start": undefined,
                    "table": "issues",
                    "where": undefined,
                  },
                  "hash": "0exun0d0iqan4l",
                  "name": undefined,
                  "op": "put",
                  "ttl": 1000,
                },
              ],
            },
          ],
        ]
      `);

      send.mockClear();
      expect(await add('forever')).toBe(MAX_TTL_MS);
      expect(send).toBeCalledTimes(1);
    });
  });

  test('getQueriesPatch includes recent queries in desired', async () => {
    const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
    const maxRecentQueriesSize = 2;
    const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(undefined, () => testReadTransaction),
      maxRecentQueriesSize,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalError,
    );
    const ast1: AST = {
      table: 'issue',
      orderBy: [['id', 'asc']],
    };
    const remove1 = queryManager.addLegacy(ast1, 'forever');
    queryManager.flushBatch();
    const ast2: AST = {
      table: 'issue',
      orderBy: [['id', 'desc']],
    };
    const remove2 = queryManager.addLegacy(ast2, 'forever');
    queryManager.flushBatch();
    const ast3: AST = {
      table: 'user',
      orderBy: [['id', 'asc']],
    };
    const remove3 = queryManager.addLegacy(ast3, 'forever');
    queryManager.flushBatch();
    const ast4: AST = {
      table: 'user',
      orderBy: [['id', 'desc']],
    };
    const remove4 = queryManager.addLegacy(ast4, 'forever');
    queryManager.flushBatch();
    remove1();
    queryManager.flushBatch();
    remove2();
    queryManager.flushBatch();
    remove3();
    queryManager.flushBatch();
    remove4();
    queryManager.flushBatch();

    // ast1 and ast2 are actually removed since maxRecentQueriesSize is 2

    const testReadTransaction = new TestTransaction();
    testReadTransaction.scanEntries = [
      ['d/client1/12fshk4151m9cn', 'unused'],
      ['d/client1/shouldBeDeleted', 'unused'],
    ];

    const patch = await queryManager.getQueriesPatch();
    expect(patch).toMatchInlineSnapshot(`
      Map {
        "12fshk4151m9cn" => {
          "hash": "12fshk4151m9cn",
          "op": "del",
        },
        "shouldBeDeleted" => {
          "hash": "shouldBeDeleted",
          "op": "del",
        },
        "14mt91l1cqiemy" => {
          "args": undefined,
          "ast": {
            "aggregate": undefined,
            "alias": undefined,
            "groupBy": undefined,
            "limit": undefined,
            "orderBy": [
              [
                "id",
                "asc",
              ],
            ],
            "related": undefined,
            "schema": undefined,
            "start": undefined,
            "table": "users",
            "where": undefined,
          },
          "hash": "14mt91l1cqiemy",
          "name": undefined,
          "op": "put",
          "ttl": 600000,
        },
        "02bmi980t323gc" => {
          "args": undefined,
          "ast": {
            "aggregate": undefined,
            "alias": undefined,
            "groupBy": undefined,
            "limit": undefined,
            "orderBy": [
              [
                "id",
                "desc",
              ],
            ],
            "related": undefined,
            "schema": undefined,
            "start": undefined,
            "table": "users",
            "where": undefined,
          },
          "hash": "02bmi980t323gc",
          "name": undefined,
          "op": "put",
          "ttl": 600000,
        },
      }
    `);
    expect(testReadTransaction.scanCalls).toEqual([{prefix: 'd/client1/'}]);
  });
});

test('handleClosed marks queries as errored exactly once', () => {
  const experimentalWatch = createExperimentalWatchMock();
  const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(experimentalWatch),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );

  const ast: AST = {table: 'issue'};
  const queryHash = hashOfAST(ast);
  const gotCallback = vi.fn<GotCallback>();

  queryManager.addLegacy(ast, 0, gotCallback);
  queryManager.flushBatch();

  expect(gotCallback).toHaveBeenCalledOnce();
  expect(gotCallback).toHaveBeenCalledWith(false);

  const reason = new ClientError({
    kind: ClientErrorKind.ClientClosed,
    message: 'Zero closed by test',
  });

  queryManager.handleClosed(reason);

  expect(gotCallback).toHaveBeenCalledTimes(2);
  const [, closedError] = gotCallback.mock.calls[1];
  expect(closedError).toEqual({
    error: 'app',
    id: queryHash,
    name: 'legacy',
    message: 'Zero closed by test',
    details: {kind: ClientErrorKind.ClientClosed},
  });

  // invoking again is a no-op
  queryManager.handleClosed(reason);
  expect(gotCallback).toHaveBeenCalledTimes(2);
});

test('gotCallback, query already got', () => {
  const queryHash = '12fshk4151m9cn';
  const experimentalWatch = createExperimentalWatchMock();
  const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();

  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(experimentalWatch),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  expect(experimentalWatch).toBeCalledTimes(1);
  const watchCallback = experimentalWatch.mock.calls[0][0];
  queryManager.markGotQueriesAuthoritative();
  watchCallback([
    {
      op: 'add',
      key: toGotQueriesKey(queryHash) as string & IndexKey,
      newValue: 'unused',
    },
  ]);

  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  const gotCallback1 = vi.fn<GotCallback>();
  const ttl = 200;
  queryManager.addLegacy(ast, ttl, gotCallback1);
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: queryHash,
          ast: {
            table: 'issues',
            alias: undefined,
            where: undefined,
            related: undefined,
            start: undefined,
            orderBy: [['id', 'asc']],
            limit: undefined,
            schema: undefined,
          } satisfies AST,
          ttl,
        },
      ],
    },
  ]);

  expect(gotCallback1).nthCalledWith(1, true);

  const gotCallback2 = vi.fn<GotCallback>();
  queryManager.addLegacy(ast, ttl, gotCallback2);
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);

  expect(gotCallback2).nthCalledWith(1, true);
  expect(gotCallback1).toBeCalledTimes(1);
});

test('gotCallback, query got after add', () => {
  const queryHash = '12fshk4151m9cn';
  const experimentalWatch = createExperimentalWatchMock();
  const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(experimentalWatch),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  expect(experimentalWatch).toBeCalledTimes(1);
  const watchCallback = experimentalWatch.mock.calls[0][0];
  queryManager.markGotQueriesAuthoritative();

  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  const gotCalback1 = vi.fn<GotCallback>();
  const ttl = 'forever';
  queryManager.addLegacy(ast, ttl, gotCalback1);
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: queryHash,
          ast: {
            table: 'issues',
            alias: undefined,
            where: undefined,
            related: undefined,
            start: undefined,
            orderBy: [['id', 'asc']],
            limit: undefined,
            schema: undefined,
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  expect(gotCalback1).nthCalledWith(1, false);

  watchCallback([
    {
      op: 'add',
      key: toGotQueriesKey(queryHash) as string & IndexKey,
      newValue: 'unused',
    },
  ]);

  expect(gotCalback1).nthCalledWith(2, true);
});

test('gotCallback, query got after add then removed', () => {
  const queryHash = '12fshk4151m9cn';
  const experimentalWatch = createExperimentalWatchMock();
  const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(experimentalWatch),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  expect(experimentalWatch).toBeCalledTimes(1);
  const watchCallback = experimentalWatch.mock.calls[0][0];
  queryManager.markGotQueriesAuthoritative();

  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  const gotCalback1 = vi.fn<GotCallback>();
  const ttl = 100;
  queryManager.addLegacy(ast, ttl, gotCalback1);
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: queryHash,
          ast: {
            table: 'issues',
            alias: undefined,
            where: undefined,
            related: undefined,
            start: undefined,
            orderBy: [['id', 'asc']],
            limit: undefined,
            schema: undefined,
          } satisfies AST,
          ttl,
        },
      ],
    },
  ]);

  expect(gotCalback1).nthCalledWith(1, false);

  watchCallback([
    {
      op: 'add',
      key: toGotQueriesKey(queryHash) as string & IndexKey,
      newValue: 'unused',
    },
  ]);

  expect(gotCalback1).nthCalledWith(2, true);

  watchCallback([
    {
      op: 'del',
      key: toGotQueriesKey(queryHash) as string & IndexKey,
      oldValue: 'unused',
    },
  ]);

  expect(gotCalback1).nthCalledWith(3, false);
});

test('gotCallback, query got after subscription removed', () => {
  const queryHash = '12fshk4151m9cn';
  const experimentalWatch = createExperimentalWatchMock();
  const send = vi.fn<(q: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(experimentalWatch),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  expect(experimentalWatch).toBeCalledTimes(1);
  const watchCallback = experimentalWatch.mock.calls[0][0];

  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  const gotCalback1 = vi.fn<GotCallback>();
  const ttl = 50;
  const remove = queryManager.addLegacy(ast, ttl, gotCalback1);
  queryManager.flushBatch();
  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: queryHash,
          ast: {
            table: 'issues',
            alias: undefined,
            where: undefined,
            related: undefined,
            start: undefined,
            orderBy: [['id', 'asc']],
            limit: undefined,
            schema: undefined,
          } satisfies AST,
          ttl,
        },
      ],
    },
  ]);

  expect(gotCalback1).nthCalledWith(1, false);

  remove();
  queryManager.flushBatch();

  expect(gotCalback1).toBeCalledTimes(1);
  watchCallback([
    {
      op: 'add',
      key: toGotQueriesKey(queryHash) as string & IndexKey,
      newValue: 'unused',
    },
  ]);

  expect(gotCalback1).toBeCalledTimes(1);
});

const normalizingFields = {
  alias: undefined,
  limit: undefined,
  related: undefined,
  schema: undefined,
  start: undefined,
  where: undefined,
} as const;

describe('queriesPatch with lastPatch', () => {
  test('returns the normal set if no lastPatch is provided', async () => {
    const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => boolean>(
      () => false,
    );
    const maxRecentQueriesSize = 0;
    const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(undefined, () => testReadTransaction),
      maxRecentQueriesSize,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalError,
    );

    queryManager.addLegacy(
      {
        table: 'issue',
        orderBy: [['id', 'asc']],
      },
      'forever',
    );
    const testReadTransaction = new TestTransaction();
    const patch = await queryManager.getQueriesPatch();
    expect([...patch.values()]).toEqual([
      {
        ast: {
          orderBy: [['id', 'asc']],
          table: 'issues',
          ...normalizingFields,
        },
        hash: '12fshk4151m9cn',
        op: 'put',
        ttl: MAX_TTL_MS,
      },
    ]);
  });

  test('removes entries from the patch that are in lastPatch', async () => {
    const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => boolean>(
      () => false,
    );
    const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(undefined, () => testReadTransaction),
      0,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalError,
    );

    const clean = queryManager.addLegacy(
      {
        table: 'issue',
        orderBy: [['id', 'asc']],
      },
      'forever',
      undefined,
    );
    const testReadTransaction = new TestTransaction();

    // patch and lastPatch are the same
    const patch1 = await queryManager.getQueriesPatch(
      new Map([
        [
          '12fshk4151m9cn',
          {
            ast: {
              orderBy: [['id', 'asc']],
              table: 'issues',
            },
            hash: '12fshk4151m9cn',
            op: 'put',
          },
        ],
      ]),
    );
    expect([...patch1.values()]).toEqual([]);

    // patch has a `del` event that is not in lastPatch
    clean();
    const patch2 = await queryManager.getQueriesPatch(
      new Map([
        [
          '12fshk4151m9cn',
          {
            ast: {
              orderBy: [['id', 'asc']],
              table: 'issues',
            },
            hash: '12fshk4151m9cn',
            op: 'put',
          },
        ],
      ]),
    );
    expect([...patch2.values()]).toEqual([
      {
        hash: '12fshk4151m9cn',
        op: 'del',
      },
    ]);
  });
});

const stubAst: AST = {
  table: 'issue',
  orderBy: [['id', 'asc']],
};

describe('query transform errors', () => {
  test('got is called with an error when an app error occurs', () => {
    const onFatalErrorMock = vi.fn();
    const nameAndArgs = {name: 'custom1', args: []};
    const nameAndArgs2 = {name: 'custom2', args: []};

    const queryHash = hashOfNameAndArgs(nameAndArgs.name, nameAndArgs.args);
    const experimentalWatch = createExperimentalWatchMock();
    const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
    const maxRecentQueriesSize = 0;
    const mutationTracker = new MutationTracker(
      lc,
      ackMutations,
      onFatalErrorMock,
    );
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(experimentalWatch),
      maxRecentQueriesSize,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalErrorMock,
    );

    const gotCallback1 = vi.fn<GotCallback>();
    const gotCallback2 = vi.fn<GotCallback>();
    const gotCallback1Dupe = vi.fn<GotCallback>();

    queryManager.addCustom(stubAst, nameAndArgs, 0, gotCallback1);
    // duplicate addition of same query
    queryManager.addCustom(stubAst, nameAndArgs, 0, gotCallback1Dupe);
    queryManager.addCustom(stubAst, nameAndArgs2, 0, gotCallback2);
    queryManager.flushBatch();

    function checkInitialGots(cb: Mock<GotCallback>) {
      expect(cb).toBeCalledTimes(1);
      expect(cb).toBeCalledWith(false);
    }

    checkInitialGots(gotCallback1);
    checkInitialGots(gotCallback1Dupe);
    checkInitialGots(gotCallback2);

    const err = {
      details: 'injected failure',
      error: 'app',
      id: queryHash,
      name: 'custom1',
      message: 'failed to transform query',
    } as const;

    // set an error
    queryManager.handleTransformErrors([err]);

    function checkFinalGots(cb: Mock<GotCallback>) {
      expect(cb).toBeCalledTimes(2);
      expect(cb).nthCalledWith(2, false, err);
    }

    checkFinalGots(gotCallback1);
    checkFinalGots(gotCallback1Dupe);
    // error does not notify unrelated queries
    expect(gotCallback2).toHaveBeenCalledTimes(1);
    expect(onFatalErrorMock).not.toHaveBeenCalled();
  });

  test('got is called with an error when a parse error occurs', () => {
    const onFatalErrorMock = vi.fn();
    const nameAndArgs = {name: 'custom1', args: []};
    const nameAndArgs2 = {name: 'custom2', args: []};

    const queryHash = hashOfNameAndArgs(nameAndArgs.name, nameAndArgs.args);
    const experimentalWatch = createExperimentalWatchMock();
    const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
    const maxRecentQueriesSize = 0;
    const mutationTracker = new MutationTracker(
      lc,
      ackMutations,
      onFatalErrorMock,
    );
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(experimentalWatch),
      maxRecentQueriesSize,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalErrorMock,
    );

    const gotCallback1 = vi.fn<GotCallback>();
    const gotCallback2 = vi.fn<GotCallback>();

    queryManager.addCustom(stubAst, nameAndArgs, 0, gotCallback1);
    queryManager.addCustom(stubAst, nameAndArgs2, 0, gotCallback2);
    queryManager.flushBatch();

    expect(gotCallback1).toHaveBeenCalledOnce();
    expect(gotCallback1).toHaveBeenCalledWith(false);
    expect(gotCallback2).toHaveBeenCalledOnce();
    expect(gotCallback2).toHaveBeenCalledWith(false);

    const parseError: ErroredQuery = {
      error: 'parse',
      id: queryHash,
      name: 'custom1',
      message: 'invalid args',
    };

    queryManager.handleTransformErrors([parseError]);

    expect(gotCallback1).toHaveBeenCalledTimes(2);
    expect(gotCallback1).nthCalledWith(2, false, parseError);
    expect(gotCallback2).toHaveBeenCalledTimes(1);
    expect(onFatalErrorMock).not.toHaveBeenCalled();
  });

  test('calls onFatalError for non-app errors', () => {
    const onFatalErrorMock = vi.fn();
    const experimentalWatch = createExperimentalWatchMock();
    const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
    const maxRecentQueriesSize = 0;
    const mutationTracker = new MutationTracker(
      lc,
      ackMutations,
      onFatalErrorMock,
    );
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(experimentalWatch),
      maxRecentQueriesSize,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalErrorMock,
    );

    const ast: AST = {table: 'issue', orderBy: [['id', 'asc']]};
    const queryHash = hashOfAST(ast);
    queryManager.addLegacy(ast, 0);

    const error = {
      error: 'http' as const,
      id: queryHash,
      name: 'testQuery',
      status: 500,
      details: 'Transform failed',
    } as unknown as ErroredQuery;

    queryManager.handleTransformErrors([error]);

    expect(onFatalErrorMock).toHaveBeenCalledOnce();
    expect(onFatalErrorMock).toHaveBeenCalledWith(
      expect.objectContaining({
        name: 'ProtocolError',
        errorBody: expect.objectContaining({
          kind: ErrorKind.TransformFailed,
        }),
      }),
    );
  });

  test('calls onFatalError for each non-app error in batch', () => {
    const onFatalErrorMock = vi.fn();
    const experimentalWatch = createExperimentalWatchMock();
    const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
    const maxRecentQueriesSize = 0;
    const mutationTracker = new MutationTracker(
      lc,
      ackMutations,
      onFatalErrorMock,
    );
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(experimentalWatch),
      maxRecentQueriesSize,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalErrorMock,
    );

    const ast1: AST = {table: 'issue', orderBy: [['id', 'asc']]};
    const ast2: AST = {table: 'label', orderBy: [['id', 'asc']]};
    const queryHash1 = hashOfAST(ast1);
    const queryHash2 = hashOfAST(ast2);

    queryManager.addLegacy(ast1, 0);
    queryManager.addLegacy(ast2, 0);

    const errors = [
      {
        error: 'http' as const,
        id: queryHash1,
        name: 'query1',
        status: 500,
        details: 'Transform failed',
      },
      {
        error: 'app' as const,
        id: queryHash2,
        name: 'query2',
        details: 'App error',
      },
    ] as unknown as ErroredQuery[];

    queryManager.handleTransformErrors(errors);

    // Should only be called once (for the http error, not the app error)
    expect(onFatalErrorMock).toHaveBeenCalledOnce();
    expect(onFatalErrorMock).toHaveBeenCalledWith(
      expect.objectContaining({
        name: 'ProtocolError',
        errorBody: expect.objectContaining({
          kind: ErrorKind.TransformFailed,
        }),
      }),
    );
  });
});

test('gotCallback, add same got callback twice', () => {
  const queryHash = '12fshk4151m9cn';
  const experimentalWatch = createExperimentalWatchMock();
  const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(experimentalWatch),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );
  expect(experimentalWatch).toBeCalledTimes(1);
  const watchCallback = experimentalWatch.mock.calls[0][0];
  queryManager.markGotQueriesAuthoritative();

  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  const gotCallback = vi.fn<GotCallback>();
  const rem1 = queryManager.addLegacy(ast, -1, gotCallback);
  queryManager.flushBatch();
  expect(gotCallback).toBeCalledTimes(1);
  expect(gotCallback).toBeCalledWith(false);
  gotCallback.mockClear();

  const rem2 = queryManager.addLegacy(ast, -1, gotCallback);
  queryManager.flushBatch();
  expect(gotCallback).toBeCalledTimes(1);
  expect(gotCallback).toBeCalledWith(false);
  gotCallback.mockClear();

  expect(send).toBeCalledTimes(1);
  expect(send).toBeCalledWith([
    'changeDesiredQueries',
    {
      desiredQueriesPatch: [
        {
          op: 'put',
          hash: queryHash,
          ast: {
            table: 'issues',
            orderBy: [['id', 'asc']],
            ...normalizingFields,
          } satisfies AST,
          ttl: MAX_TTL_MS,
        },
      ],
    },
  ]);

  watchCallback([
    {
      op: 'add',
      key: toGotQueriesKey(queryHash) as string & IndexKey,
      newValue: 'unused',
    },
  ]);

  expect(gotCallback).toBeCalledTimes(2);
  expect(gotCallback).nthCalledWith(1, true);
  expect(gotCallback).nthCalledWith(2, true);

  rem1();
  rem2();
});

test('batching multiple operations in same microtask', () => {
  const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );

  // Add multiple queries synchronously - should be batched
  const ast: AST = {table: 'issue', orderBy: [['id', 'desc']]};
  queryManager.addLegacy({table: 'issue', orderBy: [['id', 'asc']]}, 'forever');
  queryManager.addLegacy(ast, 'forever');

  queryManager.addCustom(ast, {name: 'customQuery1', args: [1]}, '1m');
  queryManager.addCustom(ast, {name: 'customQuery2', args: [2]}, '1m');

  expect(send).toBeCalledTimes(0); // No calls yet

  queryManager.flushBatch();

  // All 4 operations should be batched into 1 message with 4 operations
  expect(send).toBeCalledTimes(1);
  const call = send.mock.calls[0][0];
  expect(call[0]).toBe('changeDesiredQueries');
  expect(call[1].desiredQueriesPatch).toHaveLength(4);
  expect(call[1].desiredQueriesPatch.every(op => op.op === 'put')).toBe(true);
});

describe('query manager & mutator interaction', () => {
  let send: (msg: ChangeDesiredQueriesMessage) => void;
  let mutationTracker: MutationTracker;
  let queryManager: QueryManager;
  const ast1: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };
  const ast2: AST = {
    table: 'issue',
    limit: 1,
    orderBy: [['id', 'desc']],
  };

  beforeEach(() => {
    send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
    mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
    mutationTracker.setClientIDAndWatch('cid', testClientStore());
    queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(),
      0,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalError,
    );
  });

  test('queries are not removed while there are pending mutations', () => {
    const remove = queryManager.addLegacy(ast1, 0);
    queryManager.flushBatch();
    expect(send).toBeCalledTimes(1);

    const {ephemeralID} = mutationTracker.trackMutation();
    mutationTracker.mutationIDAssigned(ephemeralID, 1);

    // try to remove the query
    remove();
    queryManager.flushBatch();

    // query was not removed, just have the `add` send
    expect(send).toBeCalledTimes(1);
  });

  test('queued queries are removed once the pending mutation count goes to 0', () => {
    const remove1 = queryManager.addLegacy(ast1, 0);
    queryManager.flushBatch();
    const remove2 = queryManager.addLegacy(ast2, 0);
    queryManager.flushBatch();
    // once for each add
    expect(send).toBeCalledTimes(2);

    const {ephemeralID} = mutationTracker.trackMutation();
    mutationTracker.mutationIDAssigned(ephemeralID, 1);

    remove1();
    queryManager.flushBatch();
    remove2();
    queryManager.flushBatch();

    // send is still stuck at 2 -- no remove calls went through
    expect(send).toBeCalledTimes(2);

    mutationTracker.onConnected(1);
    queryManager.flushBatch();
    // send was called once for batched removed queries that were queued
    expect(send).toBeCalledTimes(3);
  });

  test('queries are removed immediately if there are no pending mutations', () => {
    const remove1 = queryManager.addLegacy(ast1, 0);
    queryManager.flushBatch();
    const remove2 = queryManager.addLegacy(ast2, 0);
    queryManager.flushBatch();
    expect(send).toBeCalledTimes(2);
    remove1();
    queryManager.flushBatch();
    expect(send).toBeCalledTimes(3);
    remove2();
    queryManager.flushBatch();
    expect(send).toBeCalledTimes(4);
  });
});

describe('Adding a query with TTL too large should warn', () => {
  const context = {['QueryManager']: undefined} as const;
  const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
  const logSink = {
    log: vi.fn<LogSink['log']>(),
  };
  const lcTest = new LogContext('debug', {}, logSink);
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(
    lcTest,
    ackMutations,
    onFatalError,
  );
  const queryManager = new QueryManager(
    lcTest,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );

  afterEach(() => {
    vi.clearAllMocks();
  });

  test('addCustom', () => {
    // Test with TTL larger than MAX_TTL_MS (600,000ms = 10 minutes)
    const largeTTL = MAX_TTL_MS + 1; // 600,001ms
    const ast: AST = {
      table: 'issue',
    };
    queryManager.addCustom(ast, {name: 'testQuery', args: ['arg1']}, largeTTL);
    queryManager.flushBatch();

    expect(logSink.log).toHaveBeenCalledExactlyOnceWith(
      'warn',
      context,
      `TTL (${largeTTL}) is too high, clamping to 10m`,
    );

    // Test with 'forever' TTL which should also warn
    logSink.log.mockClear();
    queryManager.addCustom(
      ast,
      {name: 'testQuery2', args: ['arg2']},
      'forever',
    );
    queryManager.flushBatch();

    expect(logSink.log).toHaveBeenCalledExactlyOnceWith(
      'warn',
      context,
      'TTL (forever) is too high, clamping to 10m',
    );

    // Test with valid TTL that should not warn
    logSink.log.mockClear();
    queryManager.addCustom(ast, {name: 'testQuery3', args: ['arg3']}, '5m');
    queryManager.flushBatch();

    expect(logSink.log).not.toHaveBeenCalled();
  });

  test('addLegacy', () => {
    const ast: AST = {
      table: 'issue',
      orderBy: [['id', 'asc']],
    };

    // Test with TTL larger than MAX_TTL_MS (600,000ms = 10 minutes)
    const largeTTL = MAX_TTL_MS + 1; // 600,001ms
    queryManager.addLegacy(ast, largeTTL);
    queryManager.flushBatch();

    expect(logSink.log).toHaveBeenCalledExactlyOnceWith(
      'warn',
      context,
      `TTL (${largeTTL}) is too high, clamping to 10m`,
    );

    // Test with 'forever' TTL which should also warn
    logSink.log.mockClear();
    queryManager.addLegacy(ast, 'forever');
    queryManager.flushBatch();

    expect(logSink.log).toHaveBeenCalledExactlyOnceWith(
      'warn',
      context,
      'TTL (forever) is too high, clamping to 10m',
    );
    expect(logSink.log).toHaveBeenCalledTimes(1);

    // Test with valid TTL that should not warn
    logSink.log.mockClear();
    queryManager.addLegacy(ast, '5m');
    queryManager.flushBatch();

    expect(logSink.log).not.toHaveBeenCalled();
  });
});

describe('update clamps TTL correctly', () => {
  const send = vi.fn<(arg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );

  afterEach(() => {
    send.mockClear();
  });

  test('updateLegacy', () => {
    const ast: AST = {
      table: 'issue',
      orderBy: [['id', 'asc']],
    };

    // Add a query with a specific TTL
    queryManager.addLegacy(ast, '1m');
    queryManager.flushBatch();

    // Update the query with a larger TTL
    queryManager.updateLegacy(ast, '2m');
    queryManager.flushBatch();

    expect(send).toBeCalledTimes(2);
    expect(send).toHaveBeenLastCalledWith([
      'changeDesiredQueries',
      {
        desiredQueriesPatch: [
          {
            op: 'put',
            hash: '12fshk4151m9cn',
            ast: {
              table: 'issues',
              where: undefined,
              orderBy: [['id', 'asc']],
            } satisfies AST,
            ttl: 120000, // Clamped TTL value
          },
        ],
      },
    ]);
  });

  test('updateCustom', () => {
    // Add a custom query with a specific TTL
    const ast: AST = {
      table: 'issue',
    };
    queryManager.addCustom(ast, {name: 'customQuery', args: [1]}, '1m');
    queryManager.flushBatch();

    // Update the query with a larger TTL
    queryManager.updateCustom({name: 'customQuery', args: [1]}, '2m');
    queryManager.flushBatch();

    expect(send).toBeCalledTimes(2);
    expect(send).toHaveBeenLastCalledWith([
      'changeDesiredQueries',
      {
        desiredQueriesPatch: [
          {
            op: 'put',
            hash: '0c5kpya05ymm4b',
            name: 'customQuery',
            args: [1],
            ttl: 120000, // Clamped TTL value
          },
        ],
      },
    ]);
  });

  test('updateLegacy does not send when TTL is already at max', () => {
    const ast: AST = {
      table: 'issue',
      orderBy: [['id', 'asc']],
    };

    // Add a query with max TTL
    queryManager.addLegacy(ast, 'forever');
    queryManager.flushBatch();

    // Update the query with a larger TTL (should be no-op since already at max)
    queryManager.updateLegacy(ast, MAX_TTL_MS + 1000);
    queryManager.flushBatch();

    // Only one send should happen (the initial add)
    expect(send).toBeCalledTimes(1);
    expect(send).toHaveBeenLastCalledWith([
      'changeDesiredQueries',
      {
        desiredQueriesPatch: [
          {
            op: 'put',
            hash: '12fshk4151m9cn',
            ast: {
              table: 'issues',
              where: undefined,
              orderBy: [['id', 'asc']],
            } satisfies AST,
            ttl: MAX_TTL_MS, // Already at max TTL
          },
        ],
      },
    ]);
  });

  test('updateCustom does not send when TTL is already at max', () => {
    // Add a custom query with max TTL
    const ast: AST = {
      table: 'issue',
    };
    queryManager.addCustom(ast, {name: 'customQuery', args: [1]}, 'forever');
    queryManager.flushBatch();

    // Update the query with a larger TTL (should be no-op since already at max)
    queryManager.updateCustom(
      {name: 'customQuery', args: [1]},
      MAX_TTL_MS + 1000,
    );
    queryManager.flushBatch();

    // Only one send should happen (the initial add)
    expect(send).toBeCalledTimes(1);
    expect(send).toHaveBeenLastCalledWith([
      'changeDesiredQueries',
      {
        desiredQueriesPatch: [
          {
            op: 'put',
            hash: '0c5kpya05ymm4b',
            name: 'customQuery',
            args: [1],
            ttl: MAX_TTL_MS, // Already at max TTL
          },
        ],
      },
    ]);
  });
});

test('Getting the AST of custom query', () => {
  const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
  const maxRecentQueriesSize = 0;
  const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
  const queryManager = new QueryManager(
    lc,
    mutationTracker,
    'client1',
    schema.tables,
    send,
    testClientStore(),
    maxRecentQueriesSize,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );

  const ast: AST = {
    table: 'issue',
  };
  queryManager.addCustom(ast, {name: 'customQuery', args: [1]}, '1m');

  const queryID = hashOfNameAndArgs('customQuery', [1]);
  expect(queryManager.getAST(queryID)).toEqual({
    table: 'issue',
  });
});

// Regression test for https://bugs.rocicorp.dev/p/zero/issue/3796
// A query that is 'got' in the persisted (IndexedDB) state must NOT be reported
// as got/complete until the server has reconciled that state on (re)connect,
// because the query may have been evicted server-side in the meantime.
describe('gotCallback, persisted got is not trusted until authoritative', () => {
  const queryHash = '12fshk4151m9cn';
  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };

  function setup() {
    const experimentalWatch = createExperimentalWatchMock();
    const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
    const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(experimentalWatch),
      0,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalError,
    );
    const watchCallback = experimentalWatch.mock.calls[0][0];
    // Simulate bootstrapping from IndexedDB state S1 in which the query is got.
    watchCallback([
      {
        op: 'add',
        key: toGotQueriesKey(queryHash) as string & IndexKey,
        newValue: 'unused',
      },
    ]);
    return {queryManager, watchCallback};
  }

  test('subscribing before authoritative reports cached, then re-derives', () => {
    const {queryManager} = setup();

    // In the persisted got set, but not yet authoritative -> reported cached,
    // never got.
    const gotCallback = vi.fn<GotCallback>();
    queryManager.addLegacy(ast, 200, gotCallback);
    expect(gotCallback).toBeCalledTimes(1);
    expect(gotCallback).nthCalledWith(1, 'cached');

    // First poke after connect, query is still got, so it is re-derived.
    queryManager.markGotQueriesAuthoritative();
    expect(gotCallback).toBeCalledTimes(2);
    expect(gotCallback).nthCalledWith(2, true);
  });

  test('query evicted before authoritative is never reported got (the race)', () => {
    const {queryManager, watchCallback} = setup();

    const gotCallback = vi.fn<GotCallback>();
    queryManager.addLegacy(ast, 200, gotCallback);
    expect(gotCallback).nthCalledWith(1, 'cached');

    // The catch-up poke (state S2) reveals the query was evicted server-side.
    watchCallback([
      {
        op: 'del',
        key: toGotQueriesKey(queryHash) as string & IndexKey,
        oldValue: 'unused',
      },
    ]);

    // The bug: becoming authoritative must NOT report the evicted query as got
    // (previously the stale persisted got made it 'complete' with empty rows).
    queryManager.markGotQueriesAuthoritative();
    expect(
      gotCallback.mock.calls.slice(1).every(([got]) => got === false),
    ).toBe(true);
    const callsBeforeRefetch = gotCallback.mock.calls.length;

    // When the server re-gets the query (state S3) it is finally reported got.
    watchCallback([
      {
        op: 'add',
        key: toGotQueriesKey(queryHash) as string & IndexKey,
        newValue: 'unused',
      },
    ]);
    expect(gotCallback).toBeCalledTimes(callsBeforeRefetch + 1);
    expect(gotCallback).nthCalledWith(callsBeforeRefetch + 1, true);
  });

  test('disconnect re-gates trust for new subscriptions', () => {
    const {queryManager} = setup();
    queryManager.markGotQueriesAuthoritative();

    // After disconnect the persisted got must not be trusted again until the
    // next connect reconciles it.
    queryManager.clearGotQueriesAuthoritative();

    const gotCallback = vi.fn<GotCallback>();
    queryManager.addLegacy(ast, 200, gotCallback);
    expect(gotCallback).nthCalledWith(1, 'cached');

    queryManager.markGotQueriesAuthoritative();
    expect(gotCallback).nthCalledWith(2, true);
  });
});

// A persisted got key is reported as 'cached' before the server has reconciled
// the got set: the store holds the server-confirmed complete result from a
// previous session. It never counts as got === true; only the first applied
// poke does.
describe('gotCallback, persisted got is cached until authoritative', () => {
  const ast: AST = {
    table: 'issue',
    orderBy: [['id', 'asc']],
  };
  const nameAndArgs = {name: 'issueList', args: [1]};
  const queryHash = hashOfNameAndArgs(nameAndArgs.name, nameAndArgs.args);
  const gotKey = toGotQueriesKey(queryHash) as string & IndexKey;
  const gotAdd = {op: 'add', key: gotKey, newValue: null} as const;

  function setup() {
    const experimentalWatch = createExperimentalWatchMock();
    const send = vi.fn<(msg: ChangeDesiredQueriesMessage) => void>();
    const mutationTracker = new MutationTracker(lc, ackMutations, onFatalError);
    const queryManager = new QueryManager(
      lc,
      mutationTracker,
      'client1',
      schema.tables,
      send,
      testClientStore(experimentalWatch),
      0,
      queryChangeThrottleMs,
      slowMaterializeThreshold,
      onFatalError,
    );
    const watchCallback = experimentalWatch.mock.calls[0][0];
    return {queryManager, watchCallback};
  }

  test('got set loaded after registration: cached, then complete on first poke', () => {
    const {queryManager, watchCallback} = setup();
    const gotCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback);
    expect(gotCallback).nthCalledWith(1, false);

    watchCallback([gotAdd]);
    expect(gotCallback).toBeCalledTimes(2);
    expect(gotCallback).nthCalledWith(2, 'cached');

    queryManager.markGotQueriesAuthoritative();
    expect(gotCallback).toBeCalledTimes(3);
    expect(gotCallback).nthCalledWith(3, true);
  });

  test('got set loaded before registration: cached synchronously at add', () => {
    const {queryManager, watchCallback} = setup();
    watchCallback([gotAdd]);

    const gotCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback);
    expect(gotCallback).toBeCalledTimes(1);
    expect(gotCallback).nthCalledWith(1, 'cached');

    // A second subscriber to the same query sees the same claim.
    const gotCallback2 = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback2);
    expect(gotCallback2).nthCalledWith(1, 'cached');
  });

  test('a got key added by the first poke is confirmed, not cached', () => {
    const {queryManager, watchCallback} = setup();
    const gotCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback);
    expect(gotCallback).nthCalledWith(1, false);

    // Nothing persisted from a previous session.
    watchCallback([]);
    // The first poke of the connection carries the got put; the watch fires
    // while it is applied.
    watchCallback([gotAdd]);
    expect(gotCallback).toBeCalledTimes(1);

    queryManager.markGotQueriesAuthoritative();
    expect(gotCallback).toBeCalledTimes(2);
    expect(gotCallback).nthCalledWith(2, true);
  });

  test('a got key added by another tab is not a cached claim', () => {
    const {queryManager, watchCallback} = setup();
    watchCallback([]);
    const gotCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback);
    watchCallback([gotAdd]);
    expect(gotCallback.mock.calls).toEqual([[false]]);
    // A later registration agrees: the key was not persisted by a previous
    // session, so it is not a claim for anyone until this connection
    // confirms it.
    const gotCallback2 = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback2);
    expect(gotCallback2.mock.calls).toEqual([[false]]);
    queryManager.markGotQueriesAuthoritative();
    expect(gotCallback).nthCalledWith(2, true);
    expect(gotCallback2).nthCalledWith(2, true);
  });

  test('disconnecting before the first poke does not promote live keys', () => {
    const {queryManager, watchCallback} = setup();
    watchCallback([]);
    // Another tab's refresh adds the key while this connection has not yet
    // confirmed the got set.
    watchCallback([gotAdd]);
    queryManager.clearGotQueriesAuthoritative();

    const gotCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback);
    expect(gotCallback.mock.calls).toEqual([[false]]);
    queryManager.markGotQueriesAuthoritative();
    expect(gotCallback).nthCalledWith(2, true);
  });

  test('a subscriber unregistering during dispatch does not skip the next', () => {
    const {queryManager, watchCallback} = setup();
    let remove = () => {};
    const first = vi.fn<GotCallback>(got => {
      if (got === 'cached') {
        remove();
      }
    });
    const second = vi.fn<GotCallback>();
    remove = queryManager.addCustom(ast, nameAndArgs, 200, first);
    queryManager.addCustom(ast, nameAndArgs, 200, second);

    watchCallback([gotAdd]);
    expect(first).nthCalledWith(2, 'cached');
    expect(second).nthCalledWith(2, 'cached');
  });

  test('a throwing subscriber does not starve the others of the same query', () => {
    const {queryManager, watchCallback} = setup();
    const throwing = vi.fn<GotCallback>(got => {
      if (got !== false) {
        throw new Error('listener failed');
      }
    });
    const other = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, throwing);
    queryManager.addCustom(ast, nameAndArgs, 200, other);

    expect(() => watchCallback([gotAdd])).toThrow('listener failed');
    expect(other).nthCalledWith(2, 'cached');

    expect(() => queryManager.markGotQueriesAuthoritative()).toThrow(
      'listener failed',
    );
    expect(other).nthCalledWith(3, true);
  });

  test('a throwing got callback does not leave the persisted diff pending', () => {
    const {queryManager, watchCallback} = setup();
    const throwing = vi.fn<GotCallback>(got => {
      if (got === 'cached') {
        throw new Error('listener failed');
      }
    });
    queryManager.addCustom(ast, nameAndArgs, 200, throwing);
    const other = {name: 'other', args: []};
    const otherKey = toGotQueriesKey(
      hashOfNameAndArgs(other.name, other.args),
    ) as string & IndexKey;
    const otherCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, other, 200, otherCallback);

    // The rest of the persisted diff is still applied before the error
    // surfaces: the other key is a claim too.
    expect(() =>
      watchCallback([gotAdd, {op: 'add', key: otherKey, newValue: null}]),
    ).toThrow('listener failed');
    expect(otherCallback).nthCalledWith(2, 'cached');

    // The next diff is live, not the persisted set.
    const third = {name: 'third', args: []};
    const thirdCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, third, 200, thirdCallback);
    watchCallback([
      {
        op: 'add',
        key: toGotQueriesKey(
          hashOfNameAndArgs(third.name, third.args),
        ) as string & IndexKey,
        newValue: null,
      },
    ]);
    expect(thirdCallback.mock.calls).toEqual([[false]]);
    queryManager.markGotQueriesAuthoritative();
    expect(thirdCallback).nthCalledWith(2, true);
  });

  test('eviction before the first poke reverts cached to not-got', () => {
    const {queryManager, watchCallback} = setup();
    const gotCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback);
    watchCallback([gotAdd]);
    expect(gotCallback).nthCalledWith(2, 'cached');

    // The catch-up poke reveals the query was evicted server-side.
    watchCallback([{op: 'del', key: gotKey, oldValue: null}]);
    expect(gotCallback).toBeCalledTimes(3);
    expect(gotCallback).nthCalledWith(3, false);

    queryManager.markGotQueriesAuthoritative();
    expect(
      gotCallback.mock.calls.slice(2).every(([got]) => got === false),
    ).toBe(true);
  });

  test('once authoritative, a got key is complete, not cached', () => {
    const {queryManager, watchCallback} = setup();
    watchCallback([]);
    queryManager.markGotQueriesAuthoritative();
    const gotCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback);
    watchCallback([gotAdd]);
    expect(gotCallback.mock.calls).toEqual([[false], [true]]);
  });

  test('after disconnect, a new subscription is cached again until reconciled', () => {
    const {queryManager, watchCallback} = setup();
    queryManager.addCustom(ast, nameAndArgs, 200);
    watchCallback([gotAdd]);
    queryManager.markGotQueriesAuthoritative();
    queryManager.clearGotQueriesAuthoritative();

    const gotCallback = vi.fn<GotCallback>();
    queryManager.addCustom(ast, nameAndArgs, 200, gotCallback);
    expect(gotCallback).nthCalledWith(1, 'cached');
    queryManager.markGotQueriesAuthoritative();
    expect(gotCallback).nthCalledWith(2, true);
  });
});

test('sampled update times are weighted by UPDATE_SAMPLE_RATE', () => {
  const queryManager = new QueryManager(
    lc,
    new MutationTracker(lc, ackMutations, onFatalError),
    'client1',
    schema.tables,
    vi.fn(),
    testClientStore(),
    0,
    queryChangeThrottleMs,
    slowMaterializeThreshold,
    onFatalError,
  );

  queryManager.addMetric('query-update-client', 3, 'q1');
  queryManager.addMetric('query-update-client', 5, 'q1');
  queryManager.addMetric('query-materialization-client', 7, 'q1');

  // Each update time stands for UPDATE_SAMPLE_RATE pushes.
  expect(queryManager.metrics['query-update-client'].count()).toBe(
    2 * UPDATE_SAMPLE_RATE,
  );
  expect(
    queryManager.getQueryMetrics('q1')?.['query-update-client'].count(),
  ).toBe(2 * UPDATE_SAMPLE_RATE);
  // Materializations are not sampled.
  expect(queryManager.metrics['query-materialization-client'].count()).toBe(1);
});
