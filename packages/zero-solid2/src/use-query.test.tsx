import {
  createEffect,
  createSignal,
  runWithOwner,
  type Accessor,
  type Element,
  flush,
} from 'solid-js';
import {afterEach, describe, expect, expectTypeOf, test, vi} from 'vitest';
import {
  asQueryInternals,
  assert,
  consume,
  idSymbol,
  must,
  newQuery,
  refCountSymbol,
  type QueryDelegate,
} from '../../zero-solid/src/bindings.ts';
import type {
  QueryResult,
  UseQueryOptions,
} from '../../zero-solid/src/query-result.ts';
import {
  createSchema,
  number,
  relationships,
  string,
  table,
  type CustomMutatorDefs,
  type MaterializeOptions,
  type Query,
  type QueryResultDetails,
  type Schema,
  type TTL,
  type ViewFactory,
  type Zero,
} from '../../zero-solid/src/zero.ts';
import {MemorySource} from '../../zql/src/ivm/memory-source.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeEdit,
} from '../../zql/src/ivm/source.ts';
import {QueryDelegateImpl} from '../../zql/src/query/test/query-delegate.ts';
import {renderHook} from './test/render-hook.tsx';
import {useQuery} from './use-query.ts';
import {ZeroProvider} from './use-zero.ts';

function setupTestEnvironment() {
  const schema = createSchema({
    tables: [
      table('table')
        .columns({
          a: number(),
          b: string(),
        })
        .primaryKey('a'),
    ],
  });
  const ms = new MemorySource(
    schema.tables.table.name,
    schema.tables.table.columns,
    schema.tables.table.primaryKey,
  );
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'a'})));
  consume(ms.push(makeSourceChangeAdd({a: 2, b: 'b'})));

  const queryDelegate = new QueryDelegateImpl({sources: {table: ms}});
  const tableQuery = newQuery(schema, 'table');

  return {ms, tableQuery, queryDelegate, schema};
}

afterEach(() => vi.resetAllMocks());

type C = unknown;

function newMockZero<MD extends CustomMutatorDefs | undefined = undefined>(
  clientID: string,
  queryDelegate: QueryDelegate,
): Zero<Schema, MD, C> {
  function m<TTable extends keyof Schema['tables'] & string, TReturn, T>(
    query: Query<TTable, Schema, TReturn>,
    factoryOrOptions?:
      | ViewFactory<TTable, Schema, TReturn, T>
      | MaterializeOptions,
    maybeOptions?: MaterializeOptions,
  ) {
    const factory =
      typeof factoryOrOptions === 'function' ? factoryOrOptions : undefined;
    const options =
      typeof factoryOrOptions === 'function' ? maybeOptions : factoryOrOptions;
    return queryDelegate.materialize(query, factory, options);
  }
  return {
    clientID,
    materialize: m,
  } as unknown as Zero<Schema, MD, C>;
}

function useQueryWithZeroProvider<
  TTable extends keyof TSchema['tables'] & string,
  TSchema extends Schema,
  TReturn,
  MD extends CustomMutatorDefs | undefined,
  TContext,
>(
  zeroOrZeroSignal:
    | Zero<TSchema, MD, TContext>
    | Accessor<Zero<TSchema, MD, TContext>>,
  querySignal: () => Query<TTable, TSchema, TReturn>,
  options?: UseQueryOptions | Accessor<UseQueryOptions>,
) {
  const isZeroSignal = typeof zeroOrZeroSignal === 'function';
  const MockZeroProvider = (props: {children: Element}) => (
    <ZeroProvider zero={isZeroSignal ? zeroOrZeroSignal() : zeroOrZeroSignal}>
      {props.children}
    </ZeroProvider>
  );
  // Use wrapper function to avoid TypeScript overload resolution issues with renderHook
  type QuerySignal = Accessor<Query<TTable, TSchema, TReturn>>;
  type Options = UseQueryOptions | Accessor<UseQueryOptions> | undefined;
  type Result = QueryResult<TReturn>;
  return renderHook(
    (q: QuerySignal, opts: Options) => useQuery(q, opts) as Result,
    {
      initialProps: [querySignal, options],
      wrapper: MockZeroProvider,
    },
  );
}

test('useQuery', async () => {
  const {ms, tableQuery, queryDelegate} = setupTestEnvironment();
  const querySignal = vi.fn(() => tableQuery);

  const zero = newMockZero('useQuery-id', queryDelegate);
  const {
    result: [rows, resultType],
  } = useQueryWithZeroProvider(zero, querySignal);

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
  ]);
  expect(resultType()).toEqual({type: 'unknown'});

  must(queryDelegate.gotCallbacks[0])(true);
  await Promise.resolve();
  flush();

  consume(ms.push(makeSourceChangeAdd({a: 3, b: 'c'})));
  queryDelegate.commit();
  flush();

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
    {a: 3, b: 'c', [refCountSymbol]: 1, [idSymbol]: '3'},
  ]);
  expect(resultType()).toEqual({type: 'complete'});
});

test('useQuery with ttl', () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const [ttl, setTTL] = createSignal<TTL>('1m');

  const addServerQuerySpy = vi.spyOn(queryDelegate, 'addServerQuery');
  const updateServerQuerySpy = vi.spyOn(queryDelegate, 'updateServerQuery');

  const querySignal = vi.fn(() => tableQuery);

  const zero = newMockZero('useQuery-with-ttl-id', queryDelegate);
  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');

  useQueryWithZeroProvider(zero, querySignal, () => ({
    ttl: ttl(),
  }));

  expect(querySignal).toHaveBeenCalledTimes(1);
  expect(addServerQuerySpy).toHaveBeenCalledTimes(1);
  expect(updateServerQuerySpy).toHaveBeenCalledTimes(0);

  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][0]).toBe(tableQuery);

  addServerQuerySpy.mockClear();
  materializeSpy.mockClear();

  setTTL('10m');
  flush();
  expect(addServerQuerySpy).toHaveBeenCalledTimes(0);
  expect(updateServerQuerySpy).toHaveBeenCalledExactlyOnceWith(
    {
      table: 'table',
    },
    '10m',
  );
  expect(materializeSpy).toHaveBeenCalledTimes(0);
});

test('a view materialized after a ttl change uses the current ttl', () => {
  // The ttl the hook starts with is read once. A view built later -- because
  // the query changed -- must still be materialized with whatever ttl is in
  // effect by then, not the one the hook happened to start with.
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const [ttl, setTTL] = createSignal<TTL>('1m');
  const [query, setQuery] = createSignal(tableQuery);

  const zero = newMockZero('solid-ttl-on-rematerialize', queryDelegate);
  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');

  useQueryWithZeroProvider(
    zero,
    () => query(),
    () => ({ttl: ttl()}),
  );

  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][2]).toEqual({ttl: '1m'});

  // Changing the ttl updates the live view rather than building a new one.
  setTTL('10m');
  flush();
  expect(materializeSpy).toHaveBeenCalledTimes(1);

  // Changing the query does build a new one, which must carry '10m'.
  setQuery(() => tableQuery.where('a', 1));
  flush();
  expect(materializeSpy).toHaveBeenCalledTimes(2);
  expect(materializeSpy.mock.calls[1][2]).toEqual({ttl: '10m'});
});

test('useQuery gets an error', async () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const querySignal = vi.fn(() => tableQuery);

  const zero = newMockZero('useQuery-id', queryDelegate);
  const {
    result: [rows, resultType],
  } = useQueryWithZeroProvider(zero, querySignal);

  const lastRows = rows();

  const expectedRows = [
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
    {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
  ];
  expect(rows()).toEqual(expectedRows);
  expect(resultType()).toEqual({type: 'unknown'});

  must(queryDelegate.gotCallbacks[0])(true, {
    id: 'q1',
    message: 'Something went wrong',
    details: {something: 'went wrong'},
    error: 'app',
    name: 'TestQuery',
  });
  // fails with `waitUntil`  which boggles the mind
  // useQuery gets an error 1007ms
  //  → Timed out in waitUntil!
  await new Promise(r => setTimeout(r, 0));
  flush();

  const r = resultType();
  assert(r.type === 'error', 'Expected result type to be error');
  expect(r.error).toEqual({
    message: 'Something went wrong',
    details: {something: 'went wrong'},
    type: 'app',
  });
  // same rows, no recomputation of the view
  expect(rows()).toBe(lastRows);

  r.refetch();

  flush();
  expect(resultType()).toEqual({type: 'unknown'});
  expect(rows()).toEqual(expectedRows);
  must(queryDelegate.gotCallbacks[1])(true);
  await new Promise(r => setTimeout(r, 0));
  flush();
  expect(resultType()).toEqual({type: 'complete'});
});

test('useQuery query deps change', async () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();

  const [a, setA] = createSignal(1);
  const querySignal = () => tableQuery.where('a', a());

  const zero = newMockZero('useQuery-deps-change-id', queryDelegate);
  const renderHookResult = useQueryWithZeroProvider(zero, querySignal);

  const [rows, resultDetails] = renderHookResult.result;

  const rowLog: unknown[] = [];
  const resultDetailsLog: unknown[] = [];
  const resetLogs = () => {
    rowLog.length = 0;
    resultDetailsLog.length = 0;
  };

  runWithOwner(renderHookResult.owner, () => {
    createEffect(
      () => [...rows()],
      v => {
        rowLog.push(v);
      },
    );
    createEffect(
      () => ({...resultDetails()}),
      v => {
        resultDetailsLog.push(v);
      },
    );
  });
  flush();

  expect(rowLog).toEqual([
    [{a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'}],
  ]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(rowLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
  resetLogs();

  setA(2);
  flush();
  expect(rowLog).toEqual([
    [{a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'}],
  ]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(rowLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
});

test('useQuery query deps change, reconcile minimizes reactive updates', async () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();

  const [querySignal, setQuery] = createSignal<typeof tableQuery>(
    tableQuery.where('a', 1),
  );

  const zero = newMockZero('useQuery-deps-change-id-min', queryDelegate);
  const renderHookResult = useQueryWithZeroProvider(zero, querySignal);

  const [rows, resultDetails] = renderHookResult.result;

  const row0Log: unknown[] = [];
  const row1Log: unknown[] = [];
  const resultDetailsLog: unknown[] = [];
  const resetLogs = () => {
    row0Log.length = 0;
    row1Log.length = 0;
    resultDetailsLog.length = 0;
  };

  runWithOwner(renderHookResult.owner, () => {
    createEffect(
      () => rows()[0],
      v => {
        row0Log.push(v);
      },
    );
    createEffect(
      () => rows()[1],
      v => {
        row1Log.push(v);
      },
    );
    createEffect(
      () => ({...resultDetails()}),
      v => {
        resultDetailsLog.push(v);
      },
    );
  });
  flush();

  expect(row0Log).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);
  expect(row1Log).toEqual([undefined]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(row0Log).toEqual([]);
  expect(row1Log).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
  resetLogs();

  setQuery(tableQuery.where(({or, cmp}) => or(cmp('a', 1), cmp('a', 10))));
  flush();
  expect(row0Log).toEqual([]);
  expect(row1Log).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(row0Log).toEqual([]);
  expect(row1Log).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
  resetLogs();

  setQuery(tableQuery.where(({or, cmp}) => or(cmp('a', 1), cmp('a', 2))));
  flush();
  expect(row0Log).toEqual([]);
  expect(row1Log).toEqual([
    {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
  ]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(row0Log).toEqual([]);
  expect(row1Log).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
});

test('useQuery query deps change, reconcile minimizes reactive updates, tree', async () => {
  const issue = table('issue')
    .columns({
      id: string(),
    })
    .primaryKey('id');
  const comment = table('comment')
    .columns({
      id: string(),
      issueID: string(),
    })
    .primaryKey('id');
  const schema = createSchema({
    tables: [issue, comment],
    relationships: [
      relationships(issue, connect => ({
        comments: connect.many({
          sourceField: ['id'],
          destField: ['issueID'],
          destSchema: comment,
        }),
      })),
    ],
  });
  const issueSource = new MemorySource(
    schema.tables.issue.name,
    schema.tables.issue.columns,
    schema.tables.issue.primaryKey,
  );
  const commentSource = new MemorySource(
    schema.tables.comment.name,
    schema.tables.comment.columns,
    schema.tables.comment.primaryKey,
  );
  consume(issueSource.push(makeSourceChangeAdd({id: 'i1'})));
  consume(issueSource.push(makeSourceChangeAdd({id: 'i2'})));
  consume(commentSource.push(makeSourceChangeAdd({id: 'c1', issueID: 'i1'})));
  consume(commentSource.push(makeSourceChangeAdd({id: 'c2', issueID: 'i1'})));

  const queryDelegate = new QueryDelegateImpl({
    sources: {issue: issueSource, comment: commentSource},
  });
  const issueQuery = newQuery(schema, 'issue');

  const [querySignal, setQuery] = createSignal<
    ReturnType<typeof issueQuery.related<'comments'>>
  >(issueQuery.where('id', 'i1').related('comments'));

  const zero = newMockZero('useQuery-deps-change-id-min-tree', queryDelegate);
  const renderHookResult = useQueryWithZeroProvider(zero, querySignal);

  const [rows, resultDetails] = renderHookResult.result;

  expect(rows()).toMatchInlineSnapshot(`
    [
      {
        "comments": [
          {
            "id": "c1",
            "issueID": "i1",
            Symbol(rc): 1,
            Symbol(id): ""c1"",
          },
          {
            "id": "c2",
            "issueID": "i1",
            Symbol(rc): 1,
            Symbol(id): ""c2"",
          },
        ],
        "id": "i1",
        Symbol(rc): 1,
        Symbol(id): ""i1"",
      },
    ]
  `);

  const row0IDLog: unknown[] = [];
  const row1IDLog: unknown[] = [];
  const row00IDLog: unknown[] = [];
  const row01IDLog: unknown[] = [];
  const resultDetailsLog: unknown[] = [];
  const resetLogs = () => {
    row0IDLog.length = 0;
    row1IDLog.length = 0;
    row00IDLog.length = 0;
    row01IDLog.length = 0;
    resultDetailsLog.length = 0;
  };

  runWithOwner(renderHookResult.owner, () => {
    createEffect(
      () => rows()[0]?.id,
      v => {
        row0IDLog.push(v);
      },
    );
    createEffect(
      () => rows()[1]?.id,
      v => {
        row1IDLog.push(v);
      },
    );
    createEffect(
      () => rows()[0]?.['comments']?.[0]?.id,
      v => {
        row00IDLog.push(v);
      },
    );
    createEffect(
      () => rows()[0]?.['comments']?.[1]?.id,
      v => {
        row01IDLog.push(v);
      },
    );
    createEffect(
      () => ({...resultDetails()}),
      v => {
        resultDetailsLog.push(v);
      },
    );
  });
  flush();

  expect(row0IDLog).toEqual(['i1']);
  expect(row1IDLog).toEqual([undefined]);
  expect(row00IDLog).toEqual(['c1']);
  expect(row01IDLog).toEqual(['c2']);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual([]);
  expect(row00IDLog).toEqual([]);
  expect(row01IDLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
  resetLogs();

  setQuery(
    issueQuery
      .where(({or, cmp}) => or(cmp('id', 'i1'), cmp('id', 'i10')))
      .related('comments'),
  );
  flush();
  expect(rows()).toMatchInlineSnapshot(`
    [
      {
        "comments": [
          {
            "id": "c1",
            "issueID": "i1",
            Symbol(rc): 1,
            Symbol(id): ""c1"",
          },
          {
            "id": "c2",
            "issueID": "i1",
            Symbol(rc): 1,
            Symbol(id): ""c2"",
          },
        ],
        "id": "i1",
        Symbol(rc): 1,
        Symbol(id): ""i1"",
      },
    ]
  `);

  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual([]);
  expect(row00IDLog).toEqual([]);
  expect(row01IDLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual([]);
  expect(row00IDLog).toEqual([]);
  expect(row01IDLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
  resetLogs();

  setQuery(
    issueQuery
      .where(({or, cmp}) => or(cmp('id', 'i1'), cmp('id', 'i2')))
      .related('comments'),
  );
  flush();
  expect(rows()).toMatchInlineSnapshot(`
    [
      {
        "comments": [
          {
            "id": "c1",
            "issueID": "i1",
            Symbol(rc): 1,
            Symbol(id): ""c1"",
          },
          {
            "id": "c2",
            "issueID": "i1",
            Symbol(rc): 1,
            Symbol(id): ""c2"",
          },
        ],
        "id": "i1",
        Symbol(rc): 1,
        Symbol(id): ""i1"",
      },
      {
        "comments": [],
        "id": "i2",
        Symbol(rc): 1,
        Symbol(id): ""i2"",
      },
    ]
  `);
  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual(['i2']);
  expect(row00IDLog).toEqual([]);
  expect(row01IDLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
  resetLogs();

  setQuery(
    issueQuery
      .where(({or, cmp}) => or(cmp('id', 'i1'), cmp('id', 'i2')))
      .related('comments', q => q.where('id', 'c1')),
  );
  flush();
  expect(rows()).toMatchInlineSnapshot(`
    [
      {
        "comments": [
          {
            "id": "c1",
            "issueID": "i1",
            Symbol(rc): 1,
            Symbol(id): ""c1"",
          },
        ],
        "id": "i1",
        Symbol(rc): 1,
        Symbol(id): ""i1"",
      },
      {
        "comments": [],
        "id": "i2",
        Symbol(rc): 1,
        Symbol(id): ""i2"",
      },
    ]
  `);
  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual([]);
  expect(row00IDLog).toEqual([]);
  expect(row01IDLog).toEqual([undefined]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);

  resetLogs();

  setQuery(
    issueQuery
      .where(({or, cmp}) => or(cmp('id', 'i1'), cmp('id', 'i2')))
      .related('comments', q => q.where('id', 'c2')),
  );
  flush();
  expect(rows()).toMatchInlineSnapshot(`
    [
      {
        "comments": [
          {
            "id": "c2",
            "issueID": "i1",
            Symbol(rc): 1,
            Symbol(id): ""c2"",
          },
        ],
        "id": "i1",
        Symbol(rc): 1,
        Symbol(id): ""i1"",
      },
      {
        "comments": [],
        "id": "i2",
        Symbol(rc): 1,
        Symbol(id): ""i2"",
      },
    ]
  `);
  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual([]);
  expect(row00IDLog).toEqual(['c2']);
  expect(row01IDLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'unknown'}]);
  resetLogs();

  queryDelegate.gotCallbacks.forEach(cb => cb?.(true));
  await Promise.resolve();
  flush();

  expect(row0IDLog).toEqual([]);
  expect(row1IDLog).toEqual([]);
  expect(resultDetailsLog).toEqual([{type: 'complete'}]);
});

test('useQuery query deps change, driven from an effect', () => {
  const {ms, tableQuery, queryDelegate} = setupTestEnvironment();

  const [a, setA] = createSignal(1);
  const querySignal = () => tableQuery.where('a', a());

  const zero = newMockZero('useQuery-deps-change-testEffect-id', queryDelegate);
  const renderHookResult = useQueryWithZeroProvider(zero, querySignal);

  const [rows] = renderHookResult.result;

  return new Promise<void>(done => {
    let run = 0;
    runWithOwner(renderHookResult.owner, () =>
      createEffect(
        () => rows().map(row => ({...row})),
        current => {
          if (run === 0) {
            expect(current).toEqual([
              {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
            ]);
            consume(
              ms.push(makeSourceChangeEdit({a: 1, b: 'a2'}, {a: 1, b: 'a'})),
            );
            queryDelegate.commit();
          } else if (run === 1) {
            expect(current).toEqual([
              {a: 1, b: 'a2', [refCountSymbol]: 1, [idSymbol]: '1'},
            ]);
            setA(2);
          } else if (run === 2) {
            expect(current).toEqual([
              {a: 2, b: 'b', [refCountSymbol]: 1, [idSymbol]: '2'},
            ]);
            done();
          }
          run++;
        },
      ),
    );
  });
});

test('useQuery ttl dep changed', () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const query = tableQuery.where('a', 1);
  const querySignal = () => query;

  const [options, setOptions] = createSignal<UseQueryOptions>({ttl: '1d'});

  const clientID = 'useQuery ttl dep changed';
  const zero = newMockZero(clientID, queryDelegate);
  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');

  const {
    result: [rows],
  } = useQueryWithZeroProvider(zero, querySignal, options);

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);

  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][0]).toBe(query);

  const view = materializeSpy.mock.results[0].value;
  const destroySpy = vi.spyOn(view, 'destroy');
  const updateTTLSpy = vi.spyOn(view, 'updateTTL');

  expect(destroySpy).toHaveBeenCalledTimes(0);
  expect(updateTTLSpy).toHaveBeenCalledTimes(0);

  setOptions({ttl: '2d'});
  flush();

  expect(destroySpy).toHaveBeenCalledTimes(0);
  expect(updateTTLSpy).toHaveBeenCalledExactlyOnceWith('2d');
});

test('useQuery view disposed when owner cleaned up', () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const query = tableQuery.where('a', 1);
  const querySignal = () => query;

  const clientID = 'useQuery-view-disposed-when-owner-cleaned-up';
  const zero = newMockZero(clientID, queryDelegate);
  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');
  const {
    result: [rows],
    cleanup,
  } = useQueryWithZeroProvider(zero, querySignal);

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);

  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][0]).toBe(query);

  const view = materializeSpy.mock.results[0].value;
  const destroySpy = vi.spyOn(view, 'destroy');

  expect(destroySpy).toHaveBeenCalledTimes(0);

  cleanup();

  expect(destroySpy).toHaveBeenCalledTimes(1);
});

test('useQuery view disposed when zero instance changes, new view created', () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const query = tableQuery.where('a', 1);
  const querySignal = () => query;

  const clientID =
    'useQuery view disposed when zero instance changes, new view created';
  const mockZero0 = newMockZero(clientID, queryDelegate);
  const mockZero0MaterializeSpy = vi.spyOn(queryDelegate, 'materialize');
  const [zero, setZero] = createSignal(mockZero0);
  const {
    result: [rows],
  } = useQueryWithZeroProvider(zero, querySignal);

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);

  expect(mockZero0MaterializeSpy).toHaveBeenCalledTimes(1);

  const view = mockZero0MaterializeSpy.mock.results[0].value;
  const destroySpy = vi.spyOn(view, 'destroy');

  expect(destroySpy).toHaveBeenCalledTimes(0);

  setZero(mockZero0);
  flush();

  expect(destroySpy).toHaveBeenCalledTimes(0);
  expect(mockZero0MaterializeSpy).toHaveBeenCalledTimes(1);

  const mockZero1 = newMockZero(clientID + '1', queryDelegate);

  setZero(mockZero1);
  flush();

  expect(destroySpy).toHaveBeenCalledTimes(1);
  // In Vitest 4, spyOn on an already spied method returns the same spy,
  // so we check the total call count increased by 1 (from 1 to 2)
  expect(mockZero0MaterializeSpy).toHaveBeenCalledTimes(2);
});

test('useQuery view disposed when query changes and new view is created', () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const queries = [
    tableQuery.where('a', 1),
    tableQuery.where('a', 2),
    tableQuery.where('a', 3),
  ];
  const [queryIndex, setQueryIndex] = createSignal(0);
  const querySignal = () => queries[queryIndex()];

  const clientID = 'useQuery-view-disposed-when-owner-cleaned-up';
  const zero = newMockZero(clientID, queryDelegate);
  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');
  const {
    result: [rows],
    cleanup,
  } = useQueryWithZeroProvider(zero, querySignal);

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);

  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][0]).toBe(queries[0]);

  const view0 = materializeSpy.mock.results[0].value;
  const destroy0Spy = vi.spyOn(view0, 'destroy');

  expect(destroy0Spy).toHaveBeenCalledTimes(0);

  setQueryIndex(1);
  flush();

  expect(destroy0Spy).toHaveBeenCalledTimes(1);

  expect(materializeSpy).toHaveBeenCalledTimes(2);
  expect(materializeSpy.mock.calls[0][0]).toBe(queries[0]);
  expect(materializeSpy.mock.calls[1][0]).toBe(queries[1]);

  const view1 = materializeSpy.mock.results[1].value;
  const destroy1Spy = vi.spyOn(view1, 'destroy');

  expect(destroy1Spy).toHaveBeenCalledTimes(0);

  setQueryIndex(2);
  flush();

  expect(destroy0Spy).toHaveBeenCalledTimes(1);
  expect(destroy1Spy).toHaveBeenCalledTimes(1);

  expect(materializeSpy).toHaveBeenCalledTimes(3);
  expect(materializeSpy.mock.calls[0][0]).toBe(queries[0]);
  expect(materializeSpy.mock.calls[1][0]).toBe(queries[1]);
  expect(materializeSpy.mock.calls[2][0]).toBe(queries[2]);

  const view2 = materializeSpy.mock.results[2].value;
  const destroy2Spy = vi.spyOn(view2, 'destroy');

  expect(destroy2Spy).toHaveBeenCalledTimes(0);

  cleanup();

  expect(destroy0Spy).toHaveBeenCalledTimes(1);
  expect(destroy1Spy).toHaveBeenCalledTimes(1);
  expect(destroy2Spy).toHaveBeenCalledTimes(1);
});

test('useQuery when ZeroProvider is used, view is reused if query instance changes as long as hash does not change', () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const queries = [tableQuery.where('a', 1), tableQuery.where('a', 1)];
  const [queryIndex, setQueryIndex] = createSignal(0);
  const querySignal = () => queries[queryIndex()];

  const clientID =
    'useQuery when ZeroProvider is used, view is reused if query instance changes as long as hash does not change';
  const zero = newMockZero(clientID, queryDelegate);
  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');
  const {
    result: [rows],
    cleanup,
  } = useQueryWithZeroProvider(zero, querySignal);

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);

  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][0]).toBe(queries[0]);

  const view0 = materializeSpy.mock.results[0].value;
  const destroy0Spy = vi.spyOn(view0, 'destroy');

  expect(destroy0Spy).toHaveBeenCalledTimes(0);

  setQueryIndex(1);
  flush();

  expect(destroy0Spy).toHaveBeenCalledTimes(0);

  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][0]).toBe(queries[0]);

  cleanup();

  expect(destroy0Spy).toHaveBeenCalledTimes(1);
});

test('useQuery plural and singular with same hash create different views', () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  // After the zql hash revert, .one() and .limit(1) produce the same AST hash
  // because the singular flag is no longer included in the zql-level hash.
  const pluralQuery = tableQuery.where('a', 1).limit(1);
  const singularQuery = tableQuery.where('a', 1).one();
  expect(asQueryInternals(pluralQuery).ast).toEqual(
    asQueryInternals(singularQuery).ast,
  );
  expect(asQueryInternals(pluralQuery).hash()).not.toBe(
    asQueryInternals(singularQuery).hash(),
  );

  type AnyQuery = typeof pluralQuery | typeof singularQuery;
  const [querySignal, setQuery] = createSignal<AnyQuery>(pluralQuery);

  const clientID = 'useQuery-plural-singular-different-views';
  const zero = newMockZero(clientID, queryDelegate);
  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');
  const {
    result: [rows],
  } = useQueryWithZeroProvider(zero, querySignal as () => typeof pluralQuery);

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);
  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][0]).toBe(pluralQuery);

  const view0 = materializeSpy.mock.results[0].value;
  const destroy0Spy = vi.spyOn(view0, 'destroy');

  // Switch to singular — hash changes because singular flag is included in
  // the view hash even though the underlying zql hash is the same.
  setQuery(singularQuery as unknown as AnyQuery);
  flush();

  expect(destroy0Spy).toHaveBeenCalledTimes(1);
  expect(materializeSpy).toHaveBeenCalledTimes(2);
  expect(materializeSpy.mock.calls[1][0]).toBe(singularQuery);
});

test('useQuery nested one() and limit(1) with same hash create different views', () => {
  const issue = table('issue').columns({id: string()}).primaryKey('id');
  const comment = table('comment')
    .columns({id: string(), issueID: string()})
    .primaryKey('id');
  const schema = createSchema({
    tables: [issue, comment],
    relationships: [
      relationships(issue, connect => ({
        comments: connect.many({
          sourceField: ['id'],
          destField: ['issueID'],
          destSchema: comment,
        }),
      })),
    ],
  });
  const issueSource = new MemorySource(
    schema.tables.issue.name,
    schema.tables.issue.columns,
    schema.tables.issue.primaryKey,
  );
  const commentSource = new MemorySource(
    schema.tables.comment.name,
    schema.tables.comment.columns,
    schema.tables.comment.primaryKey,
  );
  consume(issueSource.push(makeSourceChangeAdd({id: 'i1'})));
  consume(commentSource.push(makeSourceChangeAdd({id: 'c1', issueID: 'i1'})));
  const queryDelegate = new QueryDelegateImpl({
    sources: {issue: issueSource, comment: commentSource},
  });
  const issueQuery = newQuery(schema, 'issue');

  // one() and limit(1) on a *nested* relationship produce the same AST
  // because the singular flag lives only in the format, not the AST. The view
  // hash must therefore fold the whole format (including nested relationships),
  // not just the top-level singular flag.
  const pluralRel = issueQuery
    .where('id', 'i1')
    .related('comments', q => q.limit(1));
  const singularRel = issueQuery
    .where('id', 'i1')
    .related('comments', q => q.one());
  expect(asQueryInternals(pluralRel).ast).toEqual(
    asQueryInternals(singularRel).ast,
  );
  expect(asQueryInternals(pluralRel).hash()).not.toBe(
    asQueryInternals(singularRel).hash(),
  );

  type AnyQuery = typeof pluralRel | typeof singularRel;
  const [querySignal, setQuery] = createSignal<AnyQuery>(pluralRel);

  const zero = newMockZero('useQuery-nested-one-limit', queryDelegate);
  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');
  useQueryWithZeroProvider(zero, querySignal as () => typeof pluralRel);

  expect(materializeSpy).toHaveBeenCalledTimes(1);
  expect(materializeSpy.mock.calls[0][0]).toBe(pluralRel);

  const view0 = materializeSpy.mock.results[0].value;
  const destroy0Spy = vi.spyOn(view0, 'destroy');

  // Switch to the singular relationship — the view hash must change even though
  // the underlying AST hash is identical.
  setQuery(singularRel as unknown as AnyQuery);
  flush();

  expect(destroy0Spy).toHaveBeenCalledTimes(1);
  expect(materializeSpy).toHaveBeenCalledTimes(2);
  expect(materializeSpy.mock.calls[1][0]).toBe(singularRel);
});

test('useQuery same query for different clientIDs creates different views', () => {
  const {tableQuery, queryDelegate} = setupTestEnvironment();
  const query = tableQuery.where('a', 1);
  const querySignal = () => query;

  const zero0 = newMockZero('client-a', queryDelegate);
  const zero1 = newMockZero('client-b', queryDelegate);
  const [zeroSignal, setZero] = createSignal(zero0);

  const materializeSpy = vi.spyOn(queryDelegate, 'materialize');
  const {
    result: [rows],
  } = useQueryWithZeroProvider(zeroSignal, querySignal);

  expect(rows()).toEqual([
    {a: 1, b: 'a', [refCountSymbol]: 1, [idSymbol]: '1'},
  ]);
  expect(materializeSpy).toHaveBeenCalledTimes(1);

  const view0 = materializeSpy.mock.results[0].value;
  const destroy0Spy = vi.spyOn(view0, 'destroy');

  // Switching to a different Zero instance with a different clientID
  // must create a new view because clientID is now part of the hash.
  setZero(zero1);
  flush();

  expect(destroy0Spy).toHaveBeenCalledTimes(1);
  expect(materializeSpy).toHaveBeenCalledTimes(2);
});

test('useQuery when ZeroProvider is not-used, view is not-reused if query instance changes even if hash does not change', () => {
  const {tableQuery} = setupTestEnvironment();
  const queries = [tableQuery.where('a', 1), tableQuery.where('a', 1)];
  const [queryIndex] = createSignal(0);
  const querySignal = () => queries[queryIndex()];

  expect(() => {
    renderHook((q: typeof querySignal) => useQuery(q), {
      initialProps: [querySignal],
    });
  }).toThrow('useZero must be used within a ZeroProvider');
});

describe('maybe queries', () => {
  // Shared queries and type for maybe query tests
  const {tableQuery: pluralQuery, queryDelegate} = setupTestEnvironment();
  const singularQuery = pluralQuery.one();
  type Row = {readonly a: number; readonly b: string};

  test('plural maybe query (truthy at runtime) returns typed data', () => {
    const zero = newMockZero('maybe-plural-truthy', queryDelegate);
    const materializeSpy = vi.spyOn(queryDelegate, 'materialize');

    const MockZeroProvider = (props: {children: Element}) => (
      <ZeroProvider zero={zero}>{props.children}</ZeroProvider>
    );

    const maybeQuery = pluralQuery as typeof pluralQuery | null;
    const {result} = renderHook(
      () => {
        // Non-maybe query returns Row[] (no undefined)
        const [nonMaybeData] = useQuery(() => pluralQuery);
        expectTypeOf(nonMaybeData).returns.toMatchTypeOf<readonly Row[]>();

        // Maybe query returns Row[] | undefined
        return useQuery(() => maybeQuery);
      },
      {wrapper: MockZeroProvider},
    );

    const [data, details] = result;

    expectTypeOf(data()).toMatchTypeOf<readonly Row[] | undefined>();
    expectTypeOf(details()).toMatchTypeOf<QueryResultDetails>();

    expect(materializeSpy).toHaveBeenCalled();
  });

  test('plural maybe query (falsy at runtime) returns undefined', () => {
    const zero = newMockZero('maybe-plural-falsy', queryDelegate);
    const materializeSpy = vi.spyOn(queryDelegate, 'materialize');

    const MockZeroProvider = (props: {children: Element}) => (
      <ZeroProvider zero={zero}>{props.children}</ZeroProvider>
    );

    const maybeQuery = null as typeof pluralQuery | null;
    const {result} = renderHook(() => useQuery(() => maybeQuery), {
      wrapper: MockZeroProvider,
    });

    const [data, details] = result;

    // Type assertions: plural maybe query returns Row[] | undefined
    expectTypeOf(data()).toMatchTypeOf<readonly Row[] | undefined>();
    expectTypeOf(details()).toMatchTypeOf<QueryResultDetails>();

    expect(data()).toBe(undefined);
    expect(details()).toEqual({type: 'unknown'});
    expect(materializeSpy).not.toHaveBeenCalled();
  });

  test('singular maybe query (truthy at runtime) returns typed data', () => {
    const zero = newMockZero('maybe-singular-truthy', queryDelegate);
    const materializeSpy = vi.spyOn(queryDelegate, 'materialize');

    const MockZeroProvider = (props: {children: Element}) => (
      <ZeroProvider zero={zero}>{props.children}</ZeroProvider>
    );

    const maybeQuery = singularQuery as typeof singularQuery | null;
    const {result} = renderHook(
      () => {
        // Non-maybe singular query returns Row | undefined (undefined for no result, not disabled)
        const [nonMaybeData] = useQuery(() => singularQuery);
        expectTypeOf(nonMaybeData).returns.toMatchTypeOf<Row | undefined>();

        // Maybe singular query also returns Row | undefined
        return useQuery(() => maybeQuery);
      },
      {wrapper: MockZeroProvider},
    );

    const [data, details] = result;

    // Type assertions: singular maybe query returns Row | undefined
    expectTypeOf(data()).toMatchTypeOf<Row | undefined>();
    expectTypeOf(details()).toMatchTypeOf<QueryResultDetails>();

    expect(materializeSpy).toHaveBeenCalled();
  });

  test('singular maybe query (falsy at runtime) returns undefined', () => {
    const zero = newMockZero('maybe-singular-falsy', queryDelegate);
    const materializeSpy = vi.spyOn(queryDelegate, 'materialize');

    const MockZeroProvider = (props: {children: Element}) => (
      <ZeroProvider zero={zero}>{props.children}</ZeroProvider>
    );

    const maybeQuery = null as typeof singularQuery | null;
    const {result} = renderHook(() => useQuery(() => maybeQuery), {
      wrapper: MockZeroProvider,
    });

    const [data, details] = result;

    // Type assertions: singular maybe query returns Row | undefined
    expectTypeOf(data()).toMatchTypeOf<Row | undefined>();
    expectTypeOf(details()).toMatchTypeOf<QueryResultDetails>();

    expect(data()).toBe(undefined);
    expect(details()).toEqual({type: 'unknown'});
    expect(materializeSpy).not.toHaveBeenCalled();
  });

  // These tests verify that transitioning between truthy/falsy queries
  // properly resets the data to undefined when the query becomes falsy.

  test('query transitioning from truthy to falsy resets data to undefined', () => {
    const zero = newMockZero('maybe-transition-truthy-to-falsy', queryDelegate);

    const MockZeroProvider = (props: {children: Element}) => (
      <ZeroProvider zero={zero}>{props.children}</ZeroProvider>
    );

    const [enabled, setEnabled] = createSignal(true);
    const {result} = renderHook(
      () => useQuery(() => enabled() && pluralQuery),
      {wrapper: MockZeroProvider},
    );

    const [data] = result;

    // Initially enabled - should have data
    expect(data()).not.toBe(undefined);
    expect(Array.isArray(data())).toBe(true);

    // Disable the query - data should become undefined
    setEnabled(false);
    flush();
    expect(data()).toBe(undefined);
  });

  test('singular query transitioning from truthy to falsy resets data to undefined', () => {
    const zero = newMockZero('maybe-singular-transition', queryDelegate);

    const MockZeroProvider = (props: {children: Element}) => (
      <ZeroProvider zero={zero}>{props.children}</ZeroProvider>
    );

    const [enabled, setEnabled] = createSignal(true);
    const {result} = renderHook(
      () => useQuery(() => enabled() && singularQuery),
      {wrapper: MockZeroProvider},
    );

    const [data] = result;

    // Initially enabled - should have data (or undefined if no match, but not because disabled)
    // The key is that after disabling, it MUST be undefined
    const initialData = data();

    // Disable the query - data should become undefined
    setEnabled(false);
    flush();
    expect(data()).toBe(undefined);

    // Re-enable - should get data back
    setEnabled(true);
    flush();
    // Data should be restored (same as initial)
    expect(data()).toEqual(initialData);
  });
});
