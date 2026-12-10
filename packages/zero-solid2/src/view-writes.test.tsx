// Found by running zbugs on these bindings: a transaction that moves rows
// within an array (removing a row shifts the rows after it down, inserting one
// shifts them up) lost rows, and the next change to a lost row failed with
// "node does not exist". See the comment in view-store.ts for the cause.
import {createMemo, createRoot, flush, snapshot} from 'solid-js';
import {expect, test} from 'vitest';
import {
  consume,
  newQuery,
  type QueryDelegate,
} from '../../zero-solid/src/bindings.ts';
import type {ViewStore} from '../../zero-solid/src/solid-view.ts';
import {
  createSchema,
  number,
  string,
  table,
  type Schema,
  type Zero,
} from '../../zero-solid/src/zero.ts';
import {MemorySource} from '../../zql/src/ivm/memory-source.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeEdit,
  makeSourceChangeRemove,
} from '../../zql/src/ivm/source.ts';
import {QueryDelegateImpl} from '../../zql/src/query/test/query-delegate.ts';
import {renderHook} from './test/render-hook.tsx';
import {useQuery} from './use-query.ts';
import {ZeroProvider} from './use-zero.ts';
import {createViewState} from './view-store.ts';

function setupQuery(orderBy?: 'b') {
  const schema = createSchema({
    tables: [
      table('table').columns({a: number(), b: string()}).primaryKey('a'),
    ],
  });
  const ms = new MemorySource(
    schema.tables.table.name,
    schema.tables.table.columns,
    schema.tables.table.primaryKey,
  );
  consume(ms.push(makeSourceChangeAdd({a: 1, b: 'one'})));
  consume(ms.push(makeSourceChangeAdd({a: 2, b: 'two'})));
  const queryDelegate = new QueryDelegateImpl({sources: {table: ms}});
  const all = newQuery(schema, 'table');
  const query = orderBy ? all.orderBy(orderBy, 'asc') : all;
  const delegate: QueryDelegate = queryDelegate;
  const zero = {
    clientID: 'same-flush-writes',
    materialize: delegate.materialize.bind(delegate),
  } as unknown as Zero<Schema, undefined, unknown>;
  const {result, cleanup} = renderHook(() => useQuery(() => query), {
    wrapper: props => <ZeroProvider zero={zero}>{props.children}</ZeroProvider>,
  });
  const rows = result[0];
  const ids = () => rows().map(row => row.a);
  flush();
  return {ms, queryDelegate, rows, ids, cleanup};
}

test('a row added and removed in one transaction leaves the other rows alone', () => {
  const {ms, queryDelegate, ids, cleanup} = setupQuery();
  expect(ids()).toEqual([1, 2]);

  // What a client receives when another client adds a row and removes it
  // again before the first poke is applied.
  consume(ms.push(makeSourceChangeAdd({a: 0, b: 'zero'})));
  consume(ms.push(makeSourceChangeRemove({a: 0, b: 'zero'})));
  queryDelegate.commit();
  flush();

  expect(ids()).toEqual([1, 2]);
  cleanup();
});

test('a later change to a row that such a transaction lost does not throw', () => {
  const {ms, queryDelegate, ids, cleanup} = setupQuery();

  consume(ms.push(makeSourceChangeAdd({a: 0, b: 'zero'})));
  consume(ms.push(makeSourceChangeRemove({a: 0, b: 'zero'})));
  queryDelegate.commit();
  flush();

  consume(ms.push(makeSourceChangeRemove({a: 2, b: 'two'})));
  expect(() => queryDelegate.commit()).not.toThrow();
  flush();
  expect(ids()).toEqual([1]);
  cleanup();
});

test('a row removed and added back in one transaction keeps the rows after it', () => {
  const {ms, queryDelegate, ids, cleanup} = setupQuery();
  consume(ms.push(makeSourceChangeAdd({a: 3, b: 'three'})));
  queryDelegate.commit();
  flush();
  expect(ids()).toEqual([1, 2, 3]);

  // What a rebase does to a row that an optimistic mutation had written.
  consume(ms.push(makeSourceChangeRemove({a: 2, b: 'two'})));
  consume(ms.push(makeSourceChangeAdd({a: 2, b: 'two again'})));
  queryDelegate.commit();
  flush();

  expect(ids()).toEqual([1, 2, 3]);
  cleanup();
});

test('a row that moves towards the front in one transaction keeps the rows after it', () => {
  const {ms, queryDelegate, ids, cleanup} = setupQuery();
  consume(ms.push(makeSourceChangeAdd({a: 3, b: 'three'})));
  consume(ms.push(makeSourceChangeAdd({a: 4, b: 'four'})));
  queryDelegate.commit();
  flush();
  expect(ids()).toEqual([1, 2, 3, 4]);

  // What an edit of the column a list is ordered by looks like to a view: the
  // row leaves its old position and arrives at the new one.
  consume(ms.push(makeSourceChangeRemove({a: 2, b: 'two'})));
  consume(ms.push(makeSourceChangeAdd({a: 0, b: 'moved'})));
  queryDelegate.commit();
  flush();

  expect(ids()).toEqual([0, 1, 3, 4]);
  cleanup();
});

test('two transactions committed without a flush between them', () => {
  const {ms, queryDelegate, ids, cleanup} = setupQuery();

  consume(ms.push(makeSourceChangeAdd({a: 0, b: 'zero'})));
  queryDelegate.commit();
  consume(ms.push(makeSourceChangeRemove({a: 0, b: 'zero'})));
  queryDelegate.commit();
  flush();

  expect(ids()).toEqual([1, 2]);
  cleanup();
});

test('a transaction committed while a computation runs', () => {
  const {ms, queryDelegate, ids, cleanup} = setupQuery();

  // A mutation made in a component body, and one made in a memo. Solid's
  // development build rejects writes to reactive state made there.
  createRoot(dispose => {
    consume(ms.push(makeSourceChangeAdd({a: 3, b: 'three'})));
    queryDelegate.commit();
    createMemo(() => {
      consume(ms.push(makeSourceChangeAdd({a: 4, b: 'four'})));
      queryDelegate.commit();
    })();
    dispose();
  });
  flush();

  expect(ids()).toEqual([1, 2, 3, 4]);
  cleanup();
});

test('a row that an edit moves is the same row afterwards', () => {
  const {ms, queryDelegate, rows, ids, cleanup} = setupQuery('b');
  expect(ids()).toEqual([1, 2]);
  const [one, two] = rows();

  // Replacing the row with a copy would make everything that reads it run
  // again, and Solid's development build reports that as an immutable update.
  consume(ms.push(makeSourceChangeEdit({a: 1, b: 'zzz'}, {a: 1, b: 'one'})));
  queryDelegate.commit();
  flush();

  expect(ids()).toEqual([2, 1]);
  expect(rows()[0]).toBe(two);
  expect(rows()[1]).toBe(one);
  expect(one.b).toBe('zzz');
  cleanup();
});

type Row = {id: string};

function setupStore(rows: Row[]) {
  let store: ViewStore | undefined;
  const {state, dispose} = createRoot(dispose => ({
    state: createViewState(s => {
      store = s;
    }),
    dispose,
  }));
  if (!store) {
    throw new Error('The derivation did not run');
  }
  store.setRoot({'': rows as never});
  flush();
  const ids = () =>
    (snapshot(state)[0][''] as unknown as Row[]).map(row => row.id);
  return {store, ids, dispose};
}

test('updateRoot: a slot written back to its flushed value in one update', () => {
  const {store, ids, dispose} = setupStore([{id: 'a'}, {id: 'b'}]);

  store.updateRoot(root => {
    const rows = root[''] as unknown as Row[];
    rows.splice(0, 0, {id: 'new'});
    rows.splice(0, 1);
  });
  flush();

  expect(ids()).toEqual(['a', 'b']);
  dispose();
});

test('the same writes with a flush between them are applied', () => {
  const {store, ids, dispose} = setupStore([{id: 'a'}, {id: 'b'}]);

  store.updateRoot(root => {
    (root[''] as unknown as Row[]).splice(0, 0, {id: 'new'});
  });
  flush();
  store.updateRoot(root => {
    (root[''] as unknown as Row[]).splice(0, 1);
  });
  flush();

  expect(ids()).toEqual(['a', 'b']);
  dispose();
});
