import {createRoot, flush} from 'solid-js';
import {expect, test} from 'vitest';
import {idSymbol} from '../../zero-solid/src/bindings.ts';
import type {ViewStore} from '../../zero-solid/src/solid-view.ts';
import {createViewState} from './view-store.ts';

type Row = {[idSymbol]: string; value: string};

const row = (id: string, value = id): Row => ({[idSymbol]: id, value});

function setup() {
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
  const rows = () => state[0][''] as unknown as Row[];
  return {state, rows, store, dispose};
}

test('setRoot replaces rows, keeping the identity of rows by id', () => {
  const {rows, store, dispose} = setup();

  store.setRoot({'': [row('a'), row('b')]});
  flush();
  expect(rows()).toEqual([row('a'), row('b')]);
  const b = rows()[1];

  store.setRoot({'': [row('b', 'changed'), row('c')]});
  flush();
  expect(rows()).toEqual([row('b', 'changed'), row('c')]);
  expect(rows()[0]).toBe(b);

  dispose();
});

test('writes are published at the next flush', () => {
  const {rows, store, dispose} = setup();

  store.setRoot({'': [row('a')]});
  expect(rows()).toBeUndefined();
  flush();
  expect(rows()).toEqual([row('a')]);

  store.updateRoot(root => {
    (root[''] as unknown as Row[]).push(row('b'));
  });
  expect(rows()).toEqual([row('a')]);
  flush();
  expect(rows()).toEqual([row('a'), row('b')]);

  dispose();
});

test('updateDetails replaces the details instead of merging into them', () => {
  const {state, store, dispose} = setup();
  const error = {
    type: 'error',
    error: {type: 'app', message: 'no'},
    retry: () => {},
    refetch: () => {},
  } as const;

  store.updateDetails(() => error);
  flush();
  expect(state[1]).toEqual(error);

  store.updateDetails(prev =>
    prev.type === 'error' ? {type: 'complete'} : prev,
  );
  flush();
  expect(state[1]).toEqual({type: 'complete'});
  expect(Object.keys(state[1])).toEqual(['type']);

  dispose();
});
