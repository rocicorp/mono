import {expect, test} from 'vitest';
import {FetchSQLCache} from './fetch-sql.ts';

function eq(name: string, value: string) {
  return {
    type: 'simple',
    left: {type: 'column', name},
    op: '=',
    right: {type: 'literal', value},
  } as const;
}

function filter(state: string) {
  return {
    type: 'and',
    conditions: [eq('kind', 'entry'), eq('state', state)],
  } as const;
}

function cache() {
  return new FetchSQLCache(
    'events',
    {
      id: {type: 'string'},
      kind: {type: 'string'},
      state: {type: 'string'},
      seq: {type: 'number', optional: true},
    },
    filter('open'),
    [
      ['seq', 'desc'],
      ['id', 'asc'],
    ],
  );
}

test('a repeated filter produces the same ordered fetch as the source filter alone', () => {
  const sql = cache();
  const start = {row: {seq: 3, id: 'a'}, basis: 'after'} as const;
  // Include both SELECTs when the cursor walks towards the NULL group.
  const expected = sql.get({start});
  expect(expected).toHaveLength(2);
  expect(sql.get({start, filter: filter('open')})).toEqual(expected);
});

test('a fetch filter with a different literal still restricts the source', () => {
  const [query] = cache().get({filter: filter('closed')});
  expect(query.values).toContain('open');
  expect(query.values).toContain('closed');
});
