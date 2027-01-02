import {expect, test} from 'vitest';
import {testLogConfig} from '../../otel/src/test-log-config.ts';
import {createSilentLogContext} from '../../shared/src/logging-test-utils.ts';
import {Database} from './db.ts';
import {compile} from './internal/sql.ts';
import {readIndexes} from './table-indexes.ts';
import {TableSource} from './table-source.ts';

function createDB(schema: string): Database {
  const db = new Database(createSilentLogContext(), ':memory:');
  db.exec(schema);
  return db;
}

test('the indexes of a table', () => {
  const db = createDB(`
    CREATE TABLE a (id TEXT, b TEXT, c TEXT, PRIMARY KEY (id));
    CREATE UNIQUE INDEX a_b ON a (b) WHERE c IS NOT NULL;
    CREATE INDEX a_c_b ON a (c DESC, b);
    CREATE INDEX a_lower ON a (lower(b), c);
    CREATE TABLE z (id TEXT, PRIMARY KEY (id));
    CREATE INDEX z_id ON z (id);
  `);
  expect(
    readIndexes(db, 'a').map(({name, isUnique, columns, predicate}) => [
      name,
      isUnique,
      columns,
      predicate && compile(predicate),
    ]),
  ).toEqual([
    ['a_b', true, ['b'], '(c IS NOT NULL)'],
    ['a_c_b', false, ['c', 'b'], undefined],
    ['a_lower', false, [null, 'c'], undefined],
    ['sqlite_autoindex_a_1', true, ['id'], undefined],
  ]);
});

test('a source needs a unique index of every row on its primary key', () => {
  const sourceWith = (index: string) => () =>
    new TableSource(
      createSilentLogContext(),
      testLogConfig,
      createDB(`CREATE TABLE a (b TEXT, c TEXT); ${index}`),
      'a',
      {b: {type: 'string'}, c: {type: 'string'}},
      ['b', 'c'],
    );
  expect(sourceWith('CREATE UNIQUE INDEX i ON a (c, b)')).not.toThrow();
  for (const index of [
    '',
    'CREATE INDEX i ON a (b, c)',
    'CREATE UNIQUE INDEX i ON a (b)',
    'CREATE UNIQUE INDEX i ON a (b, c) WHERE b IS NOT NULL',
  ]) {
    expect(sourceWith(index)).toThrow('does not have a UNIQUE index');
  }
});
