import {afterEach, beforeEach, describe, expect, test} from 'vitest';
import {testDBs} from '../../../../test/db.ts';
import type {PostgresDB} from '../../../../types/pg.ts';
import {getPublicationInfo} from './published.ts';

describe('published indexes over lossy types', () => {
  let db: PostgresDB;

  beforeEach(async () => {
    db = await testDBs.create('published_lossy_indexes_test');
  });

  afterEach(async () => {
    await testDBs.drop(db);
  });

  test('reports unique indexes over numeric, time, and timetz, and the arrays of and domains over them, as non-unique', async () => {
    await db.unsafe(/*sql*/ `
      CREATE DOMAIN amount AS numeric;
      CREATE DOMAIN amounts AS numeric[];
      CREATE DOMAIN wall_time AS time;
      CREATE DOMAIN label AS text;
      CREATE TABLE items (
        id numeric PRIMARY KEY,
        a_text text,
        a_int int,
        a_label label,
        a_numeric numeric,
        a_time time,
        a_timetz timetz,
        a_numeric_array numeric[],
        an_amount amount,
        some_amounts amounts,
        wall_times wall_time[]
      );
      CREATE UNIQUE INDEX items_text ON items (a_text);
      CREATE UNIQUE INDEX items_int ON items (a_int);
      CREATE UNIQUE INDEX items_label ON items (a_label);
      CREATE UNIQUE INDEX items_numeric ON items (a_numeric);
      CREATE UNIQUE INDEX items_time ON items (a_time);
      CREATE UNIQUE INDEX items_timetz ON items (a_timetz);
      CREATE UNIQUE INDEX items_numeric_array ON items (a_numeric_array);
      CREATE UNIQUE INDEX items_amount ON items (an_amount);
      CREATE UNIQUE INDEX items_amounts ON items (some_amounts);
      CREATE UNIQUE INDEX items_wall_times ON items (wall_times);
      CREATE UNIQUE INDEX items_text_numeric ON items (a_text, a_numeric);
      CREATE PUBLICATION zero_test FOR TABLE items;
    `);

    const {indexes} = await getPublicationInfo(db, ['zero_test']);

    expect(
      Object.fromEntries(indexes.map(({name, unique}) => [name, unique])),
    ).toEqual({
      items_amount: false,
      items_amounts: false,
      items_int: true,
      items_label: true,
      items_numeric: false,
      items_numeric_array: false,
      items_pkey: true,
      items_text: true,
      items_text_numeric: false,
      items_time: false,
      items_timetz: false,
      items_wall_times: false,
    });
  });
});
