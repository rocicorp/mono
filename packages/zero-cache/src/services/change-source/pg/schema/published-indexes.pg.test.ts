import {afterEach, beforeEach, describe, expect, test} from 'vitest';
import {testDBs} from '../../../../test/db.ts';
import type {PostgresDB} from '../../../../types/pg.ts';
import {getPublicationInfo} from './published.ts';

describe('published indexes', () => {
  let db: PostgresDB;

  beforeEach(async () => {
    db = await testDBs.create('published_indexes_test');
  });

  afterEach(async () => {
    await testDBs.drop(db);
  });

  test('matches indexes to tables of the same name in other schemas', async () => {
    await db.unsafe(/*sql*/ `
      CREATE SCHEMA other;
      CREATE TABLE public.items (id text PRIMARY KEY, name text, owner text);
      CREATE INDEX items_name_idx ON public.items (name);
      CREATE TABLE other.items (id text PRIMARY KEY, owner text);
      CREATE INDEX items_name_idx ON other.items (owner DESC);
      CREATE TABLE "Mixed.Case" ("Id" text PRIMARY KEY, "Value" text);
      CREATE UNIQUE INDEX "Mixed.Case_value_idx" ON "Mixed.Case" ("Value");
      CREATE TABLE public.unpublished (id text PRIMARY KEY, name text);
      CREATE INDEX unpublished_name_idx ON public.unpublished (name);
      CREATE PUBLICATION zero_test FOR TABLE public.items, other.items, "Mixed.Case";
    `);

    const {indexes} = await getPublicationInfo(db, ['zero_test']);

    expect(
      indexes.map(({schema, tableName, name, columns, unique}) => ({
        schema,
        tableName,
        name,
        columns,
        unique,
      })),
    ).toEqual([
      {
        schema: 'other',
        tableName: 'items',
        name: 'items_name_idx',
        columns: {owner: 'DESC'},
        unique: false,
      },
      {
        schema: 'other',
        tableName: 'items',
        name: 'items_pkey',
        columns: {id: 'ASC'},
        unique: true,
      },
      {
        schema: 'public',
        tableName: 'Mixed.Case',
        name: 'Mixed.Case_pkey',
        columns: {Id: 'ASC'},
        unique: true,
      },
      {
        schema: 'public',
        tableName: 'Mixed.Case',
        name: 'Mixed.Case_value_idx',
        columns: {Value: 'ASC'},
        unique: true,
      },
      {
        schema: 'public',
        tableName: 'items',
        name: 'items_name_idx',
        columns: {name: 'ASC'},
        unique: false,
      },
      {
        schema: 'public',
        tableName: 'items',
        name: 'items_pkey',
        columns: {id: 'ASC'},
        unique: true,
      },
    ]);
  });

  test('reads indexes of tables in schemas the role cannot use', async () => {
    await db.unsafe(/*sql*/ `
      CREATE SCHEMA hidden;
      CREATE TABLE hidden.secret (id text PRIMARY KEY, v text);
      CREATE INDEX secret_v_idx ON hidden.secret (v);
      CREATE PUBLICATION zero_test FOR TABLE hidden.secret;
      DROP ROLE IF EXISTS published_indexes_reader;
      CREATE ROLE published_indexes_reader;
    `);

    const {indexes} = await db.begin(async tx => {
      await tx.unsafe('SET LOCAL ROLE published_indexes_reader');
      return getPublicationInfo(tx, ['zero_test']);
    });

    expect(indexes.map(({name}) => name)).toEqual([
      'secret_pkey',
      'secret_v_idx',
    ]);
    await db.unsafe('DROP ROLE published_indexes_reader');
  });
});
