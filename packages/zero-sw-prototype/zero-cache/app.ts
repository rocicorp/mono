// What an app brings to Zero: a schema, and an API server that turns named
// queries into ZQL and runs custom mutators against Postgres. The mutators
// do what `demo/zero-mutators.ts` does in the tabs.
import {createServer} from 'node:http';
import type {AddressInfo} from 'node:net';
import postgres from 'postgres';
import {createBuilder, createSchema, json, number, string, table} from '@rocicorp/zero';
import {handleMutateRequest, handleQueryRequest} from '@rocicorp/zero/server';
import type {ClientSchema} from '../../zero-protocol/src/client-schema.ts';
import {zeroPostgresJS} from '@rocicorp/zero/server/adapters/postgresjs';

export const schema = createSchema({
  tables: [
    table('issue').columns({id: string(), title: string()}).primaryKey('id'),
    table('comment').columns({id: string(), body: string()}).primaryKey('id'),
    table('secret').columns({id: string()}).primaryKey('id'),
    table('counter').columns({id: string(), n: number()}).primaryKey('id'),
    table('list').columns({id: string(), items: json()}).primaryKey('id'),
  ],
});

/** The same, as a client tells zero-cache what it knows. */
export const clientSchema: ClientSchema = {
  tables: Object.fromEntries(
    Object.values(schema.tables).map(t => [
      t.name,
      {
        columns: Object.fromEntries(
          Object.entries(t.columns).map(([name, {type}]) => [name, {type}]),
        ),
        primaryKey: [...t.primaryKey],
      },
    ]),
  ),
};

export const createTables = `
  CREATE TABLE issue (id text PRIMARY KEY, title text NOT NULL);
  CREATE TABLE comment (id text PRIMARY KEY, body text NOT NULL);
  CREATE TABLE secret (id text PRIMARY KEY);
  CREATE TABLE counter (id text PRIMARY KEY, n integer NOT NULL);
  CREATE TABLE list (id text PRIMARY KEY, items jsonb NOT NULL);
`;

const builder = createBuilder(schema);
type TableName = keyof typeof builder;

/** Serves `/query` and `/mutate` for zero-cache to call. */
export async function startAPI(
  db: string,
  port = 0,
): Promise<{port: number; close(): Promise<void>}> {
  const pg = postgres(db);
  const dbProvider = zeroPostgresJS(schema, pg);
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(chunk);
    }
    const request = new Request(`http://localhost${req.url}`, {
      method: 'POST',
      headers: req.headers as Record<string, string>,
      body: Buffer.concat(chunks),
    });
    try {
      const response = req.url!.startsWith('/query')
        ? await handleQueryRequest({
            // The one query there is: `table`, with the table's name.
            handler: (_name, args) => builder[args as TableName],
            schema,
            userID: null,
            request,
          })
        : await handleMutateRequest({
            dbProvider,
            userID: null,
            request,
            handler: transact =>
              transact(async (tx, name, args) => {
                const {table, id, item} = args as {
                  table: string;
                  id: string;
                  item?: unknown;
                };
                const sql = tx.dbTransaction.wrappedTransaction;
                switch (name) {
                  case 'bump':
                    await sql`INSERT INTO counter (id, n) VALUES (${id}, 1)
                      ON CONFLICT (id) DO UPDATE SET n = counter.n + 1`;
                    break;
                  case 'add':
                    await sql`INSERT INTO list (id, items)
                      VALUES (${id}, ${sql.json([item] as never)})
                      ON CONFLICT (id) DO UPDATE
                      SET items = list.items || ${sql.json([item] as never)}`;
                    break;
                  case 'del':
                    await sql`DELETE FROM ${sql(table)} WHERE id = ${id}`;
                    break;
                  default:
                    throw new Error(`no mutator ${name}`);
                }
              }),
          });
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify(response));
    } catch (e) {
      res.statusCode = 500;
      res.end(String(e));
    }
  });
  await new Promise<void>(resolve => server.listen(port, resolve));
  return {
    port: (server.address() as AddressInfo).port,
    async close() {
      server.close();
      server.closeAllConnections();
      await pg.end({timeout: 1});
    },
  };
}
