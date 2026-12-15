// The app's server for ../test/app.ts: the tables in Postgres, and the
// `/query` and `/mutate` endpoints zero-cache calls, built with the server
// helpers of the published @rocicorp/zero. The mutators do in SQL what the
// ones in ../test/app.ts do in the tabs.
import {createServer} from 'node:http';
import type {AddressInfo} from 'node:net';
import postgres from 'postgres';
import {createBuilder, type Schema} from '@rocicorp/zero';
import {handleMutateRequest, handleQueryRequest} from '@rocicorp/zero/server';
import {zeroPostgresJS} from '@rocicorp/zero/server/adapters/postgresjs';
import {schema as appSchema} from '../test/app.ts';

// The same data, as the published package types it.
const schema = appSchema as unknown as Schema;

export const createTables = `
  CREATE TABLE issue (id text PRIMARY KEY, title text NOT NULL,
    open boolean NOT NULL, rank double precision NOT NULL);
  CREATE TABLE comments (id text PRIMARY KEY, issue_id text NOT NULL,
    body text NOT NULL);
  CREATE TABLE counter (id text PRIMARY KEY, n integer NOT NULL);
  CREATE TABLE list (id text PRIMARY KEY, items jsonb NOT NULL);
  CREATE TABLE member (org text, "user" text, role text NOT NULL,
    PRIMARY KEY (org, "user"));
  CREATE TABLE secret (id text PRIMARY KEY);
`;
export const tables = ['issue', 'comments', 'counter', 'list', 'member', 'secret'];

// oxlint-disable-next-line no-explicit-any
const zql = createBuilder(schema) as any;
const queries: Record<string, (arg: string) => unknown> = {
  table: name => zql[name],
  openIssues: () =>
    zql.issue.where('open', true).orderBy('rank', 'asc').related('comments'),
};

export type API = {
  port: number;
  /** What zero-cache called, with the token it passed on. */
  calls: {path: string; token: string | undefined; names: string[]}[];
  /** If set, requests with another token get a 401. */
  token: string | undefined;
  close(): Promise<void>;
};

/** Serves `/query` and `/mutate` for zero-cache to call. */
export async function startAPI(db: string): Promise<API> {
  const pg = postgres(db);
  const dbProvider = zeroPostgresJS(schema, pg);
  const api: API = {
    port: 0,
    calls: [],
    token: undefined,
    async close() {
      server.close();
      server.closeAllConnections();
      await pg.end({timeout: 1});
    },
  };
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks);
    const path = new URL(req.url!, 'http://localhost').pathname;
    const token = req.headers.authorization?.replace(/^Bearer /, '');
    const parsed = JSON.parse(body.toString());
    api.calls.push({
      path,
      token,
      names:
        path === '/mutate'
          ? parsed.mutations.map((m: {name: string}) => m.name)
          : parsed[1].map((q: {name: string}) => q.name),
    });
    if (api.token !== undefined && token !== api.token) {
      res.statusCode = 401;
      res.end('bad token');
      return;
    }
    const request = new Request(`http://localhost${req.url}`, {
      method: 'POST',
      headers: req.headers as Record<string, string>,
      body,
    });
    try {
      const response =
        path === '/query'
          ? await handleQueryRequest({
              handler: (name: string, args: unknown) =>
                queries[name](args as string) as never,
              schema,
              userID: 'u1',
              request,
            })
          : await handleMutateRequest({
              dbProvider,
              userID: 'u1',
              request,
              handler: transact =>
                transact(async (tx, name, args) => {
                  const sql = tx.dbTransaction.wrappedTransaction;
                  // oxlint-disable-next-line no-explicit-any
                  const a = args as any;
                  switch (name) {
                    case 'bump':
                      await sql`INSERT INTO counter (id, n) VALUES (${a.id}, 1)
                        ON CONFLICT (id) DO UPDATE SET n = counter.n + 1`;
                      break;
                    case 'add':
                      await sql`INSERT INTO list (id, items)
                        VALUES (${a.id}, ${sql.json([a.item] as never)})
                        ON CONFLICT (id) DO UPDATE
                        SET items = list.items || ${sql.json([a.item] as never)}`;
                      break;
                    case 'createIssue':
                      await sql`INSERT INTO issue (id, title, open, rank)
                        VALUES (${a.id}, ${a.title}, true, ${a.rank})
                        ON CONFLICT DO NOTHING`;
                      break;
                    case 'closeIssue':
                      await sql`UPDATE issue SET open = false WHERE id = ${a.id}`;
                      break;
                    case 'comment':
                      await sql`INSERT INTO comments (id, issue_id, body)
                        SELECT ${a.id}, ${a.issueID}, ${a.body}
                        WHERE EXISTS (SELECT FROM issue
                          WHERE id = ${a.issueID} AND open)
                        ON CONFLICT DO NOTHING`;
                      break;
                    case 'join':
                      await sql`INSERT INTO member (org, "user", role)
                        VALUES (${a.org}, ${a.user}, ${a.role})
                        ON CONFLICT (org, "user") DO UPDATE SET role = ${a.role}`;
                      break;
                    case 'leave':
                      await sql`DELETE FROM member
                        WHERE org = ${a.org} AND "user" = ${a.user}`;
                      break;
                    default:
                      throw new Error(`refused: ${name}`);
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
  await new Promise<void>(resolve => server.listen(0, resolve));
  api.port = (server.address() as AddressInfo).port;
  return api;
}
