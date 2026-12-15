// The app the tests are about: a schema, custom mutators and named queries,
// written with Zero's own builders.
import {relationships} from '../../zero-schema/src/builder/relationship-builder.ts';
import {createSchema} from '../../zero-schema/src/builder/schema-builder.ts';
import {
  boolean,
  json,
  number,
  string,
  table,
} from '../../zero-schema/src/builder/table-builder.ts';
import type {ClientTransaction} from '../../zql/src/mutate/custom.ts';
import {createBuilder} from '../../zql/src/query/create-builder.ts';
import {syncedQuery} from '../../zql/src/query/named.ts';
import type {Query} from '../../zql/src/query/query.ts';
import type {Row} from '../src/protocol.ts';

const issue = table('issue')
  .columns({id: string(), title: string(), open: boolean(), rank: number()})
  .primaryKey('id');
// The server calls the table and one column something else.
const comment = table('comment')
  .from('comments')
  .columns({id: string(), issueID: string().from('issue_id'), body: string()})
  .primaryKey('id');
const counter = table('counter')
  .columns({id: string(), n: number()})
  .primaryKey('id');
const list = table('list')
  .columns({id: string(), items: json<number[]>()})
  .primaryKey('id');
const member = table('member')
  .columns({org: string(), user: string(), role: string()})
  .primaryKey('org', 'user');
const secret = table('secret').columns({id: string()}).primaryKey('id');

export const schema = createSchema({
  tables: [issue, comment, counter, list, member, secret],
  relationships: [
    relationships(issue, ({many}) => ({
      comments: many({
        sourceField: ['id'],
        destField: ['issueID'],
        destSchema: comment,
      }),
    })),
  ],
});
export type AppSchema = typeof schema;
export type TableName = keyof AppSchema['tables'];

export const zql = createBuilder(schema);

type Tx = ClientTransaction<AppSchema>;

export const mutators = {
  async bump(tx: Tx, {id}: {id: string}) {
    const row = await tx.run(zql.counter.where('id', id).one());
    await tx.mutate.counter.upsert({id, n: (row?.n ?? 0) + 1});
  },

  // Not commutative: tabs only agree if they agree on the order.
  async add(tx: Tx, {id, item}: {id: string; item: number}) {
    const row = await tx.run(zql.list.where('id', id).one());
    await tx.mutate.list.upsert({id, items: [...(row?.items ?? []), item]});
  },

  async createIssue(tx: Tx, {id, title, rank}: {id: string; title: string; rank: number}) {
    await tx.mutate.issue.insert({id, title, rank, open: true});
  },

  async closeIssue(tx: Tx, {id}: {id: string}) {
    await tx.mutate.issue.update({id, open: false});
  },

  /** Does nothing unless the issue is there and open. */
  async comment(tx: Tx, {id, issueID, body}: {id: string; issueID: string; body: string}) {
    const issue = await tx.run(zql.issue.where('id', issueID).one());
    if (issue?.open) {
      await tx.mutate.comment.insert({id, issueID, body});
    }
  },

  async join(tx: Tx, {org, user, role}: {org: string; user: string; role: string}) {
    await tx.mutate.member.upsert({org, user, role});
  },

  async leave(tx: Tx, {org, user}: {org: string; user: string}) {
    await tx.mutate.member.delete({org, user});
  },

  /** Writes, then throws: nothing of it may show. */
  async broken(tx: Tx, {id}: {id: string}) {
    await tx.mutate.counter.upsert({id, n: -1});
    throw new Error('broken');
  },

  /** Works in a tab. The server refuses it. */
  async refused(tx: Tx, {id}: {id: string}) {
    await tx.mutate.counter.upsert({id, n: 1000});
  },
};
export type AppMutators = typeof mutators;

const allRows = syncedQuery('table', undefined, (name: TableName) =>
  zql[name as 'issue'],
);
/** All rows of a table. */
export const tableQuery = <T extends TableName>(name: T) =>
  allRows(name) as unknown as Query<T, AppSchema>;

export const openIssues = syncedQuery('openIssues', undefined, () =>
  zql.issue.where('open', true).orderBy('rank', 'asc').related('comments'),
);

/**
 * Which rows a named query needs, for a server that does not run ZQL: per
 * table, the rows to send.
 */
export const rowsOf: Record<
  string,
  (...args: never[]) => {table: TableName; where?: (row: Row) => boolean}[]
> = {
  table: (name: TableName) => [{table: name}],
  openIssues: () => [
    {table: 'issue', where: row => row.open === true},
    {table: 'comment'},
  ],
};
