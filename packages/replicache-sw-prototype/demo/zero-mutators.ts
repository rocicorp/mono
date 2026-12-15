import type {JSONValue, Mutators} from '../src/mod.ts';
import {rowKey} from '../src/zero-link.ts';

type Row = {id: string; [column: string]: JSONValue};

/** Shared by the tabs and the mock Zero backend. Rows are `e/<table>/<id>`. */
export const zeroMutators = {
  async bump(tx, {table, id}: {table: string; id: string}) {
    const key = rowKey(table, id);
    const row = ((await tx.get(key)) as Row | undefined) ?? {id, n: 0};
    await tx.set(key, {...row, n: (row.n as number) + 1});
  },

  // Not commutative: tabs only agree if they agree on the order.
  async add(tx, {table, id, item}: {table: string; id: string; item: JSONValue}) {
    const key = rowKey(table, id);
    const row = ((await tx.get(key)) as Row | undefined) ?? {id, items: []};
    await tx.set(key, {...row, items: [...(row.items as JSONValue[]), item]});
  },

  async del(tx, {table, id}: {table: string; id: string}) {
    await tx.del(rowKey(table, id));
  },
} satisfies Mutators;

/** The one kind of query the mock backend knows: all rows of a table. */
export const tableQuery = (table: string) => ({
  hash: `table:${table}`,
  name: 'table',
  args: [table],
});
