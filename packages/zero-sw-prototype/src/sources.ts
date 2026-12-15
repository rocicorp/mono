import {deepEqual} from '../../shared/src/json.ts';
import type {TableSchema} from '../../zero-schema/src/table-schema.ts';
import type {Schema} from '../../zero-types/src/schema.ts';
import {MemorySource} from '../../zql/src/ivm/memory-source.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeEdit,
  makeSourceChangeRemove,
} from '../../zql/src/ivm/source.ts';
import {consume} from '../../zql/src/ivm/stream.ts';
import {makeTransactionMutate} from '../../zql/src/mutate/crud.ts';
import type {ClientTransaction} from '../../zql/src/mutate/custom.ts';
import {createRunnableBuilder} from '../../zql/src/query/create-builder.ts';
import {QueryDelegateBase} from '../../zql/src/query/query-delegate-base.ts';
import {idOf, type Mutation, type Row} from './protocol.ts';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Mutator<S extends Schema> = (tx: ClientTransaction<S>, args: any) => Promise<void>;
export type Mutators<S extends Schema> = Record<string, Mutator<S>>;

/** A row by table and primary key, with a value that goes with it. */
export type Keyed<T> = Map<string, {table: string; id: Row; value: T}>;

export function write(source: MemorySource, prev: Row | undefined, next: Row | undefined) {
  if (prev && next) {
    consume(source.push(makeSourceChangeEdit(next, prev)));
  } else if (next) {
    consume(source.push(makeSourceChangeAdd(next)));
  } else if (prev) {
    consume(source.push(makeSourceChangeRemove(prev)));
  }
}

/**
 * A ZQL source per table. A fork starts out with the same rows and shares
 * the trees that hold them until one side writes, so forking costs nothing
 * that grows with the number of rows.
 */
export class Sources {
  readonly #tables: Record<string, TableSchema>;
  readonly #parent: Sources | undefined;
  readonly #sources = new Map<string, MemorySource | undefined>();

  constructor(tables: Record<string, TableSchema>, parent?: Sources) {
    this.#tables = tables;
    this.#parent = parent;
  }

  /**
   * A fork takes a table from its parent when it first needs it. That is
   * the same as taking it when forked, since the parent does not change
   * while a fork of it is in use.
   */
  get(table: string): MemorySource | undefined {
    if (!this.#sources.has(table)) {
      const schema = this.#tables[table];
      this.#sources.set(
        table,
        this.#parent
          ? this.#parent.get(table)?.fork()
          : schema && new MemorySource(table, schema.columns, schema.primaryKey),
      );
    }
    return this.#sources.get(table);
  }

  fork(): Sources {
    return new Sources(this.#tables, this);
  }

  row(table: string, id: Row): Row | undefined {
    return this.get(table)?.data.get(id);
  }

  /** Makes the row with `id` what it is in `from`. */
  take(from: Sources, table: string, id: Row): void {
    const prev = this.row(table, id);
    const next = from.row(table, id);
    if (prev !== next && !(prev && next && deepEqual(prev, next))) {
      write(this.get(table)!, prev, next);
    }
  }
}

/** Runs queries over `Sources` as they are, and tells nobody. */
export class LocalDelegate extends QueryDelegateBase {
  readonly defaultQueryComplete = false;
  readonly #sources: Sources;

  constructor(sources: Sources) {
    super();
    this.#sources = sources;
  }

  getSource(table: string) {
    return this.#sources.get(table);
  }
}


export const keyOf = (table: string, primaryKey: readonly string[], row: Row) =>
  `${table}\0${idOf(primaryKey, row)}`;

/** A fork a mutator ran on, and the rows it wrote with what they were. */
export type Ran = {fork: Sources; wrote: Keyed<Row | undefined>};

/**
 * Runs a mutator on a fork of `base`, which is left as it is. If the
 * mutator throws, the fork is of no use: it is as if it had not run.
 */
export async function transact<S extends Schema>(
  schema: S,
  mutators: Mutators<S>,
  base: Sources,
  mutation: Mutation,
  reason: 'optimistic' | 'rebase',
): Promise<Ran | {error: unknown}> {
  const fork = base.fork();
  const wrote: Keyed<Row | undefined> = new Map();
  const delegate = new LocalDelegate(fork);
  const tx: ClientTransaction<S> = {
    location: 'client',
    clientID: mutation.clientID,
    mutationID: mutation.id,
    reason,
    mutate: makeTransactionMutate(schema, (table, kind, value) => {
      const {primaryKey, columns} = schema.tables[table];
      const prev = fork.row(table, value as Row);
      let next = prev;
      if (kind === 'delete') {
        next = undefined;
      } else if (prev ? kind !== 'insert' : kind !== 'update') {
        // What is not given stays, or is null in a new row.
        const row: Record<string, unknown> = {...prev};
        for (const column in columns) {
          const given = (value as Row)[column];
          row[column] = given !== undefined ? given : (row[column] ?? null);
        }
        next = row as Row;
      }
      if (prev !== next) {
        const key = keyOf(table, primaryKey, value as Row);
        if (!wrote.has(key)) {
          wrote.set(key, {table, id: (next ?? prev)!, value: prev});
        }
        write(fork.get(table)!, prev, next);
      }
      return Promise.resolve();
    }),
    query: createRunnableBuilder(delegate, schema),
    run: (query, options) => delegate.run(query, options),
  };
  try {
    const mutator = mutators[mutation.name];
    if (!mutator) {
      throw new Error(`no mutator ${mutation.name}`);
    }
    await mutator(tx, mutation.args);
    return {fork, wrote};
  } catch (error) {
    return {error};
  }
}
