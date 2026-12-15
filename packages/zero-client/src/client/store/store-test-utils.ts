import {LogContext, type LogLevel, type LogSink} from '@rocicorp/logger';
import {MemStore} from '../../../../replicache/src/kv/mem-store.ts';
import type {Store} from '../../../../replicache/src/kv/store.ts';
import {
  deepEqual,
  type ReadonlyJSONValue,
} from '../../../../shared/src/json.ts';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import type {RowPatchOp} from '../../../../zero-protocol/src/row-patch.ts';
import {relationships} from '../../../../zero-schema/src/builder/relationship-builder.ts';
import {createSchema} from '../../../../zero-schema/src/builder/schema-builder.ts';
import {
  boolean,
  json,
  number,
  string,
  table,
} from '../../../../zero-schema/src/builder/table-builder.ts';
import {
  aggregateTableName,
  groupTableName,
  topLevelAggregateTableName,
} from '../../../../zql/src/builder/builder.ts';
import {
  AGGREGATE_KEY_COLUMN,
  AGGREGATE_VALUE_COLUMN,
} from '../../../../zql/src/ivm/aggregate.ts';
import {groupKey, groupValues} from '../../../../zql/src/ivm/group-by.ts';
import {
  makeTransactionMutate,
  type TransactionMutate,
} from '../../../../zql/src/mutate/crud.ts';
import {createBuilder} from '../../../../zql/src/query/create-builder.ts';
import {queryIDOf} from '../../../../zql/src/query/query-delegate-base.ts';
import {asQueryInternals} from '../../../../zql/src/query/query-internals.ts';
import type {AnyQuery} from '../../../../zql/src/query/query.ts';
import type {
  AggregateRow,
  MutationTransaction,
  SnapshotUpdate,
} from '../client-store.ts';
import {ZeroContext} from '../context.ts';
import {TransactionImpl} from '../custom.ts';
import {IVMSourceBranch, type OptimisticAggregate} from '../ivm-branch.ts';
import {inContextPorts, type Down, type Up} from './hub-protocol.ts';
import {Hub} from './hub.ts';
import {
  BranchMutationTransaction,
  RowKeys,
  type RowWrite,
} from './mutation-transaction.ts';
import {
  TabStore,
  type MutationTracking,
  type TabStoreMutator,
} from './tab-store.ts';

// A schema with what the store has to get right: a table and columns the
// server names differently (at this level every name is the client's, except
// the columns of aggregate rows), a compound primary key, a JSON column, and
// a relationship to count over.
const issue = table('issue')
  .from('issues')
  .columns({
    id: string(),
    title: string(),
    open: boolean(),
    rank: number(),
    ownerID: string().from('owner_id').optional(),
  })
  .primaryKey('id');

const comment = table('comment')
  .from('comments')
  .columns({
    id: string(),
    issueID: string().from('issue_id'),
    body: string(),
  })
  .primaryKey('id');

const counter = table('counter')
  .columns({id: string(), n: number()})
  .primaryKey('id');

const list = table('list')
  .columns({id: string(), items: json<number[]>()})
  .primaryKey('id');

const member = table('member')
  .columns({
    issueID: string().from('issue_id'),
    userID: string().from('user_id'),
    role: string(),
  })
  .primaryKey('issueID', 'userID');

export const schema = createSchema({
  tables: [issue, comment, counter, list, member],
  relationships: [
    relationships(issue, ({many}) => ({
      comments: many({
        sourceField: ['id'],
        destField: ['issueID'],
        destSchema: comment,
      }),
      members: many({
        sourceField: ['id'],
        destField: ['issueID'],
        destSchema: member,
      }),
    })),
  ],
});
export type TestSchema = typeof schema;
export const tableNames = Object.keys(schema.tables);

export const zql = createBuilder(schema);

/** The queries whose aggregates the tests sync, one of each kind. */
export const queries = {
  /** A relationship aggregate: its rows are keyed by `issue_id`. */
  issuesWithCommentCount: zql.issue
    .related('comments', c => c.count())
    .orderBy('id', 'asc'),
  /** A top-level aggregate: one row, keyed by `_0_key`. */
  issueCount: zql.issue.count(),
  /** A grouped query: a row per group, keyed by `_0_key`. */
  issuesByOpen: zql.issue.groupBy('open').count(),
};

export function queryID(query: AnyQuery): string {
  return queryIDOf(asQueryInternals(query));
}

function relatedAggregateTable(query: AnyQuery): string {
  const {ast} = asQueryInternals(query);
  const [subquery] = ast.related ?? [];
  if (!subquery) {
    throw new Error('The query has no relationship');
  }
  return aggregateTableName(queryID(query), subquery);
}

export const aggregateTables = {
  commentCount: relatedAggregateTable(queries.issuesWithCommentCount),
  issueCount: topLevelAggregateTableName(queryID(queries.issueCount)),
  issuesByOpen: groupTableName(queryID(queries.issuesByOpen)),
};

export type LogEntry = [level: LogLevel, ...args: unknown[]];

/** A log context that keeps what is logged, for tests to look at. */
export function testLogContext(level: LogLevel = 'debug'): {
  lc: LogContext;
  log: LogEntry[];
} {
  const log: LogEntry[] = [];
  const sink: LogSink = {
    log(level, _context, ...args) {
      log.push([level, ...args]);
    },
  };
  return {lc: new LogContext(level, undefined, sink), log};
}

export function random(seed: number): () => number {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

let storeNames = 0;
/** The name of a memory store no other test uses. */
export function newStoreName(): string {
  return `store-test-${++storeNames}-${Math.random()}`;
}

export function newHub(
  storeOrName: Store | string = newStoreName(),
  options: {lc?: LogContext; pageBytes?: number} = {},
): Hub {
  return new Hub({
    lc: options.lc ?? testLogContext().lc,
    // A memory store of a name has the data of every other of that name.
    store:
      typeof storeOrName === 'string' ? new MemStore(storeOrName) : storeOrName,
    tables: schema.tables,
    pageBytes: options.pageBytes,
  });
}

/**
 * What a mutator of the tests is given: the transaction as an app's mutator
 * sees it, over the store's `MutationTransaction`.
 */
export type TestTransaction = {
  /** The store's transaction. */
  readonly tx: MutationTransaction;
  /**
   * Writes as `crud-impl.ts` makes them once it no longer pushes to the
   * branch itself: see `crud` below.
   */
  readonly mutate: TransactionMutate<TestSchema>;
  /** Runs a query on the transaction's branch, as `TransactionImpl` does. */
  readonly run: TransactionImpl<TestSchema>['run'];
};

export type TestMutator = (
  tx: TestTransaction,
  // oxlint-disable-next-line no-explicit-any
  args: any,
) => Promise<ReadonlyJSONValue | void>;

export function testTransaction(
  lc: LogContext,
  tx: MutationTransaction,
): TestTransaction {
  // Used for its queries only: its `mutate` pushes to the branch what the
  // row of the transaction has written to it already.
  const impl = new TransactionImpl(lc, tx, schema);
  return {
    tx,
    mutate: makeTransactionMutate(schema, (tableName, kind, value) =>
      crud(tx, tableName, kind, value as Row),
    ),
    run: (query, options) => impl.run(query, options),
  };
}

export function toStoreMutators(
  lc: LogContext,
  mutators: Record<string, TestMutator>,
): Record<string, TabStoreMutator> {
  return Object.fromEntries(
    Object.entries(mutators).map(([name, mutator]) => [
      name,
      (tx: MutationTransaction, args: ReadonlyJSONValue | undefined) =>
        mutator(testTransaction(lc, tx), args),
    ]),
  );
}

/**
 * The CRUD operations of `crud-impl.ts` as they are once a row of the
 * transaction is the row of the branch: each writes through the row and
 * pushes nothing to the branch. Optimistic aggregates are moved for `count`
 * only, which is what the tests sync.
 */
export async function crud(
  tx: MutationTransaction,
  tableName: string,
  kind: 'insert' | 'upsert' | 'update' | 'delete',
  value: Row,
): Promise<void> {
  const row = tx.row(tableName, value);
  const prev = await row.get();
  let next: Row | undefined;
  switch (kind) {
    case 'delete':
      if (prev === undefined) {
        return;
      }
      await row.delete();
      break;
    case 'insert':
      if (prev !== undefined) {
        return;
      }
      next = withNulls(tableName, value);
      await row.set(next);
      break;
    case 'update':
      if (prev === undefined) {
        return;
      }
      next = merged(prev, value);
      await row.set(next);
      break;
    case 'upsert':
      next = prev ? merged(prev, value) : withNulls(tableName, value);
      await row.set(next);
      break;
  }
  for (const agg of tx.ivmBranch.getOptimisticAggregates(tableName)) {
    await moveCount(tx, agg, prev, next);
  }
}

function withNulls(tableName: string, value: Row): Row {
  const row: Record<string, Row[string]> = {...value};
  const tables: Record<string, {columns: object}> = schema.tables;
  for (const column of Object.keys(tables[tableName].columns)) {
    row[column] ??= null;
  }
  return row;
}

function merged(prev: Row, value: Row): Row {
  const row: Record<string, Row[string]> = {...prev};
  for (const [column, v] of Object.entries(value)) {
    if (v !== undefined) {
      row[column] = v;
    }
  }
  return row;
}

async function moveCount(
  tx: MutationTransaction,
  agg: OptimisticAggregate,
  oldRow: Row | undefined,
  newRow: Row | undefined,
): Promise<void> {
  if (agg.fn !== 'count') {
    return;
  }
  const rowOf = (child: Row | undefined): AggregateRow | undefined => {
    if (child === undefined || (agg.predicate && !agg.predicate(child))) {
      return undefined;
    }
    if (agg.grouped) {
      return tx.aggregateRow(agg.aggTableName, {
        [AGGREGATE_KEY_COLUMN]: groupKey(groupValues(child, agg.childField)),
      });
    }
    const key: Record<string, Row[string]> = {};
    for (let i = 0; i < agg.childField.length; i++) {
      const v = child[agg.childField[i]];
      if (v === null || v === undefined) {
        return undefined;
      }
      key[agg.keyField[i]] = v;
    }
    return tx.aggregateRow(agg.aggTableName, key);
  };
  const from = rowOf(oldRow);
  const to = rowOf(newRow);
  if (from && to && from.is(to)) {
    return;
  }
  if (from) {
    const cur = await from.get();
    if (cur) {
      const count = Number(cur[AGGREGATE_VALUE_COLUMN]) - 1;
      if (agg.grouped && count === 0) {
        await from.delete();
      } else {
        await from.set({...cur, [AGGREGATE_VALUE_COLUMN]: count});
      }
    }
  }
  if (to && newRow) {
    const cur = await to.get();
    if (cur) {
      await to.set({
        ...cur,
        [AGGREGATE_VALUE_COLUMN]: Number(cur[AGGREGATE_VALUE_COLUMN]) + 1,
      });
    } else if (agg.grouped) {
      // The first row of a group that is not on the client adds it.
      const values = groupValues(newRow, agg.childField);
      const group: Record<string, Row[string]> = {};
      agg.keyField.forEach((column, i) => {
        group[column] = values[i];
      });
      group[AGGREGATE_KEY_COLUMN] = groupKey(values);
      group[AGGREGATE_VALUE_COLUMN] = 1;
      await to.set(group);
    }
  }
}

/** What a mutator was run for: its name, client, mutation ID and reason. */
export type Run = [name: string, clientID: string, id: number, reason: string];

/** `mutators`, each adding to `runs` when it is run. */
export function recording<M extends Record<string, TestMutator>>(
  mutators: M,
  runs: Run[],
): M {
  const recorded: Record<string, TestMutator> = {};
  for (const [name, mutator] of Object.entries(mutators)) {
    recorded[name] = (tx, args) => {
      runs.push([name, tx.tx.clientID, tx.tx.mutationID, tx.tx.reason]);
      return mutator(tx, args);
    };
  }
  return {...mutators, ...recorded};
}

/** The mutators of the tests' app. The server runs the same ones. */
export const appMutators = {
  /** Adds one to a counter, which starts at zero. */
  bump: async ({mutate, run}, {id}: {id: string}) => {
    const row = await run(zql.counter.where('id', id).one());
    await mutate.counter.upsert({id, n: (row?.n ?? 0) + 1});
  },
  /** Doubles a counter that is there. */
  double: async ({mutate, run}, {id}: {id: string}) => {
    const row = await run(zql.counter.where('id', id).one());
    if (row) {
      await mutate.counter.update({id, n: row.n * 2});
    }
  },
  /** Adds an item at the end of a list: the order of two of these shows. */
  append: async ({mutate, run}, {id, item}: {id: string; item: number}) => {
    const row = await run(zql.list.where('id', id).one());
    await mutate.list.upsert({id, items: [...(row?.items ?? []), item]});
  },
  createIssue: async (
    {mutate},
    {id, title, rank}: {id: string; title: string; rank: number},
  ) => {
    await mutate.issue.insert({id, title, open: true, rank});
  },
  closeIssue: async ({mutate}, {id}: {id: string}) => {
    await mutate.issue.update({id, open: false});
  },
  deleteIssue: async ({mutate}, {id}: {id: string}) => {
    await mutate.issue.delete({id});
  },
  /** Comments on an issue that is there and open, and on no other. */
  comment: async (
    {mutate, run},
    {id, issueID, body}: {id: string; issueID: string; body: string},
  ) => {
    const row = await run(zql.issue.where('id', issueID).one());
    if (row?.open) {
      await mutate.comment.insert({id, issueID, body});
    }
  },
  /** A row with a compound primary key. */
  join: async (
    {mutate},
    {issueID, userID, role}: {issueID: string; userID: string; role: string},
  ) => {
    await mutate.member.upsert({issueID, userID, role});
  },
  leave: async (
    {mutate},
    {issueID, userID}: {issueID: string; userID: string},
  ) => {
    await mutate.member.delete({issueID, userID});
  },
  /** Bumps, unless the counter is over `max`: then it throws. */
  bumpUpTo: async (tx, {id, max}: {id: string; max: number}) => {
    const row = await tx.run(zql.counter.where('id', id).one());
    if ((row?.n ?? 0) >= max) {
      throw new Error(`counter ${id} is at ${max}`);
    }
    await appMutators.bump(tx, {id});
  },
  /** Writes, then throws. */
  broken: async ({mutate}, {id}: {id: string}) => {
    await mutate.counter.upsert({id, n: 1000});
    throw new Error('broken');
  },
} satisfies Record<string, TestMutator>;

export type AppMutatorName = keyof typeof appMutators;

function noop() {}

/** One `Zero` instance as far as the store goes: its sources and its store. */
export class TestTab {
  readonly main = new IVMSourceBranch(schema.tables);
  readonly context: ZeroContext;
  readonly store: TabStore;
  readonly lc: LogContext;
  readonly log: LogEntry[];
  /** What the hub sent, in order. */
  readonly received: Down[] = [];
  /** What was sent to the hub, in order. */
  readonly sent: Up[] = [];
  /** The number of times views were told of a commit. */
  commits = 0;
  #held: Up[] | undefined;
  readonly #post: (message: Up) => void;

  constructor(
    hub: Hub,
    options: {
      clientID?: string | undefined;
      mutators?: Record<string, TestMutator> | undefined;
      mutationTracker?: MutationTracking | undefined;
      /** Whether ports copy messages, as a `MessagePort` does. */
      copy?: boolean | undefined;
      onFatalError?: ((e: Error) => void) | undefined;
    } = {},
  ) {
    const {lc, log} = testLogContext();
    this.lc = lc;
    this.log = log;
    this.context = new ZeroContext(
      lc,
      this.main,
      () => noop,
      () => noop,
      noop,
      noop,
      noop,
      applyViewUpdates => applyViewUpdates(),
      noop,
      noop,
    );
    this.context.onTransactionCommit(() => {
      this.commits++;
    });
    const [tabPort, hubPort] = inContextPorts<Up, Down>(
      options.copy ? message => structuredClone(message) : undefined,
    );
    hub.connect(hubPort);
    this.#post = message => tabPort.postMessage(message);
    const {received, sent} = this;
    this.store = new TabStore({
      lc,
      // Records what goes over the port.
      port: {
        postMessage: message => {
          sent.push(message);
          if (this.#held) {
            this.#held.push(message);
          } else {
            tabPort.postMessage(message);
          }
        },
        set onmessage(listener: ((event: {data: Down}) => void) | null) {
          tabPort.onmessage =
            listener &&
            (event => {
              received.push(event.data);
              listener(event);
            });
        },
        get onmessage() {
          return tabPort.onmessage;
        },
        close: () => tabPort.close(),
      },
      tables: schema.tables,
      ivmMain: this.main,
      context: this.context,
      mutators: toStoreMutators(lc, options.mutators ?? appMutators),
      mutationTracker: options.mutationTracker,
      clientID: options.clientID,
      onFatalError: options.onFatalError,
    });
  }

  get clientID(): string {
    return this.store.clientID;
  }

  /**
   * Holds back what the store sends to the hub from now on. Returns a
   * function that sends it and stops holding back.
   */
  holdOutgoing(): () => void {
    const held: Up[] = [];
    this.#held = held;
    return () => {
      this.#held = undefined;
      for (const message of held) {
        this.#post(message);
      }
    };
  }

  mutate<N extends AppMutatorName>(
    name: N,
    args: Parameters<(typeof appMutators)[N]>[1],
  ) {
    return this.store.mutate(name, args);
  }

  /** The rows of a table as queries see them, in primary key order. */
  rows(tableName: string): Row[] {
    return this.main.getSource(tableName)?.data.toArray() ?? [];
  }

  /** The rows of every table of the schema and of the tests' aggregates. */
  allRows(): Record<string, Row[]> {
    return Object.fromEntries(
      [...tableNames, ...Object.values(aggregateTables)].map(t => [
        t,
        this.rows(t),
      ]),
    );
  }
}

/** Resolves once everything that was posted or scheduled so far was handled. */
export async function settle(times = 5): Promise<void> {
  for (let i = 0; i < times; i++) {
    await new Promise(resolve => setTimeout(resolve, 0));
  }
}

function cookieOf(version: number): string {
  return version.toString(36).padStart(8, '0');
}

type Connection = {
  readonly tab: TestTab;
  /** The version the server last sent the tab, or knows it to be at. */
  version: number;
  /** Updates are sent one at a time. */
  sending: Promise<void>;
  open: boolean;
};

/**
 * A server for tests: it has the rows, runs the mutators it is pushed and
 * sends every connected client the same steps of its snapshot, each over
 * the client's own connection, as zero-cache does for the clients of one
 * client group. Everything is synced, with the aggregate rows of
 * {@link queries}.
 */
export class FakeServer {
  readonly #lc: LogContext;
  readonly #mutators: Record<string, TabStoreMutator>;
  readonly #keys = new RowKeys(schema.tables);
  #branch = new IVMSourceBranch(schema.tables);
  /** The aggregate rows last sent, by table. */
  #aggregates = new Map<string, Row[]>();
  /** `#steps[v]` takes the snapshot from version `v` to `v + 1`. */
  readonly #steps: {
    rowsPatch: RowPatchOp[];
    lastMutationIDChanges: Record<string, number>;
  }[] = [];
  readonly lastMutationIDs = new Map<string, number>();
  readonly #connections = new Set<Connection>();
  #transacting: Promise<void> = Promise.resolve();
  /** Whether an `update` is sent for a changed row, and not a `put`. */
  sendUpdates = true;
  /** The number of updates clients refused because of their base cookie. */
  baseCookieErrors = 0;
  /** What clients threw at updates, other than that. */
  readonly errors: unknown[] = [];

  constructor(mutators: Record<string, TestMutator> = appMutators) {
    this.#lc = testLogContext().lc;
    this.#mutators = toStoreMutators(this.#lc, mutators);
  }

  get version(): number {
    return this.#steps.length;
  }

  get cookie(): string | null {
    return this.version === 0 ? null : cookieOf(this.version);
  }

  rows(tableName: string): Row[] {
    return (
      this.#aggregates.get(tableName) ??
      this.#branch.getSource(tableName)?.data.toArray() ??
      []
    );
  }

  allRows(): Record<string, Row[]> {
    return Object.fromEntries(
      [...tableNames, ...Object.values(aggregateTables)].map(t => [
        t,
        this.rows(t),
      ]),
    );
  }

  /** Changes rows as something other than a client's mutation would. */
  async change(
    body: (mutate: TransactionMutate<TestSchema>) => Promise<void>,
  ): Promise<void> {
    await this.#transact(tx => body(testTransaction(this.#lc, tx).mutate), {});
  }

  /**
   * Runs the mutations it has not run yet, each a step of the snapshot, as
   * the server does with a push: one that throws is confirmed all the same.
   */
  async push(
    mutations: readonly {
      clientID: string;
      id: number;
      name: string;
      args: ReadonlyJSONValue;
    }[],
  ): Promise<void> {
    for (const {clientID, id, name, args} of mutations) {
      const last = this.lastMutationIDs.get(clientID) ?? 0;
      if (id <= last) {
        continue;
      }
      if (id !== last + 1) {
        throw new Error(
          `Client ${clientID} pushed mutation ${id} after ${last}`,
        );
      }
      this.lastMutationIDs.set(clientID, id);
      await this.#transact(tx => this.#mutators[name](tx, args), {
        [clientID]: id,
      });
    }
    this.flush();
  }

  /** One at a time: each runs on the rows the one before it left. */
  #transact(
    body: (tx: MutationTransaction) => unknown,
    lastMutationIDChanges: Record<string, number>,
  ): Promise<void> {
    const run = this.#transacting.then(() =>
      this.#transactNow(body, lastMutationIDChanges),
    );
    this.#transacting = run;
    return run;
  }

  async #transactNow(
    body: (tx: MutationTransaction) => unknown,
    lastMutationIDChanges: Record<string, number>,
  ): Promise<void> {
    const fork = this.#branch.fork();
    const tx = new BranchMutationTransaction({
      branch: fork,
      keys: this.#keys,
      clientID: 'server',
      mutationID: 0,
      reason: 'optimistic',
      token: undefined,
      isQueryGot: () => false,
    });
    let writes: RowWrite[] = [];
    try {
      await body(tx);
      writes = [...tx.writes.values()];
      this.#branch = fork;
    } catch {
      // The mutation is processed: it did nothing.
    }
    const rowsPatch: RowPatchOp[] = [];
    for (const {table: tableName, key, before} of writes) {
      const after = this.#branch.getSource(tableName)?.data.get(key);
      if (!after) {
        if (before) {
          rowsPatch.push({op: 'del', tableName, id: key});
        }
      } else if (before && this.sendUpdates) {
        // Only the columns that changed, as the server may send them.
        const merge: Record<string, ReadonlyJSONValue> = {};
        for (const [column, value] of Object.entries(after)) {
          if (!deepEqual(value, before[column]) && value !== undefined) {
            merge[column] = value;
          }
        }
        rowsPatch.push({op: 'update', tableName, id: key, merge});
      } else {
        rowsPatch.push({op: 'put', tableName, value: after});
      }
    }
    this.#patchAggregates(rowsPatch);
    this.#steps.push({rowsPatch, lastMutationIDChanges});
  }

  /** The aggregate rows as the server computes them from all rows. */
  #patchAggregates(rowsPatch: RowPatchOp[]): void {
    const issues = this.rows('issue');
    const comments = this.rows('comment');
    const computed = new Map<string, Row[]>([
      [
        aggregateTables.commentCount,
        issues.map(i => ({
          ['issue_id']: i.id,
          [AGGREGATE_VALUE_COLUMN]: comments.filter(c => c.issueID === i.id)
            .length,
        })),
      ],
      [
        aggregateTables.issueCount,
        [{[AGGREGATE_KEY_COLUMN]: 0, [AGGREGATE_VALUE_COLUMN]: issues.length}],
      ],
      [
        aggregateTables.issuesByOpen,
        [true, false]
          .map(open => ({
            open,
            [AGGREGATE_KEY_COLUMN]: groupKey([open]),
            [AGGREGATE_VALUE_COLUMN]: issues.filter(i => i.open === open)
              .length,
          }))
          .filter(group => group[AGGREGATE_VALUE_COLUMN] > 0),
      ],
    ]);
    for (const [tableName, rows] of computed) {
      const keyOf = (row: Row) => this.#keys.id(tableName, row);
      const before = new Map(
        (this.#aggregates.get(tableName) ?? []).map(row => [keyOf(row), row]),
      );
      const sorted = rows.toSorted((a, b) =>
        String(keyOf(a)) < String(keyOf(b)) ? -1 : 1,
      );
      for (const row of sorted) {
        const was = before.get(keyOf(row));
        before.delete(keyOf(row));
        if (!was || !deepEqual(was, row)) {
          rowsPatch.push({op: 'put', tableName, value: row});
        }
      }
      for (const row of before.values()) {
        rowsPatch.push({
          op: 'del',
          tableName,
          id: this.#keys.keyOf(tableName, row),
        });
      }
      this.#aggregates.set(tableName, sorted);
    }
  }

  /**
   * Connects a client: from then on it is sent every step from its store's
   * cookie on, as with the handshake of a real connection.
   */
  async connect(tab: TestTab): Promise<void> {
    const connection: Connection = {
      tab,
      version: 0,
      sending: Promise.resolve(),
      open: true,
    };
    await this.#handshake(connection);
    this.#connections.add(connection);
    this.#send(connection);
  }

  disconnect(tab: TestTab): void {
    for (const connection of this.#connections) {
      if (connection.tab === tab) {
        connection.open = false;
        this.#connections.delete(connection);
      }
    }
  }

  async #handshake(connection: Connection): Promise<void> {
    const cookie = await connection.tab.store.cookie;
    connection.version = cookie === null ? 0 : parseInt(cookie, 36);
  }

  /** Sends every client the steps it does not have. */
  flush(): void {
    for (const connection of this.#connections) {
      this.#send(connection);
    }
  }

  /** Resolves once every client has been sent everything there is. */
  async sent(): Promise<void> {
    for (;;) {
      this.flush();
      const connections = [...this.#connections];
      await Promise.all(connections.map(c => c.sending));
      if (connections.every(c => !c.open || c.version === this.version)) {
        return;
      }
    }
  }

  /**
   * How many steps one update has at most. More than one is several pokes
   * merged into one.
   */
  maxSteps = 1;

  #send(connection: Connection): void {
    connection.sending = connection.sending.then(async () => {
      while (connection.open && connection.version < this.version) {
        const from = connection.version;
        const to = Math.min(this.version, from + this.maxSteps);
        const update: SnapshotUpdate = {
          baseCookie: from === 0 ? null : cookieOf(from),
          cookie: cookieOf(to),
          lastMutationIDChanges: Object.assign(
            {},
            ...this.#steps
              .slice(from, to)
              .map(step => step.lastMutationIDChanges),
          ),
          parts: this.#steps
            .slice(from, to)
            .map(({rowsPatch}) => ({rowsPatch})),
        };
        try {
          await connection.tab.store.applySnapshotUpdate(update);
          connection.version = to;
        } catch (e) {
          if (!connection.open || connection.tab.store.closed) {
            return;
          }
          if (String(e).includes('unexpected base cookie for poke')) {
            // As ZeroConnection does: disconnect, and connect again from
            // the cookie the store has.
            this.baseCookieErrors++;
            await this.#handshake(connection);
          } else {
            this.errors.push(e);
            return;
          }
        }
      }
    });
  }
}
