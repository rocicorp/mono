import type {LogContext} from '@rocicorp/logger';
import {deepFreeze} from '../../../../replicache/src/frozen-json.ts';
import {makeClientID} from '../../../../replicache/src/persist/make-client-id.ts';
import type {
  EphemeralID,
  MutationTrackingData,
} from '../../../../replicache/src/replicache-options.ts';
import {unreachable} from '../../../../shared/src/asserts.ts';
import {hasOwn} from '../../../../shared/src/has-own.ts';
import {
  deepEqual,
  type ReadonlyJSONValue,
} from '../../../../shared/src/json.ts';
import {resolver, type Resolver} from '../../../../shared/src/resolver.ts';
import type {MaybePromise} from '../../../../shared/src/types.ts';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import {
  CRUD_MUTATION_NAME,
  type MutationResult,
} from '../../../../zero-protocol/src/mutation.ts';
import type {NullableVersion} from '../../../../zero-protocol/src/version.ts';
import type {TableSchema} from '../../../../zero-schema/src/table-schema.ts';
import {isAggregateTableName} from '../../../../zql/src/builder/builder.ts';
import type {
  ClientStore,
  GotQueryChange,
  MutationResultChange,
  MutationTransaction,
  RowChange,
  SnapshotUpdate,
} from '../client-store.ts';
import type {ZeroContext} from '../context.ts';
import type {IVMSourceBranch} from '../ivm-branch.ts';
import {
  errorFromFailure,
  HubStorageError,
  sortedStrings,
  StoreClosedError,
  type Down,
  type MutationResultOp,
  type PendingMutation,
  type RowOp,
  type TabPort,
} from './hub-protocol.ts';
import {
  BranchMutationTransaction,
  readRow,
  RowKeys,
  RowMap,
  writeRow,
  type RowWrite,
} from './mutation-transaction.ts';

/**
 * A mutator as the tab store runs it. `args` is what the mutator was called
 * with for the run its call starts (`undefined` when it was called with
 * nothing), and what was stored of that for every other run (`null` then).
 */
export type TabStoreMutator = (
  tx: MutationTransaction,
  args: ReadonlyJSONValue | undefined,
) => MaybePromise<ReadonlyJSONValue | void>;

/**
 * What the tab store tells about the mutations it is asked to run, so that
 * whoever asked can be told what the server made of them. `MutationTracker`
 * is one.
 */
export interface MutationTracking {
  /** A mutator was called. */
  trackMutation(): MutationTrackingData;
  /** The call is the mutation `mutationID` of this client, if it completes. */
  mutationIDAssigned(ephemeralID: EphemeralID, mutationID: number): void;
  /** The call did not become a mutation: the mutator threw `e`, or the store did. */
  rejectMutation(ephemeralID: EphemeralID, e: unknown): void;
}

export type MutateResult = {
  /**
   * Resolves with what the mutator returned once what it wrote is in the
   * rows queries read. Rejects with what it threw: nothing was written then.
   */
  readonly client: Promise<ReadonlyJSONValue | void>;
  /**
   * The tracker's promise of the server's result, when the mutation is
   * tracked.
   */
  readonly server: Promise<unknown> | undefined;
};

export type TabStoreOptions = {
  readonly lc: LogContext;
  /** The port to the hub of the database. Nothing was posted to it yet. */
  readonly port: TabPort;
  /** `schema.tables` of the client schema. */
  readonly tables: Readonly<Record<string, TableSchema>>;
  /** The sources queries read. They have no rows and no version yet. */
  readonly ivmMain: IVMSourceBranch;
  /**
   * The context whose sources `ivmMain` is. Its pipelines should not be
   * ready: the tab store hydrates them once the sources have the rows and
   * the pending mutations of the hub, so that views start with all of it.
   */
  readonly context: Pick<
    ZeroContext,
    'processChanges' | 'hydratePendingPipelines'
  >;
  /**
   * Every mutator by the name it is registered under: those of this client
   * and those other clients of the client group may have run.
   */
  readonly mutators: Readonly<Record<string, TabStoreMutator>>;
  readonly mutationTracker?: MutationTracking | undefined;
  /**
   * The ID of this client. It must be one that was never used with the
   * database: by default it is made up.
   */
  readonly clientID?: string | undefined;
  /**
   * Called when the store can no longer work: the hub failed, or applying a
   * change threw. Every later use of the store rejects.
   */
  readonly onFatalError?: ((e: Error) => void) | undefined;
};

/** A mutator was called by a name no mutator is registered under. */
export class UnknownMutatorError extends Error {
  override readonly name = 'UnknownMutatorError';

  constructor(mutatorName: string) {
    super(`There is no mutator ${mutatorName}`);
  }
}

/** For a row a pending mutation wrote: what the server snapshot has. */
type SyncedRow = {
  readonly table: string;
  readonly key: Row;
  readonly row: Row | undefined;
};

type Ran = {
  readonly fork: IVMSourceBranch;
  readonly writes: RowMap<RowWrite>;
  readonly result: ReadonlyJSONValue | void;
};

type Watcher<T> = {
  readonly listener: (changes: T) => void;
  /** Whether the first call, with what was there already, was made. */
  started: boolean;
};

/**
 * The store of one client: the {@link ClientStore} of a `Zero` instance and
 * what runs its mutations. The hub of the database, which it talks to over
 * a port, has everything that is stored (see `hub.ts`).
 *
 * The only copy of the rows a tab store has is in the IVM sources queries
 * read. They hold the server snapshot with every pending mutation run on
 * top: first those the hub has ordered, of any client of the client group,
 * then this client's own that the hub has not acknowledged yet.
 *
 * Beside the sources it keeps, for each row a pending mutation wrote, what
 * the snapshot has in its place (`#synced`). That is all it takes to get
 * back to the snapshot, and so to rebase: fork the sources, put those rows
 * back, apply what the server changed, run the pending mutations again, and
 * give the sources the rows that ended up different.
 *
 * A mutator never writes to the sources queries read. It runs on a fork,
 * and what it wrote gets to the sources as one change if it returns.
 *
 * Everything that changes the sources runs one at a time.
 */
export class TabStore implements ClientStore {
  readonly clientID: string;

  readonly #lc: LogContext;
  readonly #port: TabPort;
  readonly #tables: Readonly<Record<string, TableSchema>>;
  readonly #keys: RowKeys;
  readonly #main: IVMSourceBranch;
  readonly #context: TabStoreOptions['context'];
  readonly #mutators: Readonly<Record<string, TabStoreMutator>>;
  readonly #tracker: MutationTracking | undefined;
  readonly #onFatalError: ((e: Error) => void) | undefined;

  readonly #ready = resolver<void>();
  #isReady = false;
  /** The rows of the `rows` messages, until `init`. */
  #initialRows: Map<string, Row[]> | undefined = new Map();
  #clientGroupID = '';
  #cookie: NullableVersion = null;
  #auth: string | undefined;

  /** The number of versions the sources have had. */
  #versions = 0;
  /** The aggregate tables that have had rows. See `#allTables`. */
  readonly #aggregateTables = new Set<string>();
  #synced = new RowMap<SyncedRow>();
  /** Pending, in the order the hub gave them. */
  #ordered: PendingMutation[] = [];
  /** Our own after those, which the hub has not acknowledged. */
  readonly #unacked: PendingMutation[] = [];
  #lastMutationID = 0;

  readonly #gotQueries = new Set<string>();
  /** The results of this client's mutations, by mutation ID. */
  readonly #results = new Map<number, MutationResult>();
  readonly #gotWatchers = new Set<Watcher<readonly GotQueryChange[]>>();
  readonly #resultWatchers = new Set<Watcher<Iterable<MutationResultChange>>>();
  readonly #pendingListeners = new Set<() => void>();

  #lastRequestID = 0;
  readonly #snapshotRequests = new Map<number, Resolver<void>>();
  readonly #desiredRequests = new Map<number, Resolver<ReadonlySet<string>>>();

  /** Everything that changes the sources, one at a time. */
  #tail: Promise<unknown> = Promise.resolve();
  #closed = false;
  #failure: Error | undefined;

  constructor(options: TabStoreOptions) {
    this.clientID = options.clientID ?? makeClientID();
    this.#lc = options.lc
      .withContext('TabStore')
      .withContext('clientID', this.clientID);
    this.#port = options.port;
    this.#tables = options.tables;
    this.#keys = new RowKeys(options.tables);
    this.#main = options.ivmMain;
    this.#context = options.context;
    this.#mutators = options.mutators;
    this.#tracker = options.mutationTracker;
    this.#onFatalError = options.onFatalError;
    // Whoever needs it to be ready awaits `ready` or something made of it.
    this.#ready.promise.catch(() => {});

    this.#port.onmessage = ({data}) => this.#receive(data);
    this.#port.postMessage({type: 'hello', clientID: this.clientID});
  }

  /**
   * Resolves once the sources have the rows of the hub with its pending
   * mutations run on them, and the views made until then were hydrated.
   * Rejects when the store was closed or failed before that.
   */
  get ready(): Promise<void> {
    return this.#ready.promise;
  }

  /** The ID of the client group: of the database the hub owns. */
  get clientGroupID(): Promise<string> {
    return this.#ready.promise.then(() => this.#clientGroupID);
  }

  /**
   * The cookie of the server snapshot the rows are made of, `null` before
   * the first.
   */
  get cookie(): Promise<NullableVersion> {
    return this.#ready.promise.then(() => this.#cookie);
  }

  get closed(): boolean {
    return this.#closed;
  }

  /** The auth token mutation transactions are started with from now on. */
  set auth(auth: string | undefined) {
    this.#auth = auth;
  }

  /**
   * The mutations to push to the server: those of the client group the hub
   * has stored and the server has not confirmed, in the hub's order. This
   * client's mutations are among them once the hub acknowledged them.
   */
  pendingMutations(): readonly PendingMutation[] {
    return [...this.#ordered];
  }

  /** This client's mutations that the hub has not acknowledged yet. */
  unackedMutations(): readonly PendingMutation[] {
    return [...this.#unacked];
  }

  /**
   * Calls `listener` when {@link pendingMutations} got mutations to push.
   * Returns a function that stops the calls.
   */
  onPendingMutations(listener: () => void): () => void {
    this.#pendingListeners.add(listener);
    return () => {
      this.#pendingListeners.delete(listener);
    };
  }

  /**
   * Runs the mutator `name` with `args` as the next mutation of this client.
   *
   * As with Replicache: the mutation is tracked unless it is the CRUD
   * mutation, the tracker is told the ID before the mutator runs, and a
   * mutator that throws leaves nothing behind: the tracker is told, the ID
   * is that of the next mutation, and `client` rejects with what it threw.
   */
  mutate(name: string, args?: ReadonlyJSONValue): MutateResult {
    const tracking =
      name === CRUD_MUTATION_NAME ? undefined : this.#tracker?.trackMutation();
    const client = this.#whenReady(async () => {
      try {
        this.#throwIfUnusable();
        const mutation: PendingMutation = {
          clientID: this.clientID,
          id: this.#lastMutationID + 1,
          name,
          args: deepFreeze(args ?? null),
          timestamp: Date.now(),
        };
        if (tracking) {
          this.#tracker?.mutationIDAssigned(tracking.ephemeralID, mutation.id);
        }
        if (!hasOwn(this.#mutators, name)) {
          throw new UnknownMutatorError(name);
        }
        // It is the last there is, so it runs on what queries read.
        const ran = await this.#run(this.#main, mutation, 'optimistic', args);
        this.#throwIfUnusable();
        this.#commit(ran);
        this.#lastMutationID = mutation.id;
        this.#unacked.push(mutation);
        this.#port.postMessage({type: 'mutate', mutation});
        return ran.result;
      } catch (e) {
        if (tracking) {
          this.#tracker?.rejectMutation(tracking.ephemeralID, e);
        }
        throw e;
      }
    });
    return {client, server: tracking?.serverPromise};
  }

  applySnapshotUpdate(update: SnapshotUpdate): Promise<void> {
    if (this.#closed || this.#failure) {
      return Promise.reject(this.#unusableError());
    }
    const requestID = ++this.#lastRequestID;
    const request = resolver<void>();
    this.#snapshotRequests.set(requestID, request);
    this.#port.postMessage({type: 'snapshotUpdate', requestID, update});
    return request.promise;
  }

  watchGotQueries(
    listener: (changes: readonly GotQueryChange[]) => void,
  ): () => void {
    return this.#watch(this.#gotWatchers, listener, () =>
      sortedStrings(this.#gotQueries).map(hash => ({hash, got: true})),
    );
  }

  desiredQueries(clientID: string): Promise<ReadonlySet<string>> {
    if (this.#closed || this.#failure) {
      return Promise.reject(this.#unusableError());
    }
    const requestID = ++this.#lastRequestID;
    const request = resolver<ReadonlySet<string>>();
    this.#desiredRequests.set(requestID, request);
    this.#port.postMessage({type: 'desiredQueries', requestID, clientID});
    return request.promise;
  }

  /**
   * See {@link ClientStore.watchMutationResults}. The store keeps the
   * results of its own client only: `clientID` must be {@link clientID}.
   * The changes of a call are in the order of their mutation IDs.
   */
  watchMutationResults(
    clientID: string,
    listener: (changes: Iterable<MutationResultChange>) => void,
  ): () => void {
    if (clientID !== this.clientID) {
      throw new Error(
        `The store of client ${this.clientID} has no mutation results of client ${clientID}`,
      );
    }
    return this.#watch(this.#resultWatchers, listener, () => {
      const results = [...this.#results];
      results.sort(([a], [b]) => a - b);
      return results.map(([mutationID, result]) => ({mutationID, result}));
    });
  }

  /**
   * Tells the hub this client is gone. Its mutations that the hub has
   * stored stay pending for the other clients of the group to push.
   */
  close(): void {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    this.#lc.debug?.('closing');
    this.#port.postMessage({type: 'bye'});
    this.#port.close();
    this.#rejectAll(new StoreClosedError('The store'));
  }

  // The first call is made once the store is ready, in line with the
  // changes, so that the calls after it are exactly the changes after it.
  #watch<T>(
    watchers: Set<Watcher<T>>,
    listener: (changes: T) => void,
    initial: () => T,
  ): () => void {
    const watcher: Watcher<T> = {listener, started: false};
    watchers.add(watcher);
    this.#whenReady(() => {
      if (watchers.has(watcher)) {
        watcher.started = true;
        this.#notify([watcher], initial());
      }
    }).catch(() => {
      // The store was closed or failed: there is no state to report.
    });
    return () => {
      watchers.delete(watcher);
    };
  }

  #notify<T>(watchers: Iterable<Watcher<T>>, changes: T): void {
    // A copy: a listener may stop watching, or start.
    const current = [...watchers];
    for (const watcher of current) {
      if (watcher.started) {
        try {
          watcher.listener(changes);
        } catch (e) {
          this.#lc.error?.('A listener of the store threw', e);
        }
      }
    }
  }

  #notifyPending(): void {
    const listeners = [...this.#pendingListeners];
    for (const listener of listeners) {
      try {
        listener();
      } catch (e) {
        this.#lc.error?.('A listener of pending mutations threw', e);
      }
    }
  }

  #unusableError(): Error {
    return this.#failure ?? new StoreClosedError('The store');
  }

  #throwIfUnusable(): void {
    if (this.#closed || this.#failure) {
      throw this.#unusableError();
    }
  }

  #rejectAll(e: Error): void {
    this.#ready.reject(e);
    for (const request of this.#snapshotRequests.values()) {
      request.reject(e);
    }
    this.#snapshotRequests.clear();
    for (const request of this.#desiredRequests.values()) {
      request.reject(e);
    }
    this.#desiredRequests.clear();
  }

  #fail(e: unknown): void {
    if (this.#failure || this.#closed) {
      return;
    }
    const failure = e instanceof Error ? e : new Error(String(e));
    this.#failure = failure;
    this.#lc.error?.('The store failed', failure);
    this.#rejectAll(failure);
    this.#onFatalError?.(failure);
  }

  /** Runs `job` after every job before it, whether those threw or not. */
  #enqueue<R>(job: () => MaybePromise<R>): Promise<R> {
    const run = this.#tail.then(job);
    this.#tail = run.catch(() => {});
    return run;
  }

  /** Runs `job` in line once the store is ready. */
  #whenReady<R>(job: () => MaybePromise<R>): Promise<R> {
    return this.#isReady
      ? this.#enqueue(job)
      : this.#ready.promise.then(() => this.#enqueue(job));
  }

  #receive(message: Down): void {
    if (this.#closed || this.#failure) {
      return;
    }
    if (message.type === 'rows') {
      // Nothing reads the sources yet. Kept until `init`, so that each
      // source gets its rows as one batch.
      const initialRows = this.#initialRows;
      if (!initialRows) {
        this.#fail(new Error('The hub sent rows after init'));
        return;
      }
      for (const [table, rows] of message.rows) {
        const all = initialRows.get(table);
        if (all) {
          for (const row of rows) {
            all.push(row);
          }
        } else {
          initialRows.set(table, rows);
        }
      }
      return;
    }
    if (message.type === 'failed') {
      this.#fail(new HubStorageError(message.message));
      return;
    }
    void this.#enqueue(async () => {
      if (this.#closed || this.#failure) {
        return;
      }
      try {
        await this.#handle(message);
      } catch (e) {
        this.#fail(e);
      }
    });
  }

  #handle(
    message: Exclude<Down, {type: 'rows'} | {type: 'failed'}>,
  ): Promise<void> | void {
    switch (message.type) {
      case 'init':
        return this.#init(message);
      case 'mutation':
        return this.#onMutation(message.mutation);
      case 'snapshot':
        return this.#onSnapshot(message);
      case 'snapshotUpdateResult': {
        // In line: the snapshot message of the update was handled.
        const request = this.#snapshotRequests.get(message.requestID);
        this.#snapshotRequests.delete(message.requestID);
        if (message.failure) {
          request?.reject(errorFromFailure(message.failure));
        } else {
          request?.resolve();
        }
        return;
      }
      case 'desiredQueriesResult': {
        const request = this.#desiredRequests.get(message.requestID);
        this.#desiredRequests.delete(message.requestID);
        request?.resolve(new Set(message.hashes));
        return;
      }
      default:
        unreachable(message);
    }
  }

  async #init(message: Extract<Down, {type: 'init'}>): Promise<void> {
    const initialRows = this.#initialRows;
    if (!initialRows) {
      throw new Error('The hub sent init twice');
    }
    this.#initialRows = undefined;
    this.#clientGroupID = message.clientGroupID;
    this.#cookie = message.cookie;
    for (const hash of message.gotQueries) {
      this.#gotQueries.add(hash);
    }

    const changes: RowChange[] = [];
    for (const [table, rows] of initialRows) {
      changes.push({type: 'add', table, rows});
      this.#noteTable(table);
    }
    if (changes.length > 0) {
      this.#process(changes);
    }
    if (message.catchUp.length > 0) {
      this.#applyToSnapshot(message.catchUp);
    }
    this.#ordered = [...message.pending];
    for (const {clientID, id} of this.#ordered) {
      if (clientID === this.clientID) {
        this.#lastMutationID = Math.max(this.#lastMutationID, id);
      }
    }
    if (this.#ordered.length > 0) {
      await this.#rebase([]);
    }
    // Views made so far are built now that the rows are in, and are
    // released together: they start with the rows and the mutations.
    const aggregates = this.#optimisticAggregates();
    await this.#context.hydratePendingPipelines();
    if (
      this.#ordered.length > 0 &&
      this.#optimisticAggregates() !== aggregates
    ) {
      // A mutation moves a synced aggregate only when a view of the
      // aggregate's query has registered it, which those views just did.
      await this.#rebase([]);
    }
    this.#lc.debug?.(
      'ready at cookie',
      this.#cookie,
      'with',
      this.#ordered.length,
      'pending mutations',
    );
    this.#isReady = true;
    this.#ready.resolve();
    if (this.#ordered.length > 0) {
      this.#notifyPending();
    }
  }

  async #onMutation(mutation: PendingMutation): Promise<void> {
    if (mutation.clientID === this.clientID) {
      // Where the hub put it is where it already is here: after what the
      // hub ordered before it, and before the rest of our own.
      const first = this.#unacked.shift();
      if (first?.id !== mutation.id) {
        throw new Error(
          `The hub acknowledged mutation ${mutation.id}, expected ${first?.id}`,
        );
      }
      this.#ordered.push(mutation);
      this.#notifyPending();
      return;
    }
    this.#ordered.push(mutation);
    if (this.#unacked.length > 0) {
      // It goes before our own, which may now do something else.
      await this.#rebase([]);
    } else {
      // It is the last there is.
      const ran = await this.#runPending(this.#main, mutation);
      if (ran) {
        this.#commit(ran);
      }
    }
    this.#notifyPending();
  }

  async #onSnapshot(message: Extract<Down, {type: 'snapshot'}>): Promise<void> {
    const {lastMutationIDChanges, rows} = message;
    this.#cookie = message.cookie;
    const pendingBefore = this.#ordered.length;
    this.#ordered = this.#ordered.filter(
      ({clientID, id}) =>
        !hasOwn(lastMutationIDChanges, clientID) ||
        id > lastMutationIDChanges[clientID],
    );
    const confirmed = this.#ordered.length < pendingBefore;
    if (
      this.#ordered.length === 0 &&
      this.#unacked.length === 0 &&
      this.#synced.size === 0
    ) {
      // The sources are the snapshot.
      if (rows.length > 0) {
        this.#applyToSnapshot(rows);
      }
    } else if (rows.length > 0 || confirmed) {
      await this.#rebase(rows);
    }

    if (message.gotQueryChanges.length > 0) {
      for (const {hash, got} of message.gotQueryChanges) {
        if (got) {
          this.#gotQueries.add(hash);
        } else {
          this.#gotQueries.delete(hash);
        }
      }
      this.#notify(this.#gotWatchers, message.gotQueryChanges);
    }
    const resultChanges = this.#applyResultOps(message.mutationResults);
    if (resultChanges.length > 0) {
      this.#notify(this.#resultWatchers, resultChanges);
    }
  }

  /**
   * Changes the results kept for this client. Returns what is different
   * after all of `ops`, by mutation ID.
   */
  #applyResultOps(ops: readonly MutationResultOp[]): MutationResultChange[] {
    const before = new Map<number, MutationResult | undefined>();
    const touch = (mutationID: number) => {
      if (!before.has(mutationID)) {
        before.set(mutationID, this.#results.get(mutationID));
      }
    };
    for (const op of ops) {
      switch (op.op) {
        case 'clear':
          for (const mutationID of this.#results.keys()) {
            touch(mutationID);
          }
          this.#results.clear();
          break;
        case 'put':
          if (op.clientID === this.clientID) {
            touch(op.mutationID);
            this.#results.set(op.mutationID, op.result);
          }
          break;
        case 'del':
          if (op.clientID === this.clientID) {
            touch(op.mutationID);
            this.#results.delete(op.mutationID);
          }
          break;
        default:
          unreachable(op);
      }
    }
    const changes: MutationResultChange[] = [];
    for (const [mutationID, was] of before) {
      const result = this.#results.get(mutationID);
      if (result !== was && !(result && was && deepEqual(result, was))) {
        changes.push({mutationID, result});
      }
    }
    return changes.sort((a, b) => a.mutationID - b.mutationID);
  }

  /** Makes `changes` the next version of the sources queries read. */
  #process(changes: readonly RowChange[]): void {
    this.#context.processChanges(
      this.#main.version,
      `${this.clientID}/${++this.#versions}`,
      changes,
    );
  }

  /** The number of optimistic aggregates views have registered. */
  #optimisticAggregates(): number {
    let count = 0;
    for (const table of Object.keys(this.#tables)) {
      for (const _ of this.#main.getOptimisticAggregates(table)) {
        count++;
      }
    }
    return count;
  }

  #noteTable(table: string): void {
    if (isAggregateTableName(table)) {
      this.#aggregateTables.add(table);
    }
  }

  /**
   * Every table that can have rows: those of the schema, and the aggregate
   * tables that ever got one. A branch cannot be asked what sources it has.
   */
  *#allTables(): IterableIterator<string> {
    yield* Object.keys(this.#tables);
    yield* this.#aggregateTables;
  }

  /**
   * Runs a mutator on a fork of `base`, which is left as it is. If the
   * mutator throws, so does this, and the fork is of no use.
   */
  async #run(
    base: IVMSourceBranch,
    mutation: PendingMutation,
    reason: 'optimistic' | 'rebase',
    args: ReadonlyJSONValue | undefined,
  ): Promise<Ran> {
    const fork = base.fork();
    const tx = new BranchMutationTransaction({
      branch: fork,
      keys: this.#keys,
      clientID: mutation.clientID,
      mutationID: mutation.id,
      reason,
      token: this.#auth,
      isQueryGot: queryID => this.#gotQueries.has(queryID),
    });
    try {
      const result = await this.#mutators[mutation.name](tx, args);
      return {fork, writes: tx.writes, result};
    } finally {
      tx.end();
    }
  }

  /**
   * Runs a pending mutation again, or for the first time here when it is
   * another client's. As with Replicache, one that cannot run or throws is
   * skipped: it stays pending and the server decides what it does.
   */
  async #runPending(
    base: IVMSourceBranch,
    mutation: PendingMutation,
  ): Promise<Ran | undefined> {
    const {name} = mutation;
    if (!hasOwn(this.#mutators, name)) {
      this.#lc.error?.(`Cannot rebase unknown mutator ${name}`);
      return undefined;
    }
    try {
      return await this.#run(base, mutation, 'rebase', mutation.args);
    } catch (e) {
      this.#lc.info?.(
        `Rebase of mutator ${name} threw, abandoning its prediction`,
        e,
      );
      return undefined;
    }
  }

  /**
   * Gives the sources queries read what a mutator wrote on a fork of them,
   * as one change, and notes what the snapshot has for those rows.
   */
  #commit(ran: Ran): void {
    const changes = new Changes();
    for (const [table, id, {key, before}] of ran.writes.entries()) {
      const after = readRow(ran.fork, table, key);
      if (changes.add(table, before, after) && !this.#synced.has(table, id)) {
        // No pending mutation wrote it before: it was the snapshot's.
        this.#synced.set(table, id, {table, key, row: before});
      }
    }
    this.#flush(changes);
  }

  #flush(changes: Changes): void {
    const list = changes.take();
    if (list.length > 0) {
      for (const {table} of list) {
        this.#noteTable(table);
      }
      this.#process(list);
    }
  }

  /**
   * Applies row changes of the snapshot to the sources queries read, which
   * are the snapshot: nothing is pending. They get one change, of the rows
   * that are different after all of `ops`.
   */
  #applyToSnapshot(ops: readonly RowOp[]): void {
    // What the rows that `ops` are about end up as.
    const result = new RowMap<SyncedRow>();
    for (const op of ops) {
      switch (op.op) {
        case 'clear':
          // A copy: the entries are set while they are gone through.
          const entries = [...result.entries()];
          for (const [table, id, {key}] of entries) {
            result.set(table, id, {table, key, row: undefined});
          }
          for (const table of this.#allTables()) {
            for (const row of this.#main.getSource(table)?.data ?? []) {
              result.set(table, this.#keys.id(table, row), {
                table,
                key: row,
                row: undefined,
              });
            }
          }
          break;
        case 'put':
          result.set(op.table, this.#keys.id(op.table, op.row), {
            table: op.table,
            key: op.row,
            row: op.row,
          });
          break;
        case 'del':
          result.set(op.table, this.#keys.id(op.table, op.id), {
            table: op.table,
            key: op.id,
            row: undefined,
          });
          break;
        default:
          unreachable(op);
      }
    }
    const changes = new Changes();
    for (const {table, key, row} of result.values()) {
      changes.add(table, readRow(this.#main, table, key), row);
    }
    this.#flush(changes);
  }

  /**
   * Brings the sources queries read to: the snapshot, with `ops` applied,
   * with all pending mutations run on that. It is worked out on a fork, and
   * only the rows that end up different are given to the sources, as one
   * change, so views hear of nothing else.
   */
  async #rebase(ops: readonly RowOp[]): Promise<void> {
    const keys = this.#keys;
    let fork = this.#main.fork();
    // Every row that may be different in the fork: by table and ID, its key.
    const touched = new RowMap<Row>();

    // Back to the snapshot.
    for (const [table, id, {key, row}] of this.#synced.entries()) {
      touched.set(table, id, key);
      writeRow(fork, table, readRow(fork, table, key), row);
    }
    // On to the new snapshot.
    for (const op of ops) {
      switch (op.op) {
        case 'clear':
          for (const table of this.#allTables()) {
            const source = fork.getSource(table);
            for (const row of source ? source.data.toArray() : []) {
              touched.set(table, keys.id(table, row), row);
              writeRow(fork, table, row, undefined);
            }
          }
          break;
        case 'put': {
          const {table, row} = op;
          touched.set(table, keys.id(table, row), row);
          this.#noteTable(table);
          writeRow(fork, table, readRow(fork, table, row), row);
          break;
        }
        case 'del': {
          const {table, id} = op;
          touched.set(table, keys.id(table, id), id);
          writeRow(fork, table, readRow(fork, table, id), undefined);
          break;
        }
        default:
          unreachable(op);
      }
    }
    // The pending mutations, each on a fork of its own that takes the place
    // of the fork if the mutator returns.
    const synced = new RowMap<SyncedRow>();
    for (const mutation of [...this.#ordered, ...this.#unacked]) {
      const ran = await this.#runPending(fork, mutation);
      if (ran) {
        for (const [table, id, {key, before}] of ran.writes.entries()) {
          if (!synced.has(table, id)) {
            synced.set(table, id, {table, key, row: before});
          }
          touched.set(table, id, key);
          this.#noteTable(table);
        }
        fork = ran.fork;
      }
    }
    this.#synced = synced;

    const changes = new Changes();
    for (const [table, , key] of touched.entries()) {
      changes.add(
        table,
        readRow(this.#main, table, key),
        readRow(fork, table, key),
      );
    }
    this.#flush(changes);
  }
}

/** Row changes in the making: the new rows of a table are one change. */
class Changes {
  #changes: RowChange[] = [];
  #adds = new Map<string, Row[]>();

  /**
   * Adds the change that makes the row `before` of `table` the row `after`,
   * either of which can be no row. Returns whether there is such a change:
   * whether the two differ.
   */
  add(table: string, before: Row | undefined, after: Row | undefined): boolean {
    if (after === undefined) {
      if (before === undefined) {
        return false;
      }
      this.#changes.push({type: 'remove', table, row: before});
      return true;
    }
    if (before === undefined) {
      const rows = this.#adds.get(table);
      if (rows) {
        rows.push(after);
      } else {
        const newRows = [after];
        this.#adds.set(table, newRows);
        this.#changes.push({type: 'add', table, rows: newRows});
      }
      return true;
    }
    if (before === after || deepEqual(before, after)) {
      return false;
    }
    this.#changes.push({type: 'edit', table, row: after, oldRow: before});
    return true;
  }

  /** The changes so far, which are the caller's from now on. */
  take(): RowChange[] {
    const changes = this.#changes;
    this.#changes = [];
    this.#adds = new Map();
    return changes;
  }
}
