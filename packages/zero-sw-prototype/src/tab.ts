import {deepEqual} from '../../shared/src/json.ts';
import {resolver, type Resolver} from '../../shared/src/resolver.ts';
import {mapAST, type AST} from '../../zero-protocol/src/ast.ts';
import type {MutationResponse} from '../../zero-protocol/src/push.ts';
import {
  hashOfAST,
  hashOfNameAndArgs,
} from '../../zero-protocol/src/query-hash.ts';
import {clientToServer} from '../../zero-schema/src/name-mapper.ts';
import type {TableSchema} from '../../zero-schema/src/table-schema.ts';
import type {Schema} from '../../zero-types/src/schema.ts';
import type {CustomQueryID} from '../../zql/src/query/named.ts';
import type {
  AttachPipeline,
  CommitListener,
  GotCallback,
} from '../../zql/src/query/query-delegate.ts';
import {parseTTL, type TTL} from '../../zql/src/query/ttl.ts';
import {
  randomID,
  type Down,
  type JSONValue,
  type Message,
  type Mutation,
  type Port,
  type Query,
  type Row,
  type RowPatch,
  type Up,
} from './protocol.ts';
import {
  keyOf,
  LocalDelegate,
  Sources,
  transact,
  write,
  type Keyed,
  type Mutators,
  type Ran,
} from './sources.ts';

export type {Mutators};

export type MutationResult =
  | {type: 'success'}
  | {type: 'error'; message: string; details?: unknown};

type Mutate<S extends Schema, M extends Mutators<S>> = {
  [K in keyof M]: (args: Parameters<M[K]>[1]) => {
    /** The mutator ran here and what it wrote is showing. */
    client: Promise<MutationResult>;
    /** The server ran it. */
    server: Promise<MutationResult>;
  };
};

/**
 * What the app's queries run on: the tab's rows, with the views told when
 * they changed, and the hub told what the views want from the server.
 */
class TabDelegate extends LocalDelegate {
  readonly #desire: (query: Query, got: GotCallback | undefined) => () => void;
  readonly #toServer: (ast: AST) => AST;
  readonly #listeners = new Set<CommitListener>();
  readonly #deferred = new Set<AttachPipeline>();
  #ready = false;

  constructor(
    sources: Sources,
    tables: Record<string, TableSchema>,
    desire: (query: Query, got: GotCallback | undefined) => () => void,
  ) {
    super(sources);
    this.#desire = desire;
    const names = clientToServer(tables);
    this.#toServer = ast => mapAST(ast, names);
  }

  override addServerQuery(ast: AST, ttl: TTL, got?: GotCallback) {
    const query = {hash: hashOfAST(ast), ast: this.#toServer(ast)};
    return this.#desire({...query, ttl: parseTTL(ttl)}, got);
  }

  override addCustomQuery(
    _ast: AST,
    {name, args}: CustomQueryID,
    ttl: TTL,
    got?: GotCallback,
  ) {
    const hash = hashOfNameAndArgs(name, args);
    return this.#desire(
      {hash, name, args: args as JSONValue[], ttl: parseTTL(ttl)},
      got,
    );
  }

  override onTransactionCommit(listener: CommitListener) {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  }

  /** Changes the rows, by `change`, as one step for every view. */
  commit(change: () => void): void {
    this.batchViewUpdates(() => {
      change();
      this.#listeners.forEach(listener => listener());
    });
  }

  // Views made before the rows are here are built once they are, so that
  // the rows are loaded once and not pushed through every view.
  override get pipelinesReady() {
    return this.#ready;
  }

  override onPipelinesReady(attach: AttachPipeline) {
    this.#deferred.add(attach);
    return () => this.#deferred.delete(attach);
  }

  markReady(): void {
    this.commit(() => {
      const releases = [...this.#deferred].map(attach => attach());
      this.#deferred.clear();
      this.#ready = true;
      releases.forEach(release => release());
    });
  }
}

export type TabOptions<S extends Schema, M extends Mutators<S>> = {
  port: Port<Up, Down>;
  schema: S;
  mutators: M;
  auth?: string | undefined;
  /** The server refused the token. Answer with `setAuth`. */
  onNeedsAuth?: ((message: string) => void) | undefined;
  /** The Web Lock this tab holds, by which the hub learns it is gone. */
  lockName?: string | undefined;
};

/**
 * The part of Zero that runs in a tab: queries and mutators. The only copy
 * of the data it has is in the ZQL sources its queries read. They hold the
 * server snapshot with every pending mutation run on top, in the hub's
 * order, then the tab's own that the hub has not ordered yet.
 *
 * What the server snapshot has in place of the rows that pending mutations
 * changed is kept on the side (`#synced`). That is all it takes to get back
 * to the snapshot, and so to rebase: fork the sources, put those rows back,
 * apply what the server sent, run the mutators again, and give the sources
 * the rows that differ.
 */
export class Tab<S extends Schema, M extends Mutators<S>> {
  readonly clientID = randomID();
  readonly mutate: Mutate<S, M>;
  readonly materialize: TabDelegate['materialize'];
  readonly run: TabDelegate['run'];
  readonly preload: TabDelegate['preload'];
  /** The rows and pending mutations the hub had are here. */
  readonly ready: Promise<void>;

  readonly #port: Port<Up, Down>;
  readonly #schema: S;
  readonly #mutators: M;
  readonly #onNeedsAuth: ((message: string) => void) | undefined;
  readonly #sources: Sources;
  readonly #delegate: TabDelegate;
  /** For each row a pending mutation wrote: what the snapshot has. */
  #synced: Keyed<Row | undefined> = new Map();
  /** Pending, in the order the hub gave them. */
  #ordered: Mutation[] = [];
  /** Our own after those, which the hub has not ordered yet. */
  #unacked: Mutation[] = [];
  #lastMutationID = 0;
  readonly #results = new Map<number, Resolver<MutationResult>>();
  /** By hash: who wants the query here, to be told when the rows are in. */
  readonly #queries = new Map<string, Set<GotCallback | undefined>>();
  #got = new Set<string>();
  /** Everything that changes the sources, one at a time. */
  #tail: Promise<unknown>;
  #closed = false;

  constructor(options: TabOptions<S, M>) {
    const {port, schema, mutators, auth, lockName} = options;
    this.#port = port;
    this.#schema = schema;
    this.#mutators = mutators;
    this.#onNeedsAuth = options.onNeedsAuth;
    this.#sources = new Sources(schema.tables);
    this.#delegate = new TabDelegate(this.#sources, schema.tables, (q, got) =>
      this.#desire(q, got),
    );
    const delegate = this.#delegate;
    this.materialize = delegate.materialize.bind(delegate);
    this.run = delegate.run.bind(delegate);
    this.preload = delegate.preload.bind(delegate);

    const ready = resolver<void>();
    this.#tail = this.ready = ready.promise;
    port.onmessage = ({data}: Message<Down>) => {
      if (this.#closed) {
        return;
      }
      switch (data.type) {
        case 'rows':
          // Nothing reads the sources yet.
          this.#sources.get(data.table)?.pushAdds(data.rows);
          break;
        case 'init':
          this.#ordered = data.pending;
          this.#setGot(data.got);
          void this.#rebase([]).then(() => {
            this.#delegate.markReady();
            ready.resolve();
          });
          break;
        default:
          this.#enqueue(() => this.#receive(data));
      }
    };
    port.postMessage({type: 'hello', clientID: this.clientID, lockName, auth});

    this.mutate = Object.fromEntries(
      Object.keys(mutators).map(name => [
        name,
        (args: JSONValue) => this.#mutate(name, args),
      ]),
    ) as Mutate<S, M>;
  }

  /** Mutations that the server has not confirmed. */
  get pendingCount(): number {
    return this.#ordered.length + this.#unacked.length;
  }

  /** Of those, our own that the hub has not stored yet. */
  get unackedCount(): number {
    return this.#unacked.length;
  }


  /** The rows of a table as queries see them, in primary key order. */
  rows(table: keyof S['tables'] & string): Row[] {
    return this.#sources.get(table)?.data.toArray() ?? [];
  }

  setAuth(auth: string | undefined): void {
    this.#port.postMessage({type: 'auth', auth});
  }

  close(): void {
    this.#closed = true;
    this.#port.postMessage({type: 'bye'});
    this.#port.close();
  }

  #enqueue<R>(job: () => R | Promise<R>): Promise<R> {
    const run = this.#tail.then(job);
    this.#tail = run.catch(e => console.error('tab', e));
    return run;
  }

  #desire(query: Query, got: GotCallback | undefined): () => void {
    let wanted = this.#queries.get(query.hash);
    if (!wanted) {
      this.#queries.set(query.hash, (wanted = new Set()));
      this.#port.postMessage({type: 'queries', put: [query]});
    }
    // A caller may want the same query twice, with the same callback.
    const entry: GotCallback | undefined = got && (value => got(value));
    wanted.add(entry);
    entry?.(this.#got.has(query.hash));
    return () => {
      wanted.delete(entry);
      if (wanted.size === 0 && this.#queries.get(query.hash) === wanted) {
        this.#queries.delete(query.hash);
        if (!this.#closed) {
          this.#port.postMessage({type: 'queries', del: [query.hash]});
        }
      }
    };
  }

  #setGot(hashes: string[]): void {
    const before = this.#got;
    const got = (this.#got = new Set(hashes));
    for (const hash of new Set([...before, ...got])) {
      if (before.has(hash) !== got.has(hash)) {
        this.#queries.get(hash)?.forEach(entry => entry?.(got.has(hash)));
      }
    }
  }

  #mutate(name: string, args: JSONValue) {
    const server = resolver<MutationResult>();
    // Nobody has to look at it.
    server.promise.catch(() => {});
    const client = this.#enqueue(async (): Promise<MutationResult> => {
      const mutation: Mutation = {
        clientID: this.clientID,
        id: this.#lastMutationID + 1,
        name,
        args,
        timestamp: Date.now(),
      };
      // It is the last there is, so it runs on what is showing.
      const ran = await this.#run(this.#sources, mutation, 'optimistic');
      if ('error' in ran) {
        const result = {type: 'error' as const, message: String(ran.error)};
        server.resolve(result);
        return result;
      }
      this.#lastMutationID = mutation.id;
      this.#unacked.push(mutation);
      this.#results.set(mutation.id, server);
      this.#delegate.commit(() => this.#keep(this.#sources, ran));
      this.#port.postMessage({type: 'mutate', mutation});
      return {type: 'success'};
    });
    return {client, server: server.promise};
  }

  async #receive(message: Down): Promise<void> {
    switch (message.type) {
      case 'mutation': {
        const {mutation} = message;
        if (mutation.clientID === this.clientID) {
          // Where the hub put it is where it already is here: after what
          // the hub ordered before it, and before the rest of our own.
          this.#unacked.shift();
          this.#ordered.push(mutation);
          break;
        }
        this.#ordered.push(mutation);
        if (this.#unacked.length > 0) {
          // It goes before our own, which may now do something else.
          await this.#rebase([]);
          break;
        }
        const ran = await this.#run(this.#sources, mutation, 'rebase');
        if (!('error' in ran)) {
          this.#delegate.commit(() => this.#keep(this.#sources, ran));
        }
        break;
      }
      case 'sync': {
        const {patch, lastMutationIDChanges, results} = message;
        const before = this.#ordered.length;
        this.#ordered = this.#ordered.filter(
          m => m.id > (lastMutationIDChanges[m.clientID] ?? 0),
        );
        if (patch.length > 0 || this.#ordered.length < before) {
          await this.#rebase(patch);
        }
        for (const {clientID, id, result} of results) {
          if (clientID === this.clientID) {
            this.#settle(id, result);
          }
        }
        // The server does not have to say more than that it ran.
        for (const id of this.#results.keys()) {
          if (id <= (lastMutationIDChanges[this.clientID] ?? 0)) {
            this.#settle(id, {});
          }
        }
        if (message.got) {
          this.#setGot(message.got);
        }
        break;
      }
      case 'needsAuth':
        this.#onNeedsAuth?.(message.message);
        break;
    }
  }

  #settle(id: number, result: MutationResponse['result']): void {
    this.#results.get(id)?.resolve(
      'error' in result
        ? {
            type: 'error',
            message: ('message' in result && result.message) || result.error,
            details: 'details' in result ? result.details : undefined,
          }
        : {type: 'success'},
    );
    this.#results.delete(id);
  }

  #run(base: Sources, mutation: Mutation, reason: 'optimistic' | 'rebase') {
    return transact(this.#schema, this.#mutators, base, mutation, reason);
  }

  /** Gives `target` what a mutator wrote, and notes what was there. */
  #keep(target: Sources, ran: Ran, synced = this.#synced): void {
    for (const [key, entry] of ran.wrote) {
      if (!synced.has(key)) {
        synced.set(key, entry);
      }
      target.take(ran.fork, entry.table, entry.id);
    }
  }

  /**
   * Brings the sources to: the snapshot, with `patch` applied, with all
   * pending mutations run on that. Only rows that end up different are
   * written to the sources, so views hear of nothing else.
   */
  async #rebase(patch: RowPatch[]): Promise<void> {
    const pending = [...this.#ordered, ...this.#unacked];
    const direct = this.#synced.size === 0 && pending.length === 0;
    if (direct && patch.length === 0) {
      return;
    }
    // With nothing pending the sources are the snapshot.
    const fork = direct ? this.#sources : this.#sources.fork();
    const touched: Keyed<unknown> = new Map(this.#synced);
    const apply = () => {
      for (const {table, id, value} of this.#synced.values()) {
        write(fork.get(table)!, fork.row(table, id), value);
      }
      for (const op of patch) {
        if (op.op === 'clear') {
          for (const table of Object.keys(this.#schema.tables)) {
            const source = fork.get(table)!;
            const {primaryKey} = this.#schema.tables[table];
            for (const row of source.data.toArray()) {
              touched.set(keyOf(table, primaryKey, row), {table, id: row, value: 0});
              write(source, row, undefined);
            }
          }
          continue;
        }
        const {table} = op;
        const id = op.op === 'put' ? op.row : op.id;
        const source = fork.get(table);
        if (!source) {
          continue;
        }
        const {primaryKey} = this.#schema.tables[table];
        touched.set(keyOf(table, primaryKey, id), {table, id, value: 0});
        const prev = source.data.get(id);
        const next = op.op === 'put' ? op.row : undefined;
        if (!(prev && next && deepEqual(prev, next))) {
          write(source, prev, next);
        }
      }
    };
    if (direct) {
      this.#delegate.commit(apply);
      return;
    }
    apply();
    const synced: Keyed<Row | undefined> = new Map();
    for (const mutation of pending) {
      const ran = await this.#run(fork, mutation, 'rebase');
      if (!('error' in ran)) {
        this.#keep(fork, ran, synced);
      }
    }
    this.#synced = synced;
    this.#delegate.commit(() => {
      for (const {table, id} of [...touched.values(), ...synced.values()]) {
        this.#sources.take(fork, table, id);
      }
    });
  }
}
