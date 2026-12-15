import type {LogContext} from '@rocicorp/logger';
import {compareCookies} from '../../../../replicache/src/cookies.ts';
import type {Store} from '../../../../replicache/src/kv/store.ts';
import {makeClientID} from '../../../../replicache/src/persist/make-client-id.ts';
import {unreachable} from '../../../../shared/src/asserts.ts';
import {hasOwn} from '../../../../shared/src/has-own.ts';
import type {ReadonlyJSONObject} from '../../../../shared/src/json.ts';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import type {PrimaryKey} from '../../../../zero-protocol/src/primary-key.ts';
import type {QueriesPatchOp} from '../../../../zero-protocol/src/queries-patch.ts';
import type {RowPatchOp} from '../../../../zero-protocol/src/row-patch.ts';
import {isAggregateTableName} from '../../../../zql/src/builder/builder.ts';
import type {GotQueryChange, SnapshotUpdate} from '../client-store.ts';
import {
  aggregateRowKey,
  desiredQueriesPrefixForClient,
  GOT_QUERIES_KEY_PREFIX,
  ROW_KEY_PREFIXES,
  sourceNameFromKey,
  toDesiredQueriesKey,
  toGotQueriesKey,
  toPrimaryKeyString,
} from '../keys.ts';
import {
  InvalidSnapshotUpdateError,
  sortedStrings,
  UnexpectedBaseCookieError,
  type Down,
  type HubPort,
  type MutationResultOp,
  type PendingMutation,
  type RowOp,
  type SnapshotUpdateFailure,
  type Up,
} from './hub-protocol.ts';
import {
  Storage,
  type LogEntry,
  type StorageMeta,
  type StorageWrite,
} from './storage.ts';

/**
 * What the hub has to know about the tables of the client schema. It is
 * data, so that it can be given to a worker.
 */
export type HubTables = Readonly<
  Record<string, {readonly primaryKey: PrimaryKey}>
>;

export type HubOptions = {
  readonly lc: LogContext;
  /**
   * Where the hub stores everything. The hub is its one user, and closes it
   * when it is closed.
   */
  readonly store: Store;
  /** `schema.tables` of the client schema, or just their primary keys. */
  readonly tables: HubTables;
  /** See `Storage`. */
  readonly pageBytes?: number | undefined;
};

/** The key prefix of every desired query, whatever the client. */
const DESIRED_QUERIES_KEY_PREFIX = desiredQueriesPrefixForClient('').slice(
  0,
  -1,
);

type Client = {
  readonly port: HubPort;
  /** Set by `hello`. */
  clientID: string | undefined;
  /**
   * - `new`: has not said `hello`.
   * - `starting`: is being sent the rows. Row changes that commit are kept
   *   in `catchUp`, and answers in `held`, until `init` was sent.
   * - `live`: gets every change as it commits.
   */
  state: 'new' | 'starting' | 'live' | 'gone';
  catchUp: RowOp[];
  held: Down[];
};

/**
 * The one owner of a database: of its storage, of the snapshot the server
 * last sent, and of the order of the mutations that are pending on it. Every
 * tab store of the database is connected to it by a port, and it talks to
 * them by messages only (see `hub-protocol.ts`).
 *
 * It never runs a mutator or a query and holds no rows in memory: its state
 * beside storage is the cookie, the client group ID, the log of pending
 * mutations, and the hashes of the got and the desired queries.
 *
 * Everything that changes storage runs one at a time, and tab stores are
 * told of a change once it is stored, in that order. A tab store that
 * starts gets the rows of the snapshot in chunks while changes go on.
 */
export class Hub {
  readonly #lc: LogContext;
  readonly #store: Store;
  readonly #storage: Storage;
  readonly #tables: HubTables;
  readonly #clients = new Set<Client>();

  #meta: StorageMeta | undefined;
  #log: LogEntry[] = [];
  #gotQueries = new Set<string>();
  /** By client ID. A client with none has no entry. */
  #desiredQueries = new Map<string, Set<string>>();

  /** Storage writes and what is told about them, one at a time. */
  #tail: Promise<unknown>;
  #failure: string | undefined;
  #closed = false;

  /**
   * Resolves once storage was read. Rejects when it cannot be, and the hub
   * has then failed.
   */
  readonly ready: Promise<void>;

  constructor(options: HubOptions) {
    this.#lc = options.lc.withContext('Hub');
    this.#store = options.store;
    this.#storage = new Storage(options.store, options.pageBytes);
    this.#tables = options.tables;
    this.ready = this.#load();
    this.#tail = this.ready.catch(e => this.#fail('reading storage', e));
  }

  async #load(): Promise<void> {
    const {meta, log} = await this.#storage.open();
    this.#log = log;
    for (const [key] of await this.#storage.scan(GOT_QUERIES_KEY_PREFIX)) {
      this.#gotQueries.add(key.slice(GOT_QUERIES_KEY_PREFIX.length));
    }
    for (const [key] of await this.#storage.scan(DESIRED_QUERIES_KEY_PREFIX)) {
      // d/<clientID>/<hash>. A client ID has no slash.
      const slash = key.indexOf('/', DESIRED_QUERIES_KEY_PREFIX.length);
      const clientID = key.slice(DESIRED_QUERIES_KEY_PREFIX.length, slash);
      addTo(this.#desiredQueries, clientID, key.slice(slash + 1));
    }
    if (meta) {
      this.#meta = meta;
    } else {
      const newMeta = {clientGroupID: makeClientID(), cookie: null};
      await this.#storage.write(tx => tx.setMeta(newMeta));
      this.#meta = newMeta;
    }
    this.#lc.debug?.(
      'opened at cookie',
      this.#meta.cookie,
      'with',
      log.length,
      'pending mutations',
    );
  }

  /** The IDs of the clients whose tab stores are connected, oldest first. */
  get clientIDs(): string[] {
    const ids: string[] = [];
    for (const {clientID} of this.#clients) {
      if (clientID !== undefined) {
        ids.push(clientID);
      }
    }
    return ids;
  }

  get closed(): boolean {
    return this.#closed;
  }

  /**
   * Makes `port` the port of a tab store. The tab store starts with `hello`.
   */
  connect(port: HubPort): void {
    const client: Client = {
      port,
      clientID: undefined,
      state: 'new',
      catchUp: [],
      held: [],
    };
    this.#clients.add(client);
    port.onmessage = ({data}) => this.#receive(client, data);
  }

  /**
   * Stops the hub, once what it is storing is stored, and closes its ports
   * and its store.
   */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    await this.#tail;
    for (const client of this.#clients) {
      client.state = 'gone';
      client.port.close();
    }
    this.#clients.clear();
    await this.#store.close();
  }

  #receive(client: Client, message: Up): void {
    if (this.#closed || client.state === 'gone') {
      return;
    }
    if (this.#failure !== undefined) {
      client.port.postMessage({type: 'failed', message: this.#failure});
      return;
    }
    if (message.type !== 'hello' && client.state === 'new') {
      this.#lc.error?.('A port sent', message.type, 'before hello');
      return;
    }
    switch (message.type) {
      case 'hello':
        if (client.state !== 'new') {
          this.#lc.error?.('Client', client.clientID, 'said hello twice');
          return;
        }
        client.clientID = message.clientID;
        // From here on the client is told of every commit: until it has the
        // rows, by `catchUp`.
        client.state = 'starting';
        void this.#start(client);
        break;
      case 'mutate': {
        const {mutation} = message;
        if (mutation.clientID !== client.clientID) {
          this.#lc.error?.(
            'Client',
            client.clientID,
            'sent a mutation of client',
            mutation.clientID,
          );
          return;
        }
        void this.#serial(() => this.#append(mutation)).catch(e =>
          this.#fail('storing a mutation', e),
        );
        break;
      }
      case 'snapshotUpdate': {
        const {requestID, update} = message;
        void this.#serial(async () => {
          const failure = await this.#applySnapshotUpdate(update);
          this.#answer(client, {
            type: 'snapshotUpdateResult',
            requestID,
            failure,
          });
        });
        break;
      }
      case 'desiredQueries': {
        const {requestID, clientID} = message;
        // In line, so that it is as of the updates the client sent before.
        void this.#serial(() => {
          const hashes = sortedStrings(
            this.#desiredQueries.get(clientID) ?? [],
          );
          this.#answer(client, {
            type: 'desiredQueriesResult',
            requestID,
            hashes,
          });
        });
        break;
      }
      case 'bye':
        this.#lc.debug?.('Client', client.clientID, 'left');
        client.state = 'gone';
        this.#clients.delete(client);
        client.port.close();
        break;
      default:
        unreachable(message);
    }
  }

  /**
   * Runs `job` after everything before it, whether that failed or not.
   * Nothing runs once the hub has failed or is closed.
   */
  #serial<R>(job: () => R | Promise<R>): Promise<R | undefined> {
    const run = this.#tail.then(() =>
      this.#failure !== undefined || this.#closed ? undefined : job(),
    );
    this.#tail = run.catch(() => {});
    return run;
  }

  #fail(doing: string, e: unknown): void {
    if (this.#failure !== undefined) {
      return;
    }
    this.#failure = `The hub failed ${doing}: ${String(e)}`;
    this.#lc.error?.(this.#failure, e);
    for (const client of this.#clients) {
      client.port.postMessage({type: 'failed', message: this.#failure});
    }
  }

  /** Sends `message` to `client` once it is past `init`. */
  #answer(client: Client, message: Down): void {
    switch (client.state) {
      case 'starting':
        client.held.push(message);
        break;
      case 'live':
        client.port.postMessage(message);
        break;
    }
  }

  /**
   * Gives a client that said `hello` one consistent history: the rows, page
   * by page as they are when the page is read, then with `init` the row
   * changes that committed meanwhile and everything else as of that moment,
   * then every change after it.
   *
   * Each page is read on its own, so commits go on in between. What makes
   * the rows consistent is that the changes of those commits are applied
   * again by the client, in order, whether or not a page had them already:
   * see `RowOp`.
   */
  async #start(client: Client): Promise<void> {
    try {
      await this.ready;
      for (const prefix of ROW_KEY_PREFIXES) {
        // The key after every key with the prefix.
        const end =
          prefix.slice(0, -1) +
          String.fromCharCode(prefix.charCodeAt(prefix.length - 1) + 1);
        for (let from: string | undefined = prefix; from !== undefined;) {
          if (this.#stopped(client)) {
            return;
          }
          const {entries, next} = await this.#storage.readChunk(from, end);
          from = next;
          if (entries.length > 0 && !this.#stopped(client)) {
            client.port.postMessage({type: 'rows', rows: byTable(entries)});
          }
        }
      }
      await this.#serial(() => {
        if (this.#stopped(client)) {
          return;
        }
        const {clientGroupID, cookie} = this.#loadedMeta();
        client.port.postMessage({
          type: 'init',
          clientGroupID,
          cookie,
          catchUp: client.catchUp,
          pending: this.#log.map(entry => entry.mutation),
          gotQueries: sortedStrings(this.#gotQueries),
        });
        client.state = 'live';
        client.catchUp = [];
        for (const message of client.held) {
          client.port.postMessage(message);
        }
        client.held = [];
      });
    } catch (e) {
      this.#fail('reading the rows for a client', e);
    }
  }

  #stopped(client: Client): boolean {
    return (
      this.#closed || this.#failure !== undefined || client.state === 'gone'
    );
  }

  #loadedMeta(): StorageMeta {
    if (!this.#meta) {
      throw new Error('The hub has not read its storage');
    }
    return this.#meta;
  }

  /** Durable before any tab store is told, the sender included. */
  async #append(mutation: PendingMutation): Promise<void> {
    const entry = await this.#storage.write(tx => tx.appendMutation(mutation));
    this.#log.push(entry);
    for (const client of this.#clients) {
      // A client that is starting gets the log with `init`.
      if (client.state === 'live') {
        client.port.postMessage({type: 'mutation', mutation});
      }
    }
  }

  /**
   * Applies `update` if it is the next step of the snapshot, in one storage
   * transaction, and tells every tab store. Several clients are sent the
   * same steps by the server, so a step that the snapshot is at or past
   * already is not applied again, and is not a failure.
   */
  async #applySnapshotUpdate(
    update: SnapshotUpdate,
  ): Promise<SnapshotUpdateFailure | undefined> {
    const meta = this.#loadedMeta();
    const {baseCookie, cookie, lastMutationIDChanges} = update;
    const lc = this.#lc.withContext('cookie', cookie);
    try {
      if (baseCookie !== meta.cookie) {
        if (compareCookies(cookie, meta.cookie) <= 0) {
          lc.debug?.('the snapshot is at', meta.cookie, 'already');
          return undefined;
        }
        throw new UnexpectedBaseCookieError(
          UnexpectedBaseCookieError.message(baseCookie, cookie, meta.cookie),
        );
      }
      const order = compareCookies(cookie, meta.cookie);
      if (order < 0) {
        throw new InvalidSnapshotUpdateError(
          `Received cookie ${JSON.stringify(cookie)} is < than last snapshot cookie ${JSON.stringify(meta.cookie)}; ignoring client view`,
        );
      }
      if (order === 0) {
        // As Replicache has it: the same snapshot again changes nothing.
        if (
          update.parts.length > 0 ||
          Object.keys(lastMutationIDChanges).length > 0
        ) {
          lc.error?.('the cookie did not change, but the update is not empty');
        }
        return undefined;
      }

      const confirmed = (entry: LogEntry) =>
        entry.mutation.id <=
        (hasOwn(lastMutationIDChanges, entry.mutation.clientID)
          ? lastMutationIDChanges[entry.mutation.clientID]
          : 0);
      const newMeta = {...meta, cookie};
      const applied = await this.#storage.write(async tx => {
        const patch = new SnapshotPatch(tx, this.#tables, {
          gotQueries: this.#gotQueries,
          desiredQueries: this.#desiredQueries,
        });
        for (const part of update.parts) {
          await patch.apply(part);
        }
        tx.setMeta(newMeta);
        tx.removeMutations(this.#log.filter(confirmed).map(entry => entry.seq));
        return patch;
      });

      const gotQueryChanges = gotChanges(this.#gotQueries, applied.gotQueries);
      this.#meta = newMeta;
      this.#log = this.#log.filter(entry => !confirmed(entry));
      this.#gotQueries = applied.gotQueries;
      this.#desiredQueries = applied.desiredQueries;

      const message: Down = {
        type: 'snapshot',
        cookie,
        lastMutationIDChanges,
        rows: applied.rowOps,
        gotQueryChanges,
        mutationResults: applied.resultOps,
      };
      for (const client of this.#clients) {
        if (client.state === 'live') {
          client.port.postMessage(message);
        } else if (client.state === 'starting') {
          // The rest of the update is in what `init` has.
          for (const op of applied.rowOps) {
            client.catchUp.push(op);
          }
        }
      }
      return undefined;
    } catch (e) {
      if (e instanceof UnexpectedBaseCookieError) {
        lc.debug?.(e.message);
        return {kind: 'unexpectedBaseCookie', message: e.message};
      }
      if (e instanceof InvalidSnapshotUpdateError) {
        lc.error?.('could not apply a snapshot update', e);
        return {kind: 'invalid', message: e.message};
      }
      // Nothing of the update is stored, and nobody was told of it: the
      // hub is still at the snapshot it was at.
      lc.error?.('could not store a snapshot update', e);
      return {kind: 'storage', message: String(e)};
    }
  }
}

/**
 * The changes of the parts of a snapshot update, made to a storage
 * transaction as they are applied, with what tab stores are told of them.
 */
class SnapshotPatch {
  readonly #tx: StorageWrite;
  readonly #tables: HubTables;
  gotQueries: Set<string>;
  desiredQueries: Map<string, Set<string>>;
  readonly rowOps: RowOp[] = [];
  readonly resultOps: MutationResultOp[] = [];

  constructor(
    tx: StorageWrite,
    tables: HubTables,
    before: {
      readonly gotQueries: ReadonlySet<string>;
      readonly desiredQueries: ReadonlyMap<string, ReadonlySet<string>>;
    },
  ) {
    this.#tx = tx;
    this.#tables = tables;
    // Copies: what the hub has stays as it is until the update is stored.
    this.gotQueries = new Set(before.gotQueries);
    this.desiredQueries = new Map(
      Array.from(before.desiredQueries, ([clientID, hashes]) => [
        clientID,
        new Set(hashes),
      ]),
    );
  }

  /** In the order `SnapshotUpdatePart` says. */
  async apply(part: SnapshotUpdate['parts'][number]): Promise<void> {
    if (part.desiredQueriesPatches) {
      for (const [clientID, patch] of Object.entries(
        part.desiredQueriesPatches,
      )) {
        for (const op of patch) {
          this.#applyQueryOp(
            op,
            hash => toDesiredQueriesKey(clientID, hash),
            hash => addTo(this.desiredQueries, clientID, hash),
            hash => deleteFrom(this.desiredQueries, clientID, hash),
          );
        }
      }
    }
    if (part.gotQueriesPatch) {
      for (const op of part.gotQueriesPatch) {
        this.#applyQueryOp(
          op,
          toGotQueriesKey,
          hash => this.gotQueries.add(hash),
          hash => this.gotQueries.delete(hash),
        );
      }
    }
    if (part.rowsPatch) {
      for (const op of part.rowsPatch) {
        await this.#applyRowOp(op);
      }
    }
    if (part.mutationsPatch) {
      for (const op of part.mutationsPatch) {
        switch (op.op) {
          case 'put': {
            const {id, result} = op.mutation;
            this.resultOps.push({
              op: 'put',
              clientID: id.clientID,
              mutationID: id.id,
              result,
            });
            break;
          }
          case 'del':
            this.resultOps.push({
              op: 'del',
              clientID: op.id.clientID,
              mutationID: op.id.id,
            });
            break;
          default:
            unreachable(op);
        }
      }
    }
  }

  /** Everything of the snapshot goes, whichever list the `clear` is in. */
  #clear(): void {
    this.#tx.clear();
    this.gotQueries.clear();
    this.desiredQueries.clear();
    this.rowOps.push({op: 'clear'});
    this.resultOps.push({op: 'clear'});
  }

  #applyQueryOp(
    op: QueriesPatchOp,
    toKey: (hash: string) => string,
    add: (hash: string) => void,
    remove: (hash: string) => void,
  ): void {
    switch (op.op) {
      case 'clear':
        this.#clear();
        break;
      case 'put':
        this.#tx.put(toKey(op.hash), null);
        add(op.hash);
        break;
      case 'del':
        this.#tx.del(toKey(op.hash));
        remove(op.hash);
        break;
      default:
        unreachable(op);
    }
  }

  async #applyRowOp(op: RowPatchOp): Promise<void> {
    if (op.op === 'clear') {
      this.#clear();
      return;
    }
    const table = op.tableName;
    const key = this.#rowKey(table, op.op === 'put' ? op.value : op.id);
    switch (op.op) {
      case 'put':
        this.#tx.put(key, op.value);
        this.rowOps.push({op: 'put', table, row: op.value});
        break;
      case 'update': {
        const existing = await this.#tx.get(key);
        const row = mergeUpdate(op, existing as ReadonlyJSONObject | undefined);
        this.#tx.put(key, row);
        this.rowOps.push({op: 'put', table, row});
        break;
      }
      case 'del':
        this.#tx.del(key);
        this.rowOps.push({op: 'del', table, id: op.id});
        break;
      default:
        unreachable(op);
    }
  }

  /** The key the row is stored at: the one Replicache had it at. */
  #rowKey(table: string, row: Row): string {
    try {
      if (isAggregateTableName(table)) {
        return aggregateRowKey(table, row);
      }
      if (!hasOwn(this.#tables, table)) {
        throw new Error(`there is no table ${table}`);
      }
      return toPrimaryKeyString(table, this.#tables[table].primaryKey, row);
    } catch (e) {
      throw new InvalidSnapshotUpdateError(
        `Invalid row of table ${table}: ${e instanceof Error ? e.message : String(e)}`,
      );
    }
  }
}

/**
 * The row an `update` makes of the row that is there, as Replicache made
 * it: the columns of `existing` and then of `merge`, of both only those
 * `constrain` names when it names any.
 */
function mergeUpdate(
  op: Extract<RowPatchOp, {op: 'update'}>,
  existing: ReadonlyJSONObject | undefined,
): ReadonlyJSONObject {
  const {constrain} = op;
  const kept = (column: string) =>
    !constrain || constrain.length === 0 || constrain.includes(column);
  const row: Record<string, ReadonlyJSONObject[string]> = {};
  for (const columns of [existing, op.merge]) {
    if (columns) {
      for (const [column, value] of Object.entries(columns)) {
        if (kept(column)) {
          row[column] = value;
        }
      }
    }
  }
  return row;
}

function addTo(
  byClient: Map<string, Set<string>>,
  clientID: string,
  hash: string,
): void {
  let hashes = byClient.get(clientID);
  if (!hashes) {
    hashes = new Set();
    byClient.set(clientID, hashes);
  }
  hashes.add(hash);
}

function deleteFrom(
  byClient: Map<string, Set<string>>,
  clientID: string,
  hash: string,
): void {
  const hashes = byClient.get(clientID);
  if (hashes?.delete(hash) && hashes.size === 0) {
    byClient.delete(clientID);
  }
}

/** What is got in one and not in the other, by hash order. */
function gotChanges(
  before: ReadonlySet<string>,
  after: ReadonlySet<string>,
): GotQueryChange[] {
  const changes: GotQueryChange[] = [];
  for (const hash of before) {
    if (!after.has(hash)) {
      changes.push({hash, got: false});
    }
  }
  for (const hash of after) {
    if (!before.has(hash)) {
      changes.push({hash, got: true});
    }
  }
  return changes.sort((a, b) => (a.hash < b.hash ? -1 : 1));
}

/** The rows of the entries of row keys, by table, in the order of the keys. */
function byTable(
  entries: readonly (readonly [string, unknown])[],
): [table: string, rows: Row[]][] {
  const tables: [string, Row[]][] = [];
  let last: [string, Row[]] | undefined;
  for (const [key, row] of entries) {
    const table = sourceNameFromKey(key);
    if (last?.[0] !== table) {
      last = [table, []];
      tables.push(last);
    }
    last[1].push(row as Row);
  }
  return tables;
}
