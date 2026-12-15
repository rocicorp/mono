import {decodeSecProtocols} from '../../zero-protocol/src/connect.ts';
import type {Downstream} from '../../zero-protocol/src/down.ts';
import type {MutationResponse} from '../../zero-protocol/src/push.ts';
import type {PokePartBody} from '../../zero-protocol/src/poke.ts';
import type {Upstream} from '../../zero-protocol/src/up.ts';
import {clientToServer, serverToClient} from '../../zero-schema/src/name-mapper.ts';
import type {Schema} from '../../zero-types/src/schema.ts';
import type {Row} from '../src/protocol.ts';
import {keyOf, Sources, transact, write, type Mutators} from '../src/sources.ts';
import type {Socket} from '../src/zero-link.ts';

type Result = MutationResponse['result'];
type Wanted = {table: string; where?: (row: Row) => boolean};

/** What the server has sent to a client group, and for which cookie. */
type CVR = {
  cookie: string | null;
  rows: Map<string, {table: string; row: Row; json: string}>;
  lmids: Map<string, number>;
  /** Mutation results sent, as `clientID/id`. */
  results: Set<string>;
  /**
   * The client has rows the server does not know of, so the next poke
   * starts by clearing them. It stays so until a poke is sent, however
   * many connections come and go before that.
   */
  clear: boolean;
};

type Group = {
  lmids: Map<string, number>;
  /** By client ID, then query hash. */
  desired: Map<string, Map<string, Wanted[]>>;
  /** Not acknowledged yet. */
  results: {clientID: string; id: number; result: Result}[];
  cvr: CVR;
};

type Connection = {
  socket: Socket;
  group: Group;
  clientID: string;
  got: Set<string>;
};

const emptyCVR = (cookie: string | null): CVR => ({
  cookie,
  rows: new Map(),
  lmids: new Map(),
  results: new Set(),
  clear: cookie !== null,
});

/**
 * Stands in for zero-cache and the app's server, in memory. It speaks the
 * messages of zero-protocol that the hub's link uses, runs the app's
 * mutators on its own rows, and knows the queries by name. It is not
 * zero-cache: no ZQL, no query expiry, one connection per client group.
 */
export class MockZero<S extends Schema> {
  readonly #schema: S;
  readonly #mutators: Mutators<S>;
  readonly #queries: Record<string, (...args: never[]) => Wanted[]>;
  readonly #sources: Sources;
  readonly groups = new Map<string, Group>();
  readonly connections = new Set<Connection>();
  /** Connections ever opened. */
  opened = 0;
  /** Client IDs the server was told are gone. */
  readonly deleted: string[] = [];
  /** Refuses connections, like a server that is down. */
  down = false;
  /** If set, the only token the server takes. */
  token: string | undefined;
  /** Every token it was shown, at connect or later. */
  readonly tokens: (string | undefined)[] = [];
  /** Names of mutators that the server answers with an error. */
  readonly refuses = new Set<string>();
  readonly acked: {clientID: string; id: number}[] = [];
  /** The highest mutation ID taken from each client, ever. */
  readonly pushed = new Map<string, number>();
  #version = 0;
  #tail: Promise<unknown> = Promise.resolve();

  constructor(
    schema: S,
    mutators: Mutators<S>,
    queries: Record<string, (...args: never[]) => Wanted[]>,
  ) {
    this.#schema = schema;
    this.#mutators = mutators;
    this.#queries = queries;
    this.#sources = new Sources(schema.tables);
  }

  rows(table: string): Row[] {
    return this.#sources.get(table)!.data.toArray();
  }

  /** A change from somewhere else. */
  set(table: string, row: Row): void {
    write(this.#sources.get(table)!, this.#sources.row(table, row), row);
    this.#flushAll();
  }

  /** Like `set`, but no client hears of it until something else changes. */
  seed(table: string, row: Row): void {
    write(this.#sources.get(table)!, this.#sources.row(table, row), row);
  }

  /** `id` has the primary key. */
  del(table: string, id: Row): void {
    write(this.#sources.get(table)!, this.#sources.row(table, id), undefined);
    this.#flushAll();
  }

  dropAll(): void {
    this.connections.forEach(c => c.socket.close());
  }

  /** Loses what it knew about its clients, which then start over. */
  forget(): void {
    this.groups.clear();
    this.dropAll();
  }

  connect(url: string, protocol: string, socket: Socket): void {
    if (this.down) {
      socket.close();
      return;
    }
    this.opened++;
    const params = new URL(url).searchParams;
    const clientID = params.get('clientID')!;
    const baseCookie = params.get('baseCookie') || null;
    const {authToken} = decodeSecProtocols(protocol);
    this.tokens.push(authToken);
    if (this.token !== undefined && authToken !== this.token) {
      socket.send(
        JSON.stringify(['error', {kind: 'Unauthorized', message: 'bad token'}]),
      );
      // The client hangs up. Closing here would overtake the message.
      return;
    }
    let group = this.groups.get(params.get('clientGroupID')!);
    if (!group) {
      group = {
        lmids: new Map(),
        desired: new Map(),
        results: [],
        cvr: emptyCVR(null),
      };
      this.groups.set(params.get('clientGroupID')!, group);
    }
    if (baseCookie !== group.cvr.cookie) {
      // The client is not where we think it is. Send everything again.
      group.cvr = emptyCVR(baseCookie);
    }
    const connection: Connection = {socket, group, clientID, got: new Set()};
    this.connections.add(connection);
    socket.onclose = () => {
      this.connections.delete(connection);
      // zero-cache would let these expire.
      group.desired.delete(clientID);
    };
    socket.onmessage = ({data}) => {
      const message = JSON.parse(data as string) as Upstream;
      this.#tail = this.#tail
        .then(() => this.#receive(connection, message))
        .catch(e => console.error('mock zero', e));
    };
    this.#send(connection, ['connected', {wsid: params.get('wsid')!}]);
  }

  async #receive(c: Connection, message: Upstream): Promise<void> {
    const {group} = c;
    switch (message[0]) {
      case 'initConnection':
      case 'changeDesiredQueries': {
        let desired = group.desired.get(c.clientID);
        if (!desired) {
          group.desired.set(c.clientID, (desired = new Map()));
        }
        for (const op of message[1].desiredQueriesPatch) {
          if (op.op === 'put') {
            const args = (op.args ?? []) as never[];
            desired.set(
              op.hash,
              // Of a query sent as ZQL: every row of its table.
              op.ast
                ? [{table: serverToClient(this.#schema.tables).tableName(op.ast.table)}]
                : this.#queries[op.name!](...args),
            );
          } else if (op.op === 'del') {
            desired.delete(op.hash);
          } else {
            desired.clear();
          }
        }
        this.#flush(c);
        break;
      }
      case 'push':
        for (const {clientID, id, name, args} of message[1].mutations) {
          const last = group.lmids.get(clientID) ?? 0;
          if (id <= last) {
            continue;
          }
          if (id !== last + 1) {
            throw new Error(`${clientID}: got mutation ${id}, want ${last + 1}`);
          }
          const mutation = {clientID, id, name, args: args[0] as never, timestamp: 0};
          const ran = this.refuses.has(name)
            ? {error: 'refused'}
            : await transact(this.#schema, this.#mutators, this.#sources, mutation, 'rebase');
          if ('error' in ran) {
            const result = {error: 'app' as const, message: String(ran.error)};
            group.results.push({clientID, id, result});
          } else {
            for (const {table, id} of ran.wrote.values()) {
              this.#sources.take(ran.fork, table, id);
            }
            group.results.push({clientID, id, result: {}});
          }
          // Confirmed either way, as zero-cache does.
          group.lmids.set(clientID, id);
          this.pushed.set(clientID, id);
        }
        this.#flushAll();
        break;
      case 'ackMutationResponses': {
        const {clientID, id} = message[1];
        this.acked.push({clientID, id});
        group.results = group.results.filter(
          r => r.clientID !== clientID || r.id > id,
        );
        break;
      }
      case 'updateAuth':
        this.tokens.push(message[1].auth);
        break;
      case 'ping':
        this.#send(c, ['pong', {}]);
        break;
      case 'deleteClients':
        for (const clientID of message[1].clientIDs ?? []) {
          this.deleted.push(clientID);
          group.lmids.delete(clientID);
          group.cvr.lmids.delete(clientID);
        }
        break;
    }
  }

  #send(c: Connection, message: Downstream): void {
    c.socket.send(JSON.stringify(message));
  }

  #flushAll(): void {
    this.connections.forEach(c => this.#flush(c));
  }

  /** Sends what the client group does not have yet, as one poke. */
  #flush(c: Connection): void {
    const {cvr, lmids, desired} = c.group;
    const {tables} = this.#schema;
    const names = clientToServer(tables);
    const queries = new Map([...desired.values()].flatMap(d => [...d]));

    const rowsPatch: NonNullable<PokePartBody['rowsPatch']> = [];
    if (cvr.clear) {
      rowsPatch.push({op: 'clear'});
    }
    const rows: CVR['rows'] = new Map();
    for (const {table, where = () => true} of [...queries.values()].flat()) {
      for (const row of this.rows(table)) {
        if (where(row)) {
          const key = keyOf(table, tables[table].primaryKey, row);
          rows.set(key, {table, row, json: JSON.stringify(row)});
        }
      }
    }
    for (const [key, {table, row, json}] of rows) {
      if (cvr.rows.get(key)?.json !== json) {
        rowsPatch.push({
          op: 'put',
          tableName: names.tableName(table),
          value: names.row(table, row),
        });
      }
    }
    for (const [key, {table, row}] of cvr.rows) {
      if (!rows.has(key)) {
        const id = Object.fromEntries(
          tables[table].primaryKey.map(column => [column, row[column]]),
        );
        rowsPatch.push({
          op: 'del',
          tableName: names.tableName(table),
          id: names.row(table, id) as never,
        });
      }
    }

    const lastMutationIDChanges: Record<string, number> = {};
    for (const [clientID, lmid] of lmids) {
      if (cvr.lmids.get(clientID) !== lmid) {
        lastMutationIDChanges[clientID] = lmid;
      }
    }

    const results = new Set(cvr.results);
    const mutationsPatch: NonNullable<PokePartBody['mutationsPatch']> = [];
    for (const {clientID, id, result} of c.group.results) {
      if (!results.has(`${clientID}/${id}`)) {
        results.add(`${clientID}/${id}`);
        mutationsPatch.push({
          op: 'put',
          mutation: {id: {clientID, id}, result},
        });
      }
    }

    const gotQueriesPatch: NonNullable<PokePartBody['gotQueriesPatch']> = [
      ...[...queries.keys()]
        .filter(hash => !c.got.has(hash))
        .map(hash => ({op: 'put' as const, hash})),
      ...[...c.got]
        .filter(hash => !queries.has(hash))
        .map(hash => ({op: 'del' as const, hash})),
    ];

    if (
      rowsPatch.length === 0 &&
      gotQueriesPatch.length === 0 &&
      mutationsPatch.length === 0 &&
      Object.keys(lastMutationIDChanges).length === 0
    ) {
      return;
    }
    const pokeID = String(++this.#version);
    const cookie = pokeID.padStart(8, '0');
    this.#send(c, ['pokeStart', {pokeID, baseCookie: cvr.cookie}]);
    // As zero-cache does since protocol 52: the UTF-8 of a JSON array of
    // parts, cut anywhere, each piece after a zero byte.
    const parts: PokePartBody[] = [
      {pokeID, lastMutationIDChanges, rowsPatch, gotQueriesPatch, mutationsPatch},
    ];
    const bytes = new TextEncoder().encode(JSON.stringify(parts));
    const cut = Math.floor(bytes.length / 2);
    for (const piece of [bytes.subarray(0, cut), bytes.subarray(cut)]) {
      const chunk = new Uint8Array(piece.length + 1);
      chunk.set(piece, 1);
      c.socket.send(chunk.buffer);
    }
    this.#send(c, ['pokeEnd', {pokeID, cookie}]);
    c.group.cvr = {cookie, rows, lmids: new Map(lmids), results, clear: false};
    c.got = new Set(queries.keys());
  }
}
