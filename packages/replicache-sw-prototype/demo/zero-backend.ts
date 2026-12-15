import type {Downstream} from '../../zero-protocol/src/down.ts';
import type {PokePartBody} from '../../zero-protocol/src/poke.ts';
import type {Upstream} from '../../zero-protocol/src/up.ts';
import type {Entry, JSONValue, Mutators, WriteTx} from '../src/mod.ts';
import type {Socket} from '../src/zero-link.ts';
import {zeroMutators} from './zero-mutators.ts';

type Row = {id: string; [column: string]: JSONValue};

/** What the server has sent to a client group, and for which cookie. */
type CVR = {
  cookie: string | null;
  rows: Map<string, string>;
  lmids: Map<string, number>;
};

type Group = {
  lmids: Map<string, number>;
  /** By client ID, then query hash: the name of the table it wants. */
  desired: Map<string, Map<string, string>>;
  cvr: CVR;
};

type Connection = {
  socket: Socket;
  group: Group;
  clientID: string;
  got: Set<string>;
  clear: boolean;
};

/**
 * Stands in for zero-cache, in memory. It speaks the messages of
 * zero-protocol that the hub's link uses, with pokes as JSON parts, and
 * knows one kind of query: all rows of a table. It is not zero-cache: no
 * auth, no schema, no query expiry, one connection per client group at a
 * time.
 */
export class ZeroBackend {
  readonly rows = new Map<string, Row>();
  readonly groups = new Map<string, Group>();
  readonly connections = new Set<Connection>();
  /** Connections ever opened. */
  opened = 0;
  /** Client IDs the server was told are gone. */
  readonly deleted: string[] = [];
  /** Refuses connections, like a server that is down. */
  down = false;
  #version = 0;
  #tail: Promise<unknown> = Promise.resolve();

  entries(): Entry[] {
    return [...this.rows].sort(([a], [b]) => (a < b ? -1 : 1));
  }

  /** A change from somewhere else. */
  set(table: string, row: Row | undefined, id = row!.id): void {
    const key = `e/${table}/${id}`;
    if (row) {
      this.rows.set(key, row);
    } else {
      this.rows.delete(key);
    }
    this.#flushAll();
  }

  dropAll(): void {
    this.connections.forEach(c => c.socket.close());
  }

  connect(url: string, socket: Socket): void {
    if (this.down) {
      socket.close();
      return;
    }
    this.opened++;
    const params = new URL(url).searchParams;
    const clientID = params.get('clientID')!;
    const baseCookie = params.get('baseCookie') || null;
    let group = this.groups.get(params.get('clientGroupID')!);
    if (!group) {
      group = {
        lmids: new Map(),
        desired: new Map(),
        cvr: {cookie: null, rows: new Map(), lmids: new Map()},
      };
      this.groups.set(params.get('clientGroupID')!, group);
    }
    const known = baseCookie === group.cvr.cookie;
    if (!known) {
      // The client is not where we think it is. Send everything again.
      group.cvr = {cookie: baseCookie, rows: new Map(), lmids: new Map()};
    }
    const connection: Connection = {
      socket,
      group,
      clientID,
      got: new Set(),
      clear: !known && baseCookie !== null,
    };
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
        .catch(e => console.error('zero backend', e));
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
            desired.set(op.hash, op.args![0] as string);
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
        for (const mutation of message[1].mutations) {
          const {clientID, id, name, args} = mutation;
          const last = group.lmids.get(clientID) ?? 0;
          if (id <= last) {
            continue;
          }
          if (id !== last + 1) {
            throw new Error(`${clientID}: got mutation ${id}, want ${last + 1}`);
          }
          await (zeroMutators as Mutators)[name](this.#tx(clientID), args[0]);
          group.lmids.set(clientID, id);
        }
        this.#flushAll();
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
    const queries = new Map([...desired.values()].flatMap(d => [...d]));
    const tables = new Set(queries.values());
    const tableOf = (key: string) => key.split('/')[1];

    const rowsPatch: NonNullable<PokePartBody['rowsPatch']> = [];
    if (c.clear) {
      rowsPatch.push({op: 'clear'});
    }
    const rows = new Map<string, string>();
    for (const [key, row] of this.rows) {
      if (tables.has(tableOf(key))) {
        const json = JSON.stringify(row);
        rows.set(key, json);
        if (cvr.rows.get(key) !== json) {
          rowsPatch.push({op: 'put', tableName: tableOf(key), value: row});
        }
      }
    }
    for (const key of cvr.rows.keys()) {
      if (!rows.has(key)) {
        const id = key.slice(key.indexOf('/', 2) + 1);
        rowsPatch.push({op: 'del', tableName: tableOf(key), id: {id}});
      }
    }

    const lastMutationIDChanges: Record<string, number> = {};
    for (const [clientID, lmid] of lmids) {
      if (cvr.lmids.get(clientID) !== lmid) {
        lastMutationIDChanges[clientID] = lmid;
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
      {pokeID, lastMutationIDChanges, rowsPatch, gotQueriesPatch},
    ];
    const bytes = new TextEncoder().encode(JSON.stringify(parts));
    const cut = Math.floor(bytes.length / 2);
    for (const piece of [bytes.subarray(0, cut), bytes.subarray(cut)]) {
      const chunk = new Uint8Array(piece.length + 1);
      chunk.set(piece, 1);
      c.socket.send(chunk.buffer);
    }
    this.#send(c, ['pokeEnd', {pokeID, cookie}]);
    c.group.cvr = {cookie, rows, lmids: new Map(lmids)};
    c.got = new Set(queries.keys());
    c.clear = false;
  }

  #tx(clientID: string): WriteTx {
    const {rows} = this;
    const get = (key: string) => rows.get(key) as JSONValue | undefined;
    return {
      clientID,
      get: key => Promise.resolve(get(key)),
      has: key => Promise.resolve(rows.has(key)),
      scan: ({prefix = ''} = {}) =>
        Promise.resolve(
          this.entries().filter(([key]) => key.startsWith(prefix)),
        ),
      set: (key, value) => {
        rows.set(key, value as Row);
        return Promise.resolve();
      },
      del: key => Promise.resolve(rows.delete(key)),
    };
  }
}
