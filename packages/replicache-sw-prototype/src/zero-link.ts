import type {ChangeDesiredQueriesMessage} from '../../zero-protocol/src/change-desired-queries.ts';
import type {InitConnectionMessage} from '../../zero-protocol/src/connect.ts';
import type {DeleteClientsMessage} from '../../zero-protocol/src/delete-clients.ts';
import type {
  PokeEndBody,
  PokePartBody,
  PokeStartBody,
} from '../../zero-protocol/src/poke.ts';
import type {PushMessage} from '../../zero-protocol/src/push.ts';
import type {UpQueriesPatch} from '../../zero-protocol/src/queries-patch.ts';
import type {Link, LinkHost, MakeLink, Update} from './hub.ts';
import {randomID, type JSONValue, type PatchOp, type Query} from './protocol.ts';

/**
 * The last protocol version whose pokes are JSON `pokePart` messages. Later
 * ones send binary chunks, which this does not read.
 */
const PROTOCOL_VERSION = 51;

/** The part of WebSocket this uses. */
export type Socket = {
  send(data: string): void;
  close(): void;
  onmessage: ((event: {data: unknown}) => void) | null;
  onclose: (() => void) | null;
};

/** Rows live under the keys zero-client gives them, `e/<table>/<id>`. */
export const rowKey = (tableName: string, id: JSONValue | undefined) =>
  `e/${tableName}/${String(id)}`;

type Up =
  | InitConnectionMessage
  | ChangeDesiredQueriesMessage
  | DeleteClientsMessage
  | PushMessage;

type Poke = {start: PokeStartBody; parts: PokePartBody[]};

/**
 * Zero's way: one WebSocket for the client group, owned by the hub. The hub
 * is one more client to the server, with its own ID. It wants the union of
 * what the tabs want, and sends the mutations of all of them, each under
 * the ID of the tab that made it. What the server sends is applied once,
 * by the hub, for all tabs.
 */
export const zeroLink =
  (options: {
    /** For example `wss://zero.example.com`. */
    server: string;
    open?: ((url: string) => Socket) | undefined;
    connectTimeout?: number | undefined;
  }): MakeLink =>
  (host: LinkHost): Link => {
    const {
      server,
      open = url => new WebSocket(url) as Socket,
      connectTimeout = 10_000,
    } = options;
    const clientID = randomID();
    let closed = false;

    /** What the server knows from this connection. */
    type Connection = {
      socket: Socket;
      /** The highest mutation ID sent, per client. */
      mutations: Map<string, number>;
      /** What was asked for, as JSON by hash. */
      queries: Map<string, string>;
      /** The cookie the next poke has to start from. */
      cookie: JSONValue;
      poke: Poke | undefined;
    };
    let connection: Connection | undefined;
    let connecting: Promise<Connection> | undefined;
    /** Tabs seen at some point, to tell the server when one is gone. */
    const seen = new Set<string>();

    const send = (socket: Socket, message: Up) =>
      socket.send(JSON.stringify(message));

    const desired = () =>
      new Map([...host.queries].map(([hash, q]) => [hash, JSON.stringify(q)]));

    const toPatch = (
      from: Map<string, string>,
      to: Map<string, string>,
    ): UpQueriesPatch => [
      ...[...to]
        .filter(([hash, json]) => from.get(hash) !== json)
        .map(([, json]) => ({op: 'put' as const, ...(JSON.parse(json) as Query)})),
      ...[...from.keys()]
        .filter(hash => !to.has(hash))
        .map(hash => ({op: 'del' as const, hash})),
    ];

    function connect(): Promise<Connection> {
      return (connecting ??= new Promise((resolve, reject) => {
        const {clientGroupID, cookie} = host.meta;
        const url = new URL(`/sync/v${PROTOCOL_VERSION}/connect`, server);
        url.searchParams.set('clientID', clientID);
        url.searchParams.set('clientGroupID', clientGroupID);
        url.searchParams.set('baseCookie', cookie === null ? '' : String(cookie));
        // The hub makes no mutations of its own.
        url.searchParams.set('lmid', '0');
        url.searchParams.set('wsid', randomID());
        const socket = open(url.href);
        const timer = setTimeout(() => socket.close(), connectTimeout);
        socket.onmessage = ({data}) => {
          const [type, body] = JSON.parse(data as string);
          if (type === 'connected') {
            clearTimeout(timer);
            const queries = desired();
            send(socket, [
              'initConnection',
              {
                desiredQueriesPatch: toPatch(new Map(), queries),
                activeClients: host.clientIDs,
              },
            ]);
            connection = {
              socket,
              mutations: new Map(),
              queries,
              cookie,
              poke: undefined,
            };
            resolve(connection);
          } else if (connection?.socket === socket) {
            receive(connection, type, body);
          }
        };
        socket.onclose = () => {
          clearTimeout(timer);
          connecting = undefined;
          if (connection?.socket === socket) {
            connection = undefined;
            // Not for a failed connect: the hub hears of that from `sync`
            // and waits before it tries again.
            if (!closed) {
              host.wake();
            }
          }
          reject(new Error('socket closed'));
        };
      }));
    }

    function receive(c: Connection, type: string, body: unknown): void {
      switch (type) {
        case 'pokeStart':
          c.poke = {start: body as PokeStartBody, parts: []};
          break;
        case 'pokePart':
          c.poke?.parts.push(body as PokePartBody);
          break;
        case 'pokeEnd': {
          const {poke} = c;
          const end = body as PokeEndBody;
          c.poke = undefined;
          if (!poke || end.cancel) {
            break;
          }
          if (poke.start.baseCookie !== c.cookie) {
            // Not a continuation of what we have. Start over.
            c.socket.close();
            break;
          }
          c.cookie = end.cookie;
          // In the order received: the hub applies one at a time.
          const update = toUpdate(poke.parts, end.cookie);
          void host.apply(update).then(() => {
            // Confirmed mutations may have been the last of a tab that is
            // gone, which `sync` tells the server.
            if (!closed && Object.keys(update.lastMutationIDChanges).length > 0) {
              host.wake();
            }
          });
          break;
        }
        case 'error':
          c.socket.close();
          break;
      }
    }

    return {
      async sync() {
        const c = await connect();
        const {clientGroupID} = host.meta;

        const unsent = host.pending.filter(
          m => m.id > (c.mutations.get(m.clientID) ?? 0),
        );
        if (unsent.length > 0) {
          send(c.socket, [
            'push',
            {
              clientGroupID,
              mutations: unsent.map(m => ({
                type: 'custom',
                id: m.id,
                clientID: m.clientID,
                name: m.name,
                args: [m.args],
                timestamp: m.timestamp,
              })),
              pushVersion: 1,
              timestamp: Date.now(),
              requestID: randomID(),
            },
          ]);
          unsent.forEach(m => c.mutations.set(m.clientID, m.id));
        }

        const queries = desired();
        const desiredQueriesPatch = toPatch(c.queries, queries);
        if (desiredQueriesPatch.length > 0) {
          send(c.socket, ['changeDesiredQueries', {desiredQueriesPatch}]);
          c.queries = queries;
        }

        // A tab that is gone and has nothing pending will not be heard of
        // again, so the server can forget it.
        const alive = new Set(host.clientIDs);
        const pending = new Set(host.pending.map(m => m.clientID));
        // Pending mutations can be of tabs from before this hub started.
        [...alive, ...pending].forEach(id => seen.add(id));
        const gone = [...seen].filter(id => !alive.has(id) && !pending.has(id));
        if (gone.length > 0) {
          send(c.socket, ['deleteClients', {clientIDs: gone}]);
          gone.forEach(id => seen.delete(id));
        }
      },

      close() {
        closed = true;
        connection?.socket.close();
      },
    };
  };

function toUpdate(parts: PokePartBody[], cookie: JSONValue): Update {
  const lastMutationIDChanges: Record<string, number> = {};
  const patch: PatchOp[] = [];
  const got: NonNullable<Update['got']> = [];
  for (const part of parts) {
    Object.assign(lastMutationIDChanges, part.lastMutationIDChanges);
    got.push(...(part.gotQueriesPatch ?? []));
    for (const op of part.rowsPatch ?? []) {
      switch (op.op) {
        case 'clear':
          patch.push({op: 'clear'});
          break;
        case 'put':
          patch.push({
            op: 'put',
            key: rowKey(op.tableName, op.value.id as JSONValue | undefined),
            value: op.value as JSONValue,
          });
          break;
        case 'del':
          patch.push({
            op: 'del',
            key: rowKey(op.tableName, op.id.id as JSONValue | undefined),
          });
          break;
        case 'update':
          // Needs the row as it is. Not sent by the server this was tried on.
          throw new Error('update ops are not supported');
      }
    }
  }
  return {cookie, lastMutationIDChanges, patch, got};
}
