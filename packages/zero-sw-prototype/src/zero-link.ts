import type {ChangeDesiredQueriesMessage} from '../../zero-protocol/src/change-desired-queries.ts';
import {
  encodeSecProtocols,
  type InitConnectionMessage,
} from '../../zero-protocol/src/connect.ts';
import type {DeleteClientsMessage} from '../../zero-protocol/src/delete-clients.ts';
import type {PingMessage} from '../../zero-protocol/src/ping.ts';
import {
  POKE_CHUNK_MESSAGE_TYPE,
  type PokeEndBody,
  type PokePartBody,
  type PokeStartBody,
} from '../../zero-protocol/src/poke.ts';
import {PROTOCOL_VERSION} from '../../zero-protocol/src/protocol-version.ts';
import type {PushMessage} from '../../zero-protocol/src/push.ts';
import type {UpQueriesPatch} from '../../zero-protocol/src/queries-patch.ts';
import type {UpdateAuthMessage} from '../../zero-protocol/src/update-auth.ts';
import {clientSchemaFrom} from '../../zero-schema/src/builder/schema-builder.ts';
import {serverToClient, type NameMapper} from '../../zero-schema/src/name-mapper.ts';
import type {TableSchema} from '../../zero-schema/src/table-schema.ts';
import type {Schema} from '../../zero-types/src/schema.ts';
import type {Link, LinkHost, MakeLink, Update} from './hub.ts';
import {randomID, type JSONValue, type Query, type Row} from './protocol.ts';

/** The part of WebSocket this uses. */
export type Socket = {
  binaryType: string;
  send(data: string | ArrayBuffer): void;
  close(): void;
  onmessage: ((event: {data: unknown}) => void) | null;
  onclose: (() => void) | null;
  onerror: (() => void) | null;
};

type Up =
  | InitConnectionMessage
  | ChangeDesiredQueriesMessage
  | DeleteClientsMessage
  | PushMessage
  | ['ackMutationResponses', {clientID: string; id: number}]
  | UpdateAuthMessage
  | PingMessage;

/** The server refused the token, as opposed to anything else going wrong. */
const AUTH_ERRORS = new Set(['Unauthorized', 'AuthInvalidated']);

type Poke = {
  start: PokeStartBody;
  /** As JSON messages, which servers send to clients before version 52. */
  parts: PokePartBody[];
  /** As pieces of the UTF-8 of one JSON array of parts. */
  chunks: Uint8Array[];
};

/**
 * The one WebSocket to zero-cache for a client group, owned by the hub. The
 * hub is one more client to the server, with its own ID. It wants the union
 * of what the tabs want, and sends the mutations of all of them, each under
 * the ID of the tab that made it. What the server sends is applied once, by
 * the hub, for all tabs.
 *
 * The server names tables and columns its way. Everything on this side of
 * the link has the app's names.
 */
export const zeroLink =
  (options: {
    /** For example `wss://zero.example.com`. */
    server: string;
    /** `schema.tables` of the app's Zero schema. */
    tables: Record<string, TableSchema>;
    /** Who the tabs' tokens are for. zero-cache wants it with a token. */
    userID?: string | undefined;
    open?: ((url: string, protocol: string) => Socket) | undefined;
    connectTimeout?: number | undefined;
    /**
     * A ping is sent this long after the last one. If nothing at all came
     * in between, the connection is taken for dead.
     */
    pingInterval?: number | undefined;
  }): MakeLink =>
  (host: LinkHost): Link => {
    const {
      server,
      tables,
      userID,
      open = (url, protocol) => new WebSocket(url, protocol) as Socket,
      connectTimeout = 10_000,
      pingInterval = 5_000,
    } = options;
    const clientID = randomID();
    const {clientSchema} = clientSchemaFrom({tables} as unknown as Schema);
    const names = serverToClient(tables);
    let closed = false;
    /** The token the server refused, in a box: no token is a token too. */
    let refused: {auth: string | undefined} | undefined;

    /** What the server knows from this connection. */
    type Connection = {
      socket: Socket;
      /** The highest mutation ID sent, per client. */
      mutations: Map<string, number>;
      /** What was asked for, as JSON by hash. */
      queries: Map<string, string>;
      /** The token the server has. */
      auth: string | undefined;
      /** The cookie the next poke has to start from. */
      cookie: JSONValue;
      poke: Poke | undefined;
      /** Whether anything arrived since the last ping. */
      heard: boolean;
      /** Whether the server has answered with more than `connected`. */
      healthy: boolean;
      pinger: ReturnType<typeof setInterval>;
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
        const {auth} = host;
        const url = new URL(`/sync/v${PROTOCOL_VERSION}/connect`, server);
        url.searchParams.set('clientID', clientID);
        url.searchParams.set('clientGroupID', clientGroupID);
        if (userID !== undefined) {
          url.searchParams.set('userID', userID);
        }
        url.searchParams.set('baseCookie', cookie === null ? '' : String(cookie));
        url.searchParams.set('ts', String(Date.now()));
        // The hub makes no mutations of its own.
        url.searchParams.set('lmid', '0');
        url.searchParams.set('wsid', randomID());
        // zero-cache refuses a connection without this header, token or not.
        const socket = open(url.href, encodeSecProtocols(undefined, auth));
        socket.binaryType = 'arraybuffer';
        const timer = setTimeout(() => socket.close(), connectTimeout);
        let pinger: ReturnType<typeof setInterval> | undefined;
        socket.onmessage = ({data}) => {
          if (connection?.socket === socket) {
            connection.heard = true;
          }
          if (data instanceof ArrayBuffer) {
            const message = new Uint8Array(data);
            if (connection?.socket !== socket) {
              return;
            }
            if (message[0] !== POKE_CHUNK_MESSAGE_TYPE || !connection.poke) {
              socket.close();
              return;
            }
            connection.poke.chunks.push(message.subarray(1));
            return;
          }
          const [type, body] = JSON.parse(data as string);
          if (type === 'connected') {
            clearTimeout(timer);
            const queries = desired();
            send(socket, [
              'initConnection',
              {
                desiredQueriesPatch: toPatch(new Map(), queries),
                // Only needed, and only accepted, before the first data.
                ...(cookie === null ? {clientSchema} : {}),
                // Hubs before this one had other IDs. Leaving them out is
                // what lets the server drop what only they asked for.
                activeClients: [clientID, ...host.clientIDs],
              },
            ]);
            pinger = setInterval(() => {
              const c = connection;
              if (c?.socket !== socket) {
                return;
              }
              if (!c.heard) {
                socket.close();
                return;
              }
              c.heard = false;
              send(socket, ['ping', {}]);
            }, pingInterval);
            connection = {
              socket,
              mutations: new Map(),
              queries,
              auth,
              cookie,
              poke: undefined,
              heard: true,
              healthy: false,
              pinger,
            };
            resolve(connection);
          } else if (connection?.socket === socket) {
            receive(connection, type, body);
          } else if (type === 'error') {
            // Refused before it began.
            onError(body, auth);
            socket.close();
          }
        };
        let ended = false;
        // Node's WebSocket reports a refused connection as an error and
        // never as a close. Browsers report both.
        socket.onclose = socket.onerror = () => {
          if (ended) {
            return;
          }
          ended = true;
          socket.close();
          clearTimeout(timer);
          clearInterval(pinger);
          connecting = undefined;
          if (connection?.socket === socket) {
            const {healthy} = connection;
            connection = undefined;
            // Not for a failed connect: the hub hears of that from `sync`.
            // A connection that never got anywhere counts as a failure
            // too, or a server that takes it and then refuses what is sent
            // would be asked again at once, forever.
            if (!closed) {
              host.wake(!healthy);
            }
          }
          reject(new Error('socket closed'));
        };
      }));
    }

    function onError(body: unknown, auth: string | undefined): void {
      const {kind, message, status} = body as {
        kind: string;
        message: string;
        status?: number;
      };
      // zero-cache refuses a token itself, or passes on that the app's
      // server did, when it called it for a push or a query.
      if (AUTH_ERRORS.has(kind) || status === 401 || status === 403) {
        refused = {auth};
        host.needsAuth(message);
      }
    }

    function receive(c: Connection, type: string, body: unknown): void {
      switch (type) {
        case 'pokeStart':
          c.poke = {start: body as PokeStartBody, parts: [], chunks: []};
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
          c.healthy = true;
          // In the order received: the hub applies one at a time.
          const update = toUpdate(
            poke.chunks.length > 0 ? decode(poke.chunks) : poke.parts,
            end.cookie,
            names,
          );
          void host.apply(update).then(() => {
            if (closed) {
              return;
            }
            // The results are with the tabs now, and no tab that is gone
            // will ask for one. The server can drop them.
            const last = new Map<string, number>();
            for (const {clientID, id} of update.results) {
              last.set(clientID, Math.max(id, last.get(clientID) ?? 0));
            }
            if (connection === c) {
              for (const [clientID, id] of last) {
                send(c.socket, ['ackMutationResponses', {clientID, id}]);
              }
            }
            // Confirmed mutations may have been the last of a tab that is
            // gone, which `sync` tells the server.
            if (Object.keys(update.lastMutationIDChanges).length > 0) {
              host.wake();
            }
          });
          break;
        }
        case 'pong':
          c.healthy = true;
          break;
        case 'error':
          c.healthy = false;
          onError(body, c.auth);
          c.socket.close();
          break;
      }
    }

    return {
      async sync() {
        if (refused) {
          if (refused.auth === host.auth) {
            // Until a tab has another token there is nothing to try.
            return;
          }
          refused = undefined;
        }
        const c = await connect();
        const {clientGroupID} = host.meta;

        const {auth} = host;
        if (auth !== c.auth && auth !== undefined) {
          send(c.socket, ['updateAuth', {auth}]);
          c.auth = auth;
        }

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

function decode(chunks: Uint8Array[]): PokePartBody[] {
  // A character can be split between two chunks.
  const decoder = new TextDecoder('utf-8', {fatal: true});
  const text = chunks.map(chunk => decoder.decode(chunk, {stream: true}));
  return JSON.parse(text.join('') + decoder.decode());
}

function toUpdate(
  parts: PokePartBody[],
  cookie: JSONValue,
  names: NameMapper,
): Update {
  const update: Update = {
    cookie,
    lastMutationIDChanges: {},
    patch: [],
    got: [],
    results: [],
  };
  for (const part of parts) {
    Object.assign(update.lastMutationIDChanges, part.lastMutationIDChanges);
    update.got.push(...(part.gotQueriesPatch ?? []));
    for (const op of part.mutationsPatch ?? []) {
      // A `del` says the server dropped a result, which nobody here keeps.
      if (op.op === 'put') {
        const {id, result} = op.mutation;
        update.results.push({clientID: id.clientID, id: id.id, result});
      }
    }
    for (const op of part.rowsPatch ?? []) {
      if (op.op === 'clear') {
        update.patch.push({op: 'clear'});
        continue;
      }
      const table = names.tableNameIfKnown(op.tableName);
      if (table === undefined) {
        // A table the app does not know, as zero-client skips them.
        continue;
      }
      switch (op.op) {
        case 'put':
          update.patch.push({
            op: 'put',
            table,
            row: names.row(op.tableName, op.value) as Row,
          });
          break;
        case 'del':
          update.patch.push({
            op: 'del',
            table,
            id: names.row(op.tableName, op.id) as Row,
          });
          break;
        case 'update':
          // Needs the row as it is. zero-cache has the op in its protocol
          // but its view syncer does not send it.
          throw new Error('update ops are not supported');
      }
    }
  }
  return update;
}
