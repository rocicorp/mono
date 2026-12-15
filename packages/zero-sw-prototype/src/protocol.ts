import type {AST} from '../../zero-protocol/src/ast.ts';
import type {Row} from '../../zero-protocol/src/data.ts';
import type {MutationResponse} from '../../zero-protocol/src/push.ts';
import type {TableSchema} from '../../zero-schema/src/table-schema.ts';

export type JSONValue =
  | null
  | string
  | boolean
  | number
  | JSONValue[]
  | {[key: string]: JSONValue};

/** A row, with the columns named as the app's schema names them. */
export type {Row};

/** A call of a custom mutator. The server gets `name` and `args`. */
export type Mutation = {
  clientID: string;
  id: number;
  name: string;
  args: JSONValue;
  timestamp: number;
};

/** What the server said about one mutation, beyond confirming it. */
export type MutationResult = {
  clientID: string;
  id: number;
  result: MutationResponse['result'];
};

/** A change to the server snapshot. `id` has the primary key columns. */
export type RowPatch =
  | {op: 'put'; table: string; row: Row}
  | {op: 'del'; table: string; id: Row}
  | {op: 'clear'};

/** Something a tab wants synced, as zero-cache takes it. */
export type Query = {
  hash: string;
  /** A query the app's server knows by name. */
  name?: string;
  args?: readonly JSONValue[];
  /** Or, for apps that still send ZQL: the query itself. */
  ast?: AST;
  /** How long, in ms, zero-cache keeps the rows once no tab wants them. */
  ttl?: number;
};

/**
 * What the hub has to know about the database. It is data, so that it can
 * be sent to a worker, and the hub needs nothing else of the app.
 */
export type HubConfig = {
  /** Names the database. Zero puts the user ID and the storage key in it. */
  name: string;
  /** For example `wss://zero.example.com`. */
  server: string;
  /** `schema.tables` of the app's Zero schema. */
  tables: Record<string, TableSchema>;
  /** Who the tabs' tokens are for. One database is one user's. */
  userID?: string | undefined;
};

/** Tab -> hub. */
export type Up =
  | {
      type: 'hello';
      clientID: string;
      lockName?: string | undefined;
      auth?: string | undefined;
    }
  /** Changes what this tab wants synced. What all tabs want is the union. */
  | {type: 'queries'; put?: Query[]; del?: string[]}
  | {type: 'mutate'; mutation: Mutation}
  /** A new token, for the one connection all tabs share. */
  | {type: 'auth'; auth: string | undefined}
  | {type: 'bye'};

/** Hub -> tab. A port delivers these in the hub's canonical order. */
export type Down =
  /** Before `init`: all rows of a table in the server snapshot. */
  | {type: 'rows'; table: string; rows: Row[]}
  | {
      type: 'init';
      clientGroupID: string;
      pending: Mutation[];
      /** Hashes of the queries whose rows the snapshot holds. */
      got: string[];
    }
  | {type: 'mutation'; mutation: Mutation}
  /** The snapshot moved on. */
  | {
      type: 'sync';
      patch: RowPatch[];
      lastMutationIDChanges: Record<string, number>;
      results: MutationResult[];
      /** If it changed: all of what `init` has as `got`. */
      got?: string[];
    }
  /** The server refused the token. The hub waits for another. */
  | {type: 'needsAuth'; message: string};

/** The part of MessagePort both sides use. See also `localPorts`. */
export type Port<Out, In> = {
  postMessage(message: Out): void;
  // `any` so that a DOM MessagePort, whose handler wants a full MessageEvent,
  // is assignable. Handlers annotate the event as `Message<In>`.
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  onmessage: ((event: any) => void) | null;
  close(): void;
  /** Brands the port with what it receives. Never set. */
  readonly in?: In;
};

export type Message<T> = {data: T};

type LocalPort<Out, In> = Port<Out, In> & {deliver(message: In): void};

function localPort<Out, In>(other: () => LocalPort<In, Out>): LocalPort<Out, In> {
  const queue: In[] = [];
  let onmessage: ((event: Message<In>) => void) | null = null;
  let closed = false;
  const flush = () => {
    while (onmessage && queue.length > 0) {
      onmessage({data: queue.shift()!});
    }
  };
  return {
    postMessage(message) {
      if (!closed) {
        other().deliver(message);
      }
    },
    deliver(message) {
      queue.push(message);
      queueMicrotask(flush);
    },
    get onmessage() {
      return onmessage;
    },
    // Like a MessagePort, it holds messages until there is a listener.
    set onmessage(listener) {
      onmessage = listener;
      queueMicrotask(flush);
    },
    close() {
      closed = true;
    },
  };
}

/**
 * Two connected ports in one JavaScript context, for where the hub runs next
 * to its only "tab", such as React Native. Unlike a MessageChannel it needs
 * no platform support and does not copy what is sent.
 */
export function localPorts<A, B>(): [Port<A, B>, Port<B, A>] {
  const a: LocalPort<A, B> = localPort(() => b);
  const b: LocalPort<B, A> = localPort(() => a);
  return [a, b];
}

export function randomID(): string {
  let id = '';
  for (let i = 0; i < 4; i++) {
    id += Math.floor(Math.random() * 2 ** 32).toString(16).padStart(8, '0');
  }
  return id;
}

/** The primary key columns of `row`, as a string that identifies the row. */
export const idOf = (primaryKey: readonly string[], row: Row): string =>
  primaryKey.length === 1
    ? String(row[primaryKey[0]])
    : JSON.stringify(primaryKey.map(column => row[column]));
