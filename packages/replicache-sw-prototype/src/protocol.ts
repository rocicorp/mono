export type JSONValue =
  | null
  | string
  | boolean
  | number
  | JSONValue[]
  | {[key: string]: JSONValue};

/** Same shape as Replicache's MutationV1, so the push wire format is unchanged. */
export type Mutation = {
  clientID: string;
  id: number;
  name: string;
  args: JSONValue;
  timestamp: number;
};

export type PatchOp =
  | {op: 'put'; key: string; value: JSONValue}
  | {op: 'del'; key: string}
  | {op: 'clear'};

export type Entry = [key: string, value: JSONValue];

/** Replicache's push and pull protocol, version 1, unchanged. */
export type PushRequest = {
  pushVersion: 1;
  schemaVersion: string;
  profileID: string;
  clientGroupID: string;
  mutations: Mutation[];
};

export type PullRequest = {
  pullVersion: 1;
  schemaVersion: string;
  profileID: string;
  clientGroupID: string;
  cookie: JSONValue;
};

export type PullResponse = {
  cookie: JSONValue;
  lastMutationIDChanges: Record<string, number>;
  patch: PatchOp[];
};

export type Request =
  | {push: PushRequest}
  | {pull: PullRequest}
  /** One read transaction on the tab's store. Answered with the values. */
  | {get: string[]}
  /**
   * One write transaction on the tab's store. `seq` grows with every write
   * the hub makes. A tab that gets a write late, after the hub gave up on it
   * and went on with another tab, must not apply it: the store remembers the
   * highest `seq` it took and skips anything at or below it.
   */
  | {seq: number; put: [key: string, value: JSONValue][]; del: string[]};

/**
 * Something a tab wants the server to keep in sync, for servers that sync
 * queries, not everything. `hash` identifies it; the rest is for the server.
 */
export type Query = {
  hash: string;
  name?: string;
  args?: JSONValue[];
  /**
   * How long, in ms, the server keeps the query's rows once no tab wants it.
   * zero-cache keeps them five minutes if this is not given.
   */
  ttl?: number;
};

export type Pusher = (request: PushRequest) => Promise<void>;
export type Puller = (request: PullRequest) => Promise<PullResponse>;

/** Tab -> hub. */
export type Up =
  | {type: 'hello'; clientID: string; lockName?: string | undefined}
  /** Changes what this tab wants synced. What all tabs want is the union. */
  | {type: 'queries'; put?: Query[]; del?: string[]}
  | {type: 'mutate'; mutation: Mutation}
  | {type: 'pull'}
  | {type: 'bye'}
  /** Asks for one row by `key`, or else for all rows with `prefix`. */
  | {type: 'read'; id: number; key?: string; prefix?: string}
  /** The user is looking at this tab: a good one to run requests in. */
  | {type: 'active'}
  /** The outcome of a `request`. */
  | {type: 'response'; id: number; result?: unknown; error?: string};

/** Hub -> tab. A port delivers these in the hub's canonical order. */
export type Down =
  | {
      type: 'init';
      clientGroupID: string;
      version: number;
      pending: Mutation[];
      /** Hashes of the queries whose rows the snapshot holds. */
      got: string[];
    }
  /**
   * The answer to a `read`. It is not ordered with the other messages by the
   * tab, so it says which `version` of the snapshot it was read from.
   */
  | {type: 'rows'; id: number; version: number; entries: Entry[]}
  | {type: 'mutation'; mutation: Mutation}
  /**
   * Asks the tab to do what only a tab can, because the app gave the tab the
   * means: call its pusher or puller, or read or write its store.
   */
  | ({type: 'request'; id: number} & Request)
  /** The snapshot moved to the next version. */
  | {
      type: 'sync';
      patch: PatchOp[];
      lastMutationIDChanges: Record<string, number>;
      /** If it changed: all of what `init` has as `got`. */
      got?: string[];
    };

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
