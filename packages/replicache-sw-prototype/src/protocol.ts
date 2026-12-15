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

/** Tab -> hub. */
export type Up =
  | {type: 'hello'; lockName?: string | undefined}
  | {type: 'mutate'; mutation: Mutation}
  | {type: 'pull'}
  | {type: 'bye'}
  /** Asks for one row by `key`, or else for all rows with `prefix`. */
  | {type: 'read'; id: number; key?: string; prefix?: string};

/** Hub -> tab. A port delivers these in the hub's canonical order. */
export type Down =
  | {type: 'init'; clientGroupID: string; version: number; pending: Mutation[]}
  /**
   * The answer to a `read`. It is not ordered with the other messages by the
   * tab, so it says which `version` of the snapshot it was read from.
   */
  | {type: 'rows'; id: number; version: number; entries: Entry[]}
  | {type: 'mutation'; mutation: Mutation}
  /** The snapshot moved to the next version. */
  | {
      type: 'sync';
      patch: PatchOp[];
      lastMutationIDChanges: Record<string, number>;
    };

/** The part of MessagePort both sides use. Node's MessagePort fits too. */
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
