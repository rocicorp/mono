import {jsonSchema} from '../../../../shared/src/json-schema.ts';
import type {ReadonlyJSONValue} from '../../../../shared/src/json.ts';
import * as v from '../../../../shared/src/valita.ts';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import type {MutationResult} from '../../../../zero-protocol/src/mutation.ts';
import type {NullableVersion} from '../../../../zero-protocol/src/version.ts';
import type {GotQueryChange, SnapshotUpdate} from '../client-store.ts';

/**
 * One call of a mutator: what the hub orders and stores, what every tab store
 * of the client group runs, and what is pushed to the server.
 */
export type PendingMutation = {
  /** The client that made the call. */
  readonly clientID: string;
  /** The ID of the mutation among those of its client: 1, 2, 3, ... */
  readonly id: number;
  /** The name the mutator is registered under. */
  readonly name: string;
  /** What the mutator was called with, `null` when it was called with nothing. */
  readonly args: ReadonlyJSONValue;
  /** When the call was made, in milliseconds since the epoch (`Date.now()`). */
  readonly timestamp: number;
};

export const pendingMutationSchema: v.Type<PendingMutation> = v.readonlyObject({
  clientID: v.string(),
  id: v.number(),
  name: v.string(),
  args: jsonSchema,
  timestamp: v.number(),
});

/**
 * One change to the rows of the server snapshot, as the hub tells tab stores
 * about it. The hub has resolved what the server sent: a row is whole, and a
 * `clear` removes every row of every table.
 *
 * Applying a list of these a second time, in order, leaves the rows as they
 * were after the first: a tab store that starts while changes commit relies
 * on it (see `init`).
 */
export type RowOp =
  | {readonly op: 'put'; readonly table: string; readonly row: Row}
  /** `id` has at least the columns that identify the row. */
  | {readonly op: 'del'; readonly table: string; readonly id: Row}
  | {readonly op: 'clear'};

/** One change to the mutation results the server reported. */
export type MutationResultOp =
  | {
      readonly op: 'put';
      readonly clientID: string;
      readonly mutationID: number;
      readonly result: MutationResult;
    }
  | {readonly op: 'del'; readonly clientID: string; readonly mutationID: number}
  /** Every result of every client is gone. */
  | {readonly op: 'clear'};

/** Why the hub did not apply a snapshot update. */
export type SnapshotUpdateFailure = {
  readonly kind: 'unexpectedBaseCookie' | 'invalid' | 'storage';
  readonly message: string;
};

/** Tab store to hub. */
export type Up =
  /** The first message of a tab store. The hub answers with `rows` and `init`. */
  | {readonly type: 'hello'; readonly clientID: string}
  /**
   * A mutation the client ran. The hub stores it at the end of its log and
   * then tells every tab store, the sender included, with `mutation`.
   */
  | {readonly type: 'mutate'; readonly mutation: PendingMutation}
  /** Answered with `snapshotUpdateResult`. */
  | {
      readonly type: 'snapshotUpdate';
      readonly requestID: number;
      readonly update: SnapshotUpdate;
    }
  /** Answered with `desiredQueriesResult`. */
  | {
      readonly type: 'desiredQueries';
      readonly requestID: number;
      readonly clientID: string;
    }
  /** The tab store is closing. */
  | {readonly type: 'bye'};

/**
 * Hub to tab store. A port delivers these in the order the hub committed what
 * they are about, which is the same for every tab store.
 */
export type Down =
  /**
   * Before `init`: rows of the server snapshot, by table. Each row of the
   * snapshot is in one `rows` message, as it was when the hub read it. The
   * arrays are the receiver's.
   */
  | {
      readonly type: 'rows';
      readonly rows: readonly (readonly [table: string, rows: Row[]])[];
    }
  /**
   * Once all `rows` were sent. The rows of the `rows` messages with `catchUp`
   * applied are the snapshot at `cookie`, and `pending` and `gotQueries` are
   * of that same moment. Every change after it follows as its own message.
   */
  | {
      readonly type: 'init';
      readonly clientGroupID: string;
      readonly cookie: NullableVersion;
      /**
       * The row changes that committed while the hub was reading the rows,
       * in order. Some of them may be in the rows that were sent already.
       */
      readonly catchUp: readonly RowOp[];
      /** The log of pending mutations, in the hub's order. */
      readonly pending: readonly PendingMutation[];
      /** The hashes of the got queries, in order. */
      readonly gotQueries: readonly string[];
    }
  /** The hub stored `mutation` at the end of its log. */
  | {readonly type: 'mutation'; readonly mutation: PendingMutation}
  /** The hub applied a snapshot update. */
  | {
      readonly type: 'snapshot';
      readonly cookie: string;
      readonly lastMutationIDChanges: Readonly<Record<string, number>>;
      readonly rows: readonly RowOp[];
      /** What became got or stopped being got, by hash order. */
      readonly gotQueryChanges: readonly GotQueryChange[];
      readonly mutationResults: readonly MutationResultOp[];
    }
  /**
   * The answer to `snapshotUpdate`: without `failure` the snapshot is at or
   * past the update's cookie, and the `snapshot` message that took it there
   * was sent before this.
   */
  | {
      readonly type: 'snapshotUpdateResult';
      readonly requestID: number;
      readonly failure?: SnapshotUpdateFailure | undefined;
    }
  /** The answer to `desiredQueries`: the hashes, in order. */
  | {
      readonly type: 'desiredQueriesResult';
      readonly requestID: number;
      readonly hashes: readonly string[];
    }
  /** The hub can no longer store what it is given, and has stopped. */
  | {readonly type: 'failed'; readonly message: string};

/**
 * The part of a `MessagePort` the hub and a tab store use. Messages arrive
 * in the order they were posted, and none arrives before `onmessage` is set.
 *
 * A message is data: neither side may change a message it posted or
 * received, so that it makes no difference whether the port copies messages
 * (a `MessagePort`) or not ({@link inContextPorts}).
 */
export interface Port<Out, In> {
  postMessage(message: Out): void;
  onmessage: ((event: {readonly data: In}) => void) | null;
  /**
   * Nothing is delivered to this side after this, and nothing it posts is
   * sent. What it posted before is still delivered to the other side.
   */
  close(): void;
}

/** The port a tab store talks to the hub with. */
export type TabPort = Port<Up, Down>;
/** The hub's end of a tab store's port. */
export type HubPort = Port<Down, Up>;

class InContextPort<Out, In> implements Port<Out, In> {
  readonly #copy: <T>(message: T) => T;
  readonly #queue: In[] = [];
  #other: InContextPort<In, Out> | undefined;
  #onmessage: ((event: {readonly data: In}) => void) | null = null;
  #flushScheduled = false;
  #closed = false;

  constructor(copy: <T>(message: T) => T) {
    this.#copy = copy;
  }

  connect(other: InContextPort<In, Out>): void {
    this.#other = other;
  }

  postMessage(message: Out): void {
    if (this.#closed) {
      return;
    }
    this.#other?.deliver(this.#copy(message));
  }

  deliver(message: In): void {
    if (this.#closed) {
      return;
    }
    this.#queue.push(message);
    this.#scheduleFlush();
  }

  get onmessage(): ((event: {readonly data: In}) => void) | null {
    return this.#onmessage;
  }

  // Like a MessagePort, it holds messages until there is a listener.
  set onmessage(listener: ((event: {readonly data: In}) => void) | null) {
    this.#onmessage = listener;
    this.#scheduleFlush();
  }

  close(): void {
    if (this.#closed) {
      return;
    }
    // What was posted before this is still delivered to the other side,
    // and what the other side posts from now on is dropped: see `deliver`.
    this.#closed = true;
    this.#queue.length = 0;
  }

  #scheduleFlush(): void {
    if (this.#flushScheduled || !this.#onmessage || this.#queue.length === 0) {
      return;
    }
    this.#flushScheduled = true;
    queueMicrotask(this.#flush);
  }

  // One message per microtask, so that what a listener throws is reported
  // without holding back the messages after it.
  #flush = (): void => {
    this.#flushScheduled = false;
    const listener = this.#onmessage;
    if (!listener || this.#closed) {
      return;
    }
    const message = this.#queue.shift();
    if (message === undefined) {
      return;
    }
    this.#scheduleFlush();
    listener({data: message});
  };
}

/**
 * Two connected ports in one JavaScript context, for a hub that runs next to
 * its tab stores. Messages are delivered asynchronously and in order, like
 * those of a `MessageChannel`.
 *
 * @param copy Applied to every message when it is posted. By default a
 *   message is delivered as the object that was posted.
 */
export function inContextPorts<A, B>(
  copy: <T>(message: T) => T = message => message,
): [Port<A, B>, Port<B, A>] {
  const a = new InContextPort<A, B>(copy);
  const b = new InContextPort<B, A>(copy);
  a.connect(b);
  b.connect(a);
  return [a, b];
}

/** The strings of `items` in order. */
export function sortedStrings(items: Iterable<string>): string[] {
  const sorted = [...items];
  sorted.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return sorted;
}

/**
 * The hub was given a snapshot update that does not start at the snapshot it
 * has. The message starts with that of Replicache's poke error, which callers
 * look for.
 */
export class UnexpectedBaseCookieError extends Error {
  override readonly name = 'UnexpectedBaseCookieError';

  /** The message of the error for an update from `baseCookie`. */
  static message(
    baseCookie: NullableVersion,
    cookie: string,
    storedCookie: NullableVersion,
  ): string {
    return `unexpected base cookie for poke: ${JSON.stringify({
      baseCookie,
      cookie,
    })}, the snapshot is at ${JSON.stringify(storedCookie)}`;
  }
}

/** The hub could not make sense of a snapshot update. Nothing was applied. */
export class InvalidSnapshotUpdateError extends Error {
  override readonly name = 'InvalidSnapshotUpdateError';
}

/** The hub's storage failed. */
export class HubStorageError extends Error {
  override readonly name = 'HubStorageError';
}

/** The tab store or the hub was closed. */
export class StoreClosedError extends Error {
  override readonly name = 'StoreClosedError';

  constructor(what: string) {
    super(`${what} is closed`);
  }
}

export function errorFromFailure(failure: SnapshotUpdateFailure): Error {
  switch (failure.kind) {
    case 'unexpectedBaseCookie':
      return new UnexpectedBaseCookieError(failure.message);
    case 'invalid':
      return new InvalidSnapshotUpdateError(failure.message);
    case 'storage':
      return new HubStorageError(failure.message);
  }
}
