import type {LogContext, LogLevel} from '@rocicorp/logger';
import {type DeletedClients} from '../../../replicache/src/deleted-clients.ts';
import type {ReplicacheImpl} from '../../../replicache/src/impl.ts';
import {dropDatabase as dropReplicacheDatabase} from '../../../replicache/src/persist/collect-idb-databases.ts';
import type {PullerResult} from '../../../replicache/src/puller.ts';
import type {PusherResult} from '../../../replicache/src/pusher.ts';
import type {
  ClientGroupID,
  ClientID,
} from '../../../replicache/src/sync/ids.ts';
import type {PullRequest} from '../../../replicache/src/sync/pull.ts';
import type {PushRequest} from '../../../replicache/src/sync/push.ts';
import {AbortError} from '../../../shared/src/abort-error.ts';
import {assert, unreachable} from '../../../shared/src/asserts.ts';
import {
  getBrowserGlobal,
  mustGetBrowserGlobal,
} from '../../../shared/src/browser-env.ts';
import type {DocumentVisibilityWatcher} from '../../../shared/src/document-visible.ts';
import {getErrorCauses, getErrorMessage} from '../../../shared/src/error.ts';
import {must} from '../../../shared/src/must.ts';
import {navigator} from '../../../shared/src/navigator.ts';
import {promiseRace} from '../../../shared/src/promise-race.ts';
import {type Resolver, resolver} from '../../../shared/src/resolver.ts';
import {sleep, sleepWithAbort} from '../../../shared/src/sleep.ts';
import {Subscribable} from '../../../shared/src/subscribable.ts';
import * as valita from '../../../shared/src/valita.ts';
import type {Writable} from '../../../shared/src/writable.ts';
import {type ClientSchema} from '../../../zero-protocol/src/client-schema.ts';
import type {ConnectedMessage} from '../../../zero-protocol/src/connect.ts';
import {encodeSecProtocols} from '../../../zero-protocol/src/connect.ts';
import type {DeleteClientsBody} from '../../../zero-protocol/src/delete-clients.ts';
import type {Downstream} from '../../../zero-protocol/src/down.ts';
import {downstreamSchema} from '../../../zero-protocol/src/down.ts';
import {ErrorKind} from '../../../zero-protocol/src/error-kind.ts';
import {
  type ErrorMessage,
  ProtocolError,
} from '../../../zero-protocol/src/error.ts';
import * as MutationType from '../../../zero-protocol/src/mutation-type-enum.ts';
import {
  type CRUDMutation,
  type CRUDMutationArg,
  CRUD_MUTATION_NAME,
  type CustomMutation,
  mapCRUD,
} from '../../../zero-protocol/src/mutation.ts';
import type {PingMessage} from '../../../zero-protocol/src/ping.ts';
import {
  POKE_CHUNK_MESSAGE_TYPE,
  type PokeEndMessage,
  type PokePartMessage,
  type PokeStartMessage,
} from '../../../zero-protocol/src/poke.ts';
import {PROTOCOL_VERSION} from '../../../zero-protocol/src/protocol-version.ts';
import type {
  PullRequestMessage,
  PullResponseBody,
  PullResponseMessage,
} from '../../../zero-protocol/src/pull.ts';
import type {PushMessage} from '../../../zero-protocol/src/push.ts';
import type {UpQueriesPatchOp} from '../../../zero-protocol/src/queries-patch.ts';
import type {Upstream} from '../../../zero-protocol/src/up.ts';
import type {NullableVersion} from '../../../zero-protocol/src/version.ts';
import {nullableVersionSchema} from '../../../zero-protocol/src/version.ts';
import {
  type NameMapper,
  clientToServer,
} from '../../../zero-schema/src/name-mapper.ts';
import type {Schema} from '../../../zero-types/src/schema.ts';
import {nanoid} from '../util/nanoid.ts';

import {ActiveClientsManager} from './active-clients-manager.ts';
import {ClientErrorKind} from './client-error-kind.ts';
import type {ClientStore} from './client-store.ts';
import {
  ConnectionManager,
  type ConnectionManagerState,
  throwIfConnectionError,
} from './connection-manager.ts';
import {ConnectionStatus} from './connection-status.ts';
import {DeleteClientsManager} from './delete-clients-manager.ts';
import {
  ClientError,
  NO_STATUS_TRANSITION,
  type ZeroError,
  getBackoffParams,
  getErrorConnectionTransition,
  isAuthError,
  isClientError,
  isServerError,
  isZeroError,
} from './error.ts';
import {
  type HTTPString,
  type WSString,
  appendPath,
  toWSString,
} from './http-string.ts';
import {
  DID_NOT_CONNECT_VALUE,
  MetricManager,
  REPORT_INTERVAL_MS,
  type Series,
  getLastConnectErrorValue,
  shouldReportConnectError,
} from './metrics.ts';
import type {MutationTracker} from './mutation-tracker.ts';
import type {UpdateNeededReason, ZeroOptions} from './options.ts';
import type {QueryManager} from './query-manager.ts';
import {
  STABLE_CONNECTION_MS,
  isTransportFailure,
  reconnectBackoffMs,
} from './reconnect-backoff.ts';
import {version} from './version.ts';
import {PokeHandler} from './zero-poke-handler.ts';
import {fromReplicacheAuthToken, toReplicacheAuthToken} from './zero-rep.ts';

/**
 * The members of the Replicache instance that {@link ZeroConnection} uses.
 * The Replicache instance itself is owned by `Zero`.
 */
export type ZeroConnectionReplicache = Pick<
  ReplicacheImpl,
  // Identity, sent when connecting.
  | 'clientID'
  | 'clientGroupID'
  | 'profileID'
  // The base cookie the connection is opened with.
  | 'cookie'
  // The auth token; read when connecting, written by `setAuth`.
  | 'auth'
  // Asking for the pending mutations to be pushed once connected.
  | 'push'
  // Picking up persisted state after a failed connection attempt.
  | 'runRefresh'
  // Recovering from the server rejecting this client or its state.
  | 'disableClientGroup'
  | 'stopPersist'
  | 'stopRefresh'
  | 'idbName'
  // Where the list of locally deleted clients is stored.
  | 'perdag'
>;

/**
 * The members of the `QueryManager` that {@link ZeroConnection} uses.
 */
export type ZeroConnectionQueryManager = Pick<
  QueryManager,
  | 'getQueriesPatch'
  | 'handleClosed'
  | 'handleTransformErrors'
  | 'markGotQueriesAuthoritative'
  | 'clearGotQueriesAuthoritative'
>;

/**
 * The `ZeroOptions` that {@link ZeroConnection} reads. They are read from this
 * object each time they are needed, as `Zero` did.
 */
export type ZeroConnectionOptions = Pick<
  ZeroOptions,
  | 'auth'
  | 'logLevel'
  | 'mutateURL'
  | 'mutateHeaders'
  | 'queryURL'
  | 'getQueriesURL'
  | 'queryHeaders'
  | 'maxHeaderLength'
  | 'getTraceparent'
>;

/**
 * Everything {@link ZeroConnection} needs from the half of `Zero` that runs
 * app code (queries, views, mutators) and owns the local store. This is the
 * whole dependency of the connection on the rest of the client: it does not
 * get the `Zero` instance.
 */
export type ZeroConnectionDependencies = {
  /** Log context that already carries the client ID. */
  readonly lc: LogContext;

  /** The zero-cache to connect to. `null` means never connect. */
  readonly server: HTTPString | null;
  readonly userID: string | undefined;
  readonly options: ZeroConnectionOptions;
  readonly schema: Schema;
  readonly clientSchema: ClientSchema;
  /** Passed to `dropDatabase` when the server says this client is ahead. */
  readonly kvStore: ZeroOptions['kvStore'];
  readonly enableAnalytics: boolean;
  readonly disconnectTimeoutMs: number;
  /** Read at the start of every ping cycle (`Zero.pingTimeoutMs` is mutable). */
  readonly getPingTimeoutMs: () => number;
  /** Subscribed to the online status before anything else is. */
  readonly onOnlineChange: ((online: boolean) => void) | undefined;

  readonly rep: ZeroConnectionReplicache;
  /** Where what the server sent is applied. */
  readonly clientStore: Pick<ClientStore, 'applySnapshotUpdate'>;
  readonly queryManager: ZeroConnectionQueryManager;
  /**
   * Told about push responses and about (re)connection. Also handed, whole, to
   * the `PokeHandler`, which is why this is not narrowed to those two methods.
   */
  readonly mutationTracker: MutationTracker;

  /**
   * Whether the document is visible. Owned by `Zero` because it needs the
   * document and is shared with the query side.
   */
  readonly visibilityWatcher: DocumentVisibilityWatcher;
  /** Aborted by `Zero.close()`. */
  readonly closeSignal: AbortSignal;

  readonly onUpdateNeeded: (reason: UpdateNeededReason) => void;
  readonly onClientStateNotFound: (kind: ErrorKind, message: string) => void;
  /** True while a page reload is pending; no reconnect is attempted then. */
  readonly reloadScheduled: () => boolean;
  /** Called when the server shows the client to be in a good state. */
  readonly resetReloadBackoff: () => void;
};

type ConnectAttemptControl = {
  readonly controller: AbortController;
  readonly connected: Resolver<void>;
  readonly events: [date: Date, event: string][];

  /**
   * Cancels whichever phase deadline is currently running. Swapped when the
   * attempt stops setting up locally and starts waiting for the server.
   */
  clearTimeout?: (() => void) | undefined;

  /**
   * The error this attempt was aborted with. Read this instead of
   * `controller.signal.reason`: on runtimes whose `AbortController` predates
   * the 2021 `signal.reason` spec addition (e.g. React Native's bundled
   * `abort-controller@3` polyfill), `abort(reason)` silently discards the
   * reason and `signal.reason` reads `undefined` — the run loop then wraps
   * that `undefined` as a non-retryable internal error, so every retryable
   * connect failure (e.g. `ConnectTimeout`) permanently pauses the run loop
   * instead of retrying.
   */
  abortReason?: ZeroError | undefined;
};

function connectionReadyResolver(): Resolver<void> {
  const ready = resolver<void>();
  // A connection attempt can fail without any push, pull, or inspector
  // currently waiting on it. The run loop handles the corresponding attempt
  // failure; this handler prevents the optional readiness listener from
  // becoming an unhandled rejection.
  void ready.promise.catch(() => {});
  return ready;
}

export const RUN_LOOP_INTERVAL_MS = 5_000;

/**
 * The amount of time we wait for a pull response before we consider a pull
 * request timed out.
 */
export const PULL_TIMEOUT_MS = 5_000;

/**
 * The amount of time we wait for a connection to be established before we
 * consider it timed out.
 */
export const CONNECT_TIMEOUT_MS = 10_000;

/**
 * Setting up active-client tracking blocks the first connect attempt. Above
 * this, say so.
 */
const SLOW_ACTIVE_CLIENTS_THRESHOLD_MS = 50;

const CHECK_CONNECTIVITY_ON_ERROR_FREQUENCY = 6;

const serverAheadReloadReason = `Server reported that client is ahead of server. This probably happened because the server is in development mode and restarted. Currently when this happens, the dev server loses its state and on reconnect sees the client as ahead. If you see this in other cases, it may be a bug in Zero.`;

function onClientStateNotFoundServerReason(serverErrMsg: string) {
  return `Server could not find state needed to synchronize this client. ${serverErrMsg}`;
}

const CLOSE_CODE_NORMAL = 1000;
const CLOSE_CODE_GOING_AWAY = 1001;
type CloseCode = typeof CLOSE_CODE_NORMAL | typeof CLOSE_CODE_GOING_AWAY;

export function checkAuthValid(
  userID: string | undefined,
  auth: string | null | undefined,
): void {
  if (userID === undefined && auth) {
    throw new ClientError({
      kind: ClientErrorKind.Internal,
      message: 'ZeroOptions.userID is required when auth is set.',
    });
  }
}

/**
 * The half of a Zero client that talks to zero-cache: the WebSocket, the run
 * loop that keeps it connected, the connection state, and the record of what
 * has been sent to and received from the server.
 *
 * It runs no app code and does not know about `Zero`. What it needs from the
 * rest of the client is listed in {@link ZeroConnectionDependencies}.
 *
 * What `Zero` uses of it:
 *
 * - `new ZeroConnection(deps)`: creates the connection state and starts
 *   tracking the active clients. Does not connect.
 * - {@link start}: starts metrics and the run loop. Called once, at the end of
 *   the `Zero` constructor.
 * - {@link connectionManager}: the connection state, for `zero.connection`,
 *   for rejecting mutations while offline, and for `zero.closed`.
 * - {@link online} / {@link onOnline}: the deprecated online status.
 * - {@link sendIfConnected}: sends a message upstream (desired query changes,
 *   mutation response acks).
 * - {@link pusher} / {@link puller}: the Replicache pusher and puller.
 * - {@link setAuth}: updates the auth token.
 * - {@link enableRefresh}: whether Replicache may refresh from storage now.
 * - {@link onClientsDeleted}: Replicache deleted clients from local storage.
 * - {@link disconnect}: ends the current connection because of an error that
 *   was detected outside of it.
 * - {@link getConnectedSocket}: the socket, once connected (inspector).
 * - {@link close} / {@link stopMetrics}: the two steps of `Zero.close()` on
 *   either side of aborting the close signal.
 * - {@link connectStart} / {@link socketResolver}: for tests only.
 */
export class ZeroConnection {
  readonly #lc: LogContext;
  readonly #server: HTTPString | null;
  readonly #userID: string | undefined;
  readonly #options: ZeroConnectionOptions;
  readonly #clientSchema: ClientSchema;
  readonly #kvStore: ZeroOptions['kvStore'];
  readonly #enableAnalytics: boolean;
  readonly #getPingTimeoutMs: () => number;

  readonly #rep: ZeroConnectionReplicache;
  readonly #queryManager: ZeroConnectionQueryManager;
  readonly #mutationTracker: MutationTracker;
  readonly #visibilityWatcher: DocumentVisibilityWatcher;
  readonly #closeSignal: AbortSignal;

  readonly #onUpdateNeeded: (reason: UpdateNeededReason) => void;
  readonly #onClientStateNotFound: (kind: ErrorKind, message: string) => void;
  readonly #reloadScheduled: () => boolean;
  readonly #resetReloadBackoff: () => void;

  /**
   * The state of the connection. `Zero` subscribes to it and reads it, and
   * marks it closed once it has finished closing.
   */
  readonly connectionManager: ConnectionManager;
  readonly #connectionManager: ConnectionManager;
  readonly #onlineManager: OnlineManager;
  readonly #activeClientsManager: Promise<ActiveClientsManager>;
  readonly #clientToServer: NameMapper;
  readonly #deleteClientsManager: DeleteClientsManager;
  readonly #pokeHandler: PokeHandler;

  // TODO: Metrics needs to be rethought entirely as we're not going to
  // send metrics to customer server.
  // Created in start().
  #metricManager: MetricManager | undefined;

  /**
   * The queries we sent when inside the sec-protocol header when establishing a connection.
   * More queries could be registered while we're waiting for the 'connected' message
   * to come back from the server. To understand what queries we need to send
   * to the server, we diff the `initConnectionQueries` with the current set of desired queries.
   *
   * If this is set to `undefined` that means no queries were sent inside the `sec-protocol` header
   * and an `initConnection` message must be sent to the server after receiving the `connected` message.
   */
  #initConnectionQueries: Map<string, UpQueriesPatchOp> | undefined;

  /**
   * We try to send the deleted clients and (client groups) as part of the
   * sec-protocol header. If we can't because the header would get too large we
   * keep track of the deleted clients and send them after the connection is
   * established.
   */
  #deletedClients: DeleteClientsBody | undefined;

  /**
   * The highest mutation ID we have sent on the current connection, for each
   * client in our client group.
   *
   * The mutations we push are the client group's local commit chain, so they
   * include mutations made by every tab in the group, not just this one. The
   * order of that chain changes from one push to the next: when we persist our
   * own mutations they move to the end of the chain, behind whatever the other
   * tabs persisted in the meantime. So a mutation from another tab can end up
   * in front of one we already sent, which means we cannot decide what to send
   * next by remembering a single position in the chain. Remembering the last ID
   * we sent for each client works no matter how the chain is ordered: we never
   * skip a mutation, and we never leave a hole in a client's run of mutation
   * IDs (the server rejects a hole as an invalid push).
   *
   * Cleared whenever the connection is established or torn down. The server
   * does remember what it has processed, in a last mutation ID per client, and
   * it ignores anything it has already applied. But we don't know which of our
   * sends actually made it across before the socket died, so we start over and
   * let the server drop the duplicates. The only mutations we don't resend are
   * the ones the server has acknowledged in a poke, because those have already
   * been rebased out of the commit chain.
   */
  readonly #lastMutationIDsSent: Map<ClientID, number> = new Map();

  #onPong: () => void = () => undefined;

  // Last cookie used to initiate a connection
  #connectCookie: NullableVersion = null;
  // Total number of sockets successfully connected by this client
  #connectedCount = 0;
  // Number of messages received over currently connected socket.  Reset
  // on disconnect.
  #messageCount = 0;
  #connectedAt = 0;
  // Consecutive transport failures, which set the reconnect backoff. Reset
  // when a connection that stayed up for STABLE_CONNECTION_MS ends.
  #transportFailures = 0;
  // Reset on successful connection.
  #connectErrorCount = 0;

  #abortPingTimeout = () => {
    // intentionally empty
  };

  #forceEnableRefresh = false;

  // Ring buffer of up to 5 recent outbound messages (excluding pings).
  // Tracks type, serialized size, and a 200-character snippet for diagnostics
  // when a 1009 (Message Too Big) close occurs.
  #recentSentMessages: {type: string; size: number; snippet: string}[] = [];

  #pendingPullsByRequestID: Map<string, Resolver<PullResponseBody>> = new Map();
  #lastMutationIDReceived = 0;

  #socket: WebSocket | undefined = undefined;
  #socketResolver = resolver<WebSocket>();

  // Resolves when the run loop establishes a usable connection. The run loop
  // replaces it if the attempt fails or the established connection disconnects.
  #connectionReadyResolver = connectionReadyResolver();

  // Installed and removed by the run loop so socket events and disconnects can
  // deliver inputs to the active attempt without settling its returned promise.
  #currentConnectAttempt: ConnectAttemptControl | undefined;

  #connectStart: number | undefined = undefined;
  // Set on connect attempt if currently undefined.
  // Reset to undefined when
  // 1. client stops trying to connect because it is hidden
  // 2. client encounters a connect error and canary request indicates
  //    the client is offline
  // 2. client successfully connects
  #totalToConnectStart: number | undefined = undefined;

  constructor(deps: ZeroConnectionDependencies) {
    const {rep, clientStore, schema} = deps;
    this.#lc = deps.lc;
    this.#server = deps.server;
    this.#userID = deps.userID;
    this.#options = deps.options;
    this.#clientSchema = deps.clientSchema;
    this.#kvStore = deps.kvStore;
    this.#enableAnalytics = deps.enableAnalytics;
    this.#getPingTimeoutMs = deps.getPingTimeoutMs;
    this.#rep = rep;
    this.#queryManager = deps.queryManager;
    this.#mutationTracker = deps.mutationTracker;
    this.#visibilityWatcher = deps.visibilityWatcher;
    this.#closeSignal = deps.closeSignal;
    this.#onUpdateNeeded = deps.onUpdateNeeded;
    this.#onClientStateNotFound = deps.onClientStateNotFound;
    this.#reloadScheduled = deps.reloadScheduled;
    this.#resetReloadBackoff = deps.resetReloadBackoff;

    this.#onlineManager = new OnlineManager();

    if (deps.onOnlineChange) {
      this.#onlineManager.subscribe(deps.onOnlineChange);
    }

    this.#connectionManager = new ConnectionManager({
      disconnectTimeout: deps.disconnectTimeoutMs,
    });
    this.connectionManager = this.#connectionManager;

    const syncConnectionState = (state: ConnectionManagerState) => {
      this.#onlineManager.setOnline(state.name === ConnectionStatus.Connected);

      if (state.name === ConnectionStatus.Closed) {
        this.#queryManager.handleClosed(state.reason);
      }
    };
    syncConnectionState(this.#connectionManager.state);
    this.#connectionManager.subscribe(syncConnectionState);

    this.#activeClientsManager = makeActiveClientsManager(
      rep.clientGroupID,
      rep.clientID,
      this.#closeSignal,
      (clientID: ClientID, clientGroupID: ClientGroupID) =>
        this.#deleteClientsManager.onClientsDeleted([
          {clientGroupID, clientID},
        ]),
      this.#lc,
    );

    this.#clientToServer = clientToServer(schema.tables);

    this.#deleteClientsManager = new DeleteClientsManager(
      msg => this.sendIfConnected(msg),
      rep.perdag,
      this.#lc,
      this.#rep.clientGroupID,
      rep.clientID,
    );

    this.#pokeHandler = new PokeHandler(
      {
        applySnapshotUpdate: async update => {
          const socket = this.#socket;
          await clientStore.applySnapshotUpdate(update);
          // Applying the update fires the got-queries watch synchronously, so
          // `#gotQueries` is up to date and safe to trust now that the server
          // has caught us up. Unless the connection went away while the
          // update was applied: the disconnect already re-gated trust, and
          // the next connection's first poke must be the one to restore it.
          if (socket !== undefined && this.#socket === socket) {
            this.#queryManager.markGotQueriesAuthoritative();
          }
        },
      },
      e => this.#onPokeError(e),
      rep.clientID,
      schema,
      this.#lc,
      this.#mutationTracker,
    );
  }

  /**
   * Starts reporting metrics and starts the run loop, which connects and
   * keeps the client connected. Must be called exactly once.
   */
  start(): void {
    this.#metricManager = new MetricManager({
      reportIntervalMs: REPORT_INTERVAL_MS,
      host: getBrowserGlobal('location')?.host ?? '',
      source: 'client',
      reporter: this.#enableAnalytics
        ? allSeries => this.#reportMetrics(allSeries)
        : () => Promise.resolve(),
      lc: this.#lc,
    });
    this.#metricManager.tags.push(`version:${version}`);

    void this.#runLoop();
  }

  get #metrics(): MetricManager {
    return must(this.#metricManager, 'ZeroConnection.start() was not called');
  }

  get #closed(): boolean {
    return this.#connectionManager.is(ConnectionStatus.Closed);
  }

  /**
   * A rough heuristic for whether the client is currently online and
   * authenticated.
   */
  get online(): boolean {
    return this.#onlineManager.online;
  }

  /**
   * Subscribes to online status changes. Returns a function to unsubscribe.
   */
  onOnline(listener: (online: boolean) => void): () => void {
    return this.#onlineManager.subscribe(listener);
  }

  /**
   * Called by Replicache when it deletes clients from the persistent storage.
   */
  onClientsDeleted(deletedClients: DeletedClients): Promise<void> {
    return this.#deleteClientsManager.onClientsDeleted(deletedClients);
  }

  /**
   * Ends the current connection, if any, and moves the connection state as
   * `reason` dictates.
   */
  disconnect(lc: LogContext, reason: ZeroError): void {
    this.#disconnect(lc, reason);
  }

  /**
   * Resolves with the socket once the run loop has established a usable
   * connection. Rejects if the current connection attempt fails.
   */
  async getConnectedSocket(): Promise<WebSocket> {
    await this.#connectionReadyResolver.promise;
    return must(this.#socket);
  }

  /**
   * The first step of `Zero.close()`: stops online notifications and
   * disconnects. `Zero` then aborts the close signal, calls
   * {@link stopMetrics}, closes its store, and marks
   * {@link connectionManager} closed.
   */
  close(lc: LogContext): void {
    this.#onlineManager.cleanup();

    if (!this.#connectionManager.is(ConnectionStatus.Disconnected)) {
      this.#disconnect(
        lc,
        new ClientError({
          kind: ClientErrorKind.ClientClosed,
          message: 'Zero instance closed by user',
        }),
        CLOSE_CODE_NORMAL,
      );
    }
  }

  stopMetrics(): void {
    this.#metrics.stop();
  }

  /** For tests. */
  get connectStart(): number | undefined {
    return this.#connectStart;
  }

  /** For tests. */
  get socketResolver(): Resolver<WebSocket> {
    return this.#socketResolver;
  }

  enableRefresh(): boolean {
    // Don't refresh if connected, connecting, or about to connect, unless
    // #forceEnableRefresh to avoid receiving new snapshots from refresh before
    // receiving the new snapshot via poke from the connection (which results
    // in a "unexpected base cookie for poke" error).
    return (
      this.#forceEnableRefresh ||
      (!this.#connectionManager.is(ConnectionStatus.Connected) &&
        !this.#connectionManager.is(ConnectionStatus.Connecting) &&
        !this.#connectionManager.is(ConnectionStatus.Initializing))
    );
  }

  sendIfConnected(msg: Upstream): void {
    if (this.#connectionManager.is(ConnectionStatus.Connected)) {
      this.#send(msg);
    }
  }

  #send(msg: Upstream): void {
    if (this.#socket) {
      const json = JSON.stringify(msg);
      if (msg[0] !== 'ping') {
        const history = this.#recentSentMessages;
        if (history.length >= 5) {
          history.shift();
        }
        history.push({
          type: msg[0],
          size: json.length,
          snippet: json.slice(0, 200),
        });
      }
      this.#socket.send(json);
    }
  }

  #onMessage = (e: MessageEvent<string | ArrayBuffer>) => {
    const lc = this.#lc;
    const {data} = e;
    lc.debug?.(
      'received message',
      data instanceof ArrayBuffer
        ? {type: 'binary', byteLength: data.byteLength}
        : data,
    );
    if (this.#closed) {
      lc.debug?.('ignoring message because already closed');
      return;
    }

    let downMessage: Downstream;
    if (data instanceof ArrayBuffer) {
      this.#messageCount++;
      const message = new Uint8Array(data);
      if (message[0] !== POKE_CHUNK_MESSAGE_TYPE) {
        this.#disconnect(
          lc,
          new ClientError({
            kind: ClientErrorKind.InvalidMessage,
            message: `Unknown binary message type: ${String(message[0])}`,
          }),
        );
        return;
      }
      this.#handlePokeChunk(message.subarray(1));
      return;
    }
    if (typeof data !== 'string') {
      this.#disconnect(
        lc,
        new ClientError({
          kind: ClientErrorKind.InvalidMessage,
          message: 'Invalid binary message received from server',
        }),
      );
      return;
    }
    try {
      downMessage = valita.parse(
        JSON.parse(data),
        downstreamSchema,
        'passthrough',
      );
    } catch (e) {
      const invalidMessageError = new ClientError(
        {
          kind: ClientErrorKind.InvalidMessage,
          message: `Invalid message received from server: ${getErrorMessage(e)}${data}`,
        },
        {cause: e},
      );
      this.#disconnect(lc, invalidMessageError);
      return;
    }
    this.#messageCount++;
    const msgType = downMessage[0];
    try {
      switch (msgType) {
        case 'connected':
          return this.#handleConnectedMessage(lc, downMessage);

        case 'error':
          return this.#handleErrorMessage(lc, downMessage);

        case 'pong':
          // Receiving a pong means that the connection is healthy, as the
          // initial schema / versioning negotiations would produce an error
          // before a ping-pong timeout.
          this.#resetReloadBackoff();
          return this.#onPong();

        case 'pokeStart':
          return this.#handlePokeStart(lc, downMessage);

        case 'pokePart':
          if (downMessage[1].rowsPatch) {
            // Receiving row data indicates that the client is in a good state
            // and can reset the reload backoff state.
            this.#resetReloadBackoff();
          }
          return this.#handlePokePart(lc, downMessage);

        case 'pokeEnd':
          return this.#handlePokeEnd(lc, downMessage);

        case 'pull':
          return this.#handlePullResponse(lc, downMessage);

        case 'deleteClients':
          return this.#deleteClientsManager.clientsDeletedOnServer(
            downMessage[1],
          );

        case 'pushResponse':
          return this.#mutationTracker.processPushResponse(downMessage[1]);

        case 'transformError':
          this.#queryManager.handleTransformErrors(downMessage[1]);
          break;

        case 'inspect':
          // ignore at this layer.
          break;

        default:
          unreachable(msgType);
      }
    } catch (e) {
      lc.error?.('Unhandled error in onOpen', e);
      this.#disconnect(
        lc,
        new ClientError(
          {
            kind: ClientErrorKind.Internal,
            message: getErrorMessage(e),
          },
          {cause: e},
        ),
      );
      return;
    }
  };

  #onOpen = () => {
    let lc = this.#lc;
    try {
      assert(this.#socket, 'Socket is not set before onOpen');

      lc = addWebSocketIDFromSocketToLogContext(this.#socket, lc);
      if (this.#connectStart === undefined) {
        throw new Error('Got open event but connect start time is undefined.');
      } else {
        const now = Date.now();
        const timeToOpenMs = now - this.#connectStart;
        lc.info?.('Got socket open event', {
          navigatorOnline: navigator?.onLine,
          timeToOpenMs,
        });
      }
    } catch (e) {
      lc.error?.('Unhandled error in onOpen', e);
      this.#disconnect(
        lc,
        new ClientError(
          {
            kind: ClientErrorKind.Internal,
            message: getErrorMessage(e),
          },
          {cause: e},
        ),
      );
    }
  };

  #onClose = async (e: CloseEvent) => {
    let lc = this.#lc;
    try {
      assert(this.#socket, 'Socket is not set before onClose');

      lc = addWebSocketIDFromSocketToLogContext(this.#socket, lc);
      const {code, reason, wasClean} = e;
      // 1006 = abnormal closure, generated by the browser when the connection
      // drops (e.g. laptop sleep, network change). expected in practice.
      // 1005 = no status code received, the same event on platforms whose
      // WebSocket reports a dropped connection without a close frame (React
      // Native does). Measured in production: one line per device, never a
      // repeat, so it is routine and not an error.
      if (code <= 1001 || code === 1005 || code === 1006) {
        lc.info?.('Got socket close event', {code, reason, wasClean});
      } else {
        lc.error?.('Got unexpected socket close event', {
          code,
          reason,
          wasClean,
        });
      }

      // 1009 = Message Too Big. The server rejected an oversized WebSocket
      // message, most likely a mutation containing a large value (e.g. a
      // base64-encoded image), but possibly a large changeDesiredQueries
      // payload. Because mutations are persisted in IndexedDB, the client
      // would otherwise reconnect and immediately re-send the message,
      // causing an infinite reconnect loop. Disable the client group to
      // abandon the stuck message and reload with a fresh client group.
      //
      // Using InvalidMessage as the error kind transitions the connection
      // to Error state, making it observable via connection.state.subscribe().
      // The reload is routed through onClientStateNotFound so customers can
      // override it (e.g. to show UI, defer reload, or report to Sentry).
      if (code === 1009) {
        const recentMessagesInfo =
          this.#recentSentMessages.length > 0
            ? '\nRecent sent messages:\n' +
              JSON.stringify(this.#recentSentMessages, null, 2)
            : '';
        const messageTooLargeError = new ClientError({
          kind: ClientErrorKind.InvalidMessage,
          message:
            'A WebSocket message exceeded the server message size limit. ' +
            "This is usually caused by a mutation's args containing a large " +
            'value such as a base64-encoded image. Consider uploading ' +
            'large files to object storage and storing only the URL in Zero.' +
            recentMessagesInfo,
        });
        this.#disconnect(lc, messageTooLargeError);

        await this.#rep.disableClientGroup();
        this.#onClientStateNotFound(
          ErrorKind.InvalidMessage,
          messageTooLargeError.message,
        );
      } else {
        const closeError = new ClientError(
          wasClean
            ? {
                kind: ClientErrorKind.CleanClose,
                message: 'WebSocket connection closed cleanly',
              }
            : {
                kind: ClientErrorKind.AbruptClose,
                message: 'WebSocket connection closed abruptly',
              },
        );
        this.#disconnect(lc, closeError);
      }
    } catch (e) {
      lc.error?.('Unhandled error in onClose', e);
      const internalError = new ClientError(
        {
          kind: ClientErrorKind.Internal,
          message: getErrorMessage(e),
        },
        {cause: e},
      );
      this.#disconnect(lc, internalError);
    }
  };

  // An error on the connection is fatal for the connection.
  async #handleErrorMessage(
    lc: LogContext,
    downMessage: ErrorMessage,
  ): Promise<void> {
    const [, {kind, message}] = downMessage;

    // Rate limit errors are not fatal to the connection.
    // We really don't want to disconnect and reconnect a rate limited user as
    // it'll use more resources on the server
    if (kind === ErrorKind.MutationRateLimited) {
      this.#lastMutationIDsSent.clear();
      lc.error?.(kind, 'Mutation rate limited', {message});
      return;
    }

    lc.info?.(`${kind}: ${message}}`);
    const error = new ProtocolError(downMessage[1]);
    // Rehome, Rebalance and ServerOverloaded are the server sending the client
    // to reconnect elsewhere or later: getErrorConnectionTransition keeps the
    // connection status as it is and the run loop reads its backoff off the
    // body. They are routine and logged at warn.
    //
    // A missing client group is an expected outcome rather than a defect: the
    // cache no longer holds it (an instance switch, a purge for inactivity),
    // and the client recovers below through onClientStateNotFound. It is
    // reported at warn so that a fleet-wide occurrence reads as recovery
    // rather than as an error storm.
    //
    // An auth error (including a push or transform that the API server
    // answered with HTTP 401 or 403) moves the connection to needs-auth, and
    // the run loop logs that connect failure at warn. This is the same event
    // and is logged at the same level.
    //
    // Every other kind ends the connection and is logged at error.
    const level: LogLevel =
      getBackoffParams(error) !== undefined ||
      kind === ErrorKind.ClientNotFound ||
      isAuthError(error)
        ? 'warn'
        : 'error';
    lc[level]?.(`${error.kind}:\n\n${error.errorBody.message}`, error);

    this.#disconnect(lc, error);

    if (kind === ErrorKind.VersionNotSupported) {
      this.#onUpdateNeeded({type: kind, message});
    } else if (kind === ErrorKind.SchemaVersionNotSupported) {
      await this.#rep.disableClientGroup();
      this.#onUpdateNeeded({
        type: 'SchemaVersionNotSupported',
        message,
      });
    } else if (kind === ErrorKind.ClientNotFound) {
      await this.#rep.disableClientGroup();
      this.#onClientStateNotFound(
        kind,
        onClientStateNotFoundServerReason(message),
      );
    } else if (
      kind === ErrorKind.InvalidConnectionRequestLastMutationID ||
      kind === ErrorKind.InvalidConnectionRequestBaseCookie
    ) {
      // The database is about to be dropped from under this instance. Stop
      // its store activity first: the run loop refreshes from storage after
      // a connect error, the next scheduled persist is coming, and the
      // background processes are on their intervals — each would run into
      // the dropped store and log the drop's own footprint as an error.
      await Promise.all([this.#rep.stopPersist(), this.#rep.stopRefresh()]);
      await dropReplicacheDatabase(this.#rep.idbName, {
        kvStore: this.#kvStore,
      });

      this.#onClientStateNotFound(kind, serverAheadReloadReason);
    }
  }

  async #handleConnectedMessage(
    lc: LogContext,
    connectedMessage: ConnectedMessage,
  ): Promise<void> {
    const attempt = must(
      this.#currentConnectAttempt,
      'Connected message received without an active connection attempt',
    );
    const now = Date.now();
    const [, connectBody] = connectedMessage;
    lc = addWebSocketIDToLogContext(connectBody.wsid, lc);
    this.#addConnectEvent(lc, attempt, 'processing the server acknowledgement');

    if (this.#connectedCount === 0) {
      this.#checkConnectivity('firstConnect');
    } else if (this.#connectErrorCount > 0) {
      this.#checkConnectivity('connectAfterError');
    }
    this.#connectedCount++;
    this.#connectedAt = now;
    this.#metrics.lastConnectError.clear();
    const proceedingConnectErrorCount = this.#connectErrorCount;
    this.#connectErrorCount = 0;

    let timeToConnectMs: number | undefined;
    let connectMsgLatencyMs: number | undefined;
    if (this.#connectStart === undefined) {
      lc.error?.('Got connected message but connect start time is undefined.');
    } else {
      timeToConnectMs = now - this.#connectStart;
      this.#metrics.timeToConnectMs.set(timeToConnectMs);
      connectMsgLatencyMs =
        connectBody.timestamp !== undefined
          ? now - connectBody.timestamp
          : undefined;
      this.#connectStart = undefined;
    }
    let totalTimeToConnectMs: number | undefined;
    if (this.#totalToConnectStart === undefined) {
      lc.error?.(
        'Got connected message but total to connect start time is undefined.',
      );
    } else {
      totalTimeToConnectMs = now - this.#totalToConnectStart;
      this.#totalToConnectStart = undefined;
    }

    this.#metrics.setConnected(timeToConnectMs ?? 0, totalTimeToConnectMs ?? 0);

    lc.info?.('Connected', {
      navigatorOnline: navigator?.onLine,
      timeToConnectMs,
      totalTimeToConnectMs,
      connectMsgLatencyMs,
      connectedCount: this.#connectedCount,
      proceedingConnectErrorCount,
    });
    this.#lastMutationIDsSent.clear();

    lc.debug?.('Resolving connect resolver');
    must(this.#socket);
    const queriesPatch = await this.#queryManager.getQueriesPatch(
      this.#initConnectionQueries,
    );

    const hasDeletedClients = () =>
      skipEmptyArray(this.#deletedClients?.clientIDs) ||
      skipEmptyArray(this.#deletedClients?.clientGroupIDs);

    const maybeSendDeletedClients = () => {
      if (hasDeletedClients()) {
        this.#send(['deleteClients', this.#deletedClients!]);
        this.#deletedClients = undefined;
      }
    };

    if (queriesPatch.size > 0 && this.#initConnectionQueries !== undefined) {
      maybeSendDeletedClients();
      this.#send([
        'changeDesiredQueries',
        {
          desiredQueriesPatch: [...queriesPatch.values()],
          traceparent: this.#options.getTraceparent?.(),
        },
      ]);
    } else if (this.#initConnectionQueries === undefined) {
      // if #initConnectionQueries was undefined that means we never
      // sent `initConnection` to the server inside the sec-protocol header.
      const clientSchema = this.#clientSchema;
      this.#send([
        'initConnection',
        {
          desiredQueriesPatch: [...queriesPatch.values()],
          deleted: skipEmptyDeletedClients(this.#deletedClients),
          // The clientSchema only needs to be sent for the very first request.
          // Henceforth it is stored with the CVR and verified automatically.
          ...(this.#connectCookie === null ? {clientSchema} : {}),
          userPushURL: this.#options.mutateURL,
          userPushHeaders: this.#options.mutateHeaders,
          userQueryURL: this.#options.queryURL ?? this.#options.getQueriesURL,
          userQueryHeaders: this.#options.queryHeaders,
          traceparent: this.#options.getTraceparent?.(),
        },
      ]);
      this.#deletedClients = undefined;
    }
    this.#initConnectionQueries = undefined;

    maybeSendDeletedClients();

    this.#connectionManager.connected();
    attempt.connected.resolve();
  }

  /**
   * Starts a new connection. This will create the WebSocket that does the HTTP
   * request to the server.
   *
   * {@link #connectAttempt} will throw an assertion error if the
   * {@link #connectionManager} status is not {@link ConnectionManagerState.Disconnected}
   * or {@link ConnectionManagerState.Connecting}.
   * Callers MUST check the connection status before calling this method and log
   * an error as needed.
   *
   * The returned promise resolves after receiving the {@link ConnectedMessage}
   * and rejects if setup, the socket, or the connection handshake fails.
   */
  async #connectAttempt(
    lc: LogContext,
    additionalConnectParams: Record<string, string> | undefined,
    attempt: ConnectAttemptControl,
  ): Promise<void> {
    if (this.#closed) {
      return;
    }

    assert(this.#server, 'No server provided');
    const socketOrigin = toWSString(this.#server);

    // can be called from both disconnected and connecting states.
    // connecting() handles incrementing attempt counter if already connecting.
    assert(
      this.#connectionManager.is(ConnectionStatus.Disconnected) ||
        this.#connectionManager.is(ConnectionStatus.Connecting),
      'connectAttempt() called from invalid state: ' +
        this.#connectionManager.state.name,
    );

    const wsid = nanoid();
    lc = addWebSocketIDToLogContext(wsid, lc);
    lc.info?.('Connecting...', {navigatorOnline: navigator?.onLine});

    this.#connectionManager.connecting();

    // connectAttempt() called but connect start time is defined. This should not
    // happen.
    assert(this.#connectStart === undefined, 'connect start time is defined');

    const now = Date.now();
    this.#connectStart = now;
    if (this.#totalToConnectStart === undefined) {
      this.#totalToConnectStart = now;
    }

    const {signal} = attempt.controller;
    this.#addConnectEvent(lc, attempt, 'reading the cookie');
    const connectCookie = valita.parse(
      await this.#rep.cookie,
      nullableVersionSchema,
      'passthrough',
    );
    this.#addConnectEvent(lc, attempt, 'reading the client group ID');
    const clientGroupID = await this.#rep.clientGroupID;
    this.#addConnectEvent(lc, attempt, 'initializing active clients');
    const activeClientsManager = await this.#activeClientsManager;

    // The run loop has already stopped waiting for this attempt if it was
    // canceled. Do not let setup that completed late create a socket.
    if (signal.aborted) {
      throw attempt.abortReason;
    }

    const [ws, initConnectionQueries, deletedClients] = await createSocket(
      this.#rep,
      this.#queryManager,
      this.#deleteClientsManager,
      socketOrigin,
      connectCookie,
      this.#rep.clientID,
      clientGroupID,
      this.#clientSchema,
      this.#userID,
      fromReplicacheAuthToken(this.#rep.auth),
      this.#lastMutationIDReceived,
      wsid,
      this.#options.logLevel === 'debug',
      lc,
      this.#options.mutateURL,
      this.#options.mutateHeaders,
      this.#options.queryURL ?? this.#options.getQueriesURL,
      this.#options.queryHeaders,
      additionalConnectParams,
      activeClientsManager,
      this.#options.maxHeaderLength,
      event => this.#addConnectEvent(lc, attempt, event),
    );

    // createSocket performs asynchronous preparation before constructing the
    // WebSocket. If the attempt was canceled during that work, the late socket
    // still belongs to this attempt and must be closed.
    if (signal.aborted) {
      ws.close();
      throw attempt.abortReason;
    }

    if (this.#closed) {
      ws.close();
      return;
    }

    this.#connectCookie = connectCookie;
    this.#initConnectionQueries = initConnectionQueries;
    this.#deletedClients = deletedClients;
    ws.addEventListener('message', this.#onMessage);
    ws.addEventListener('open', this.#onOpen);
    ws.addEventListener('close', this.#onClose);
    this.#socket = ws;
    this.#socketResolver.resolve(ws);

    this.#addConnectEvent(
      lc,
      attempt,
      'waiting for the server acknowledgement',
    );
    lc.debug?.('Waiting for connection to be acknowledged');
    // Local setup is done; the rest of the wait is the server's, and gets its
    // own budget rather than whatever the setup left over.
    attempt.clearTimeout?.();
    attempt.clearTimeout = this.#armConnectTimeout(lc, attempt, 'ack');
    await attempt.connected.promise;
    if (signal.aborted) {
      throw attempt.abortReason;
    }
    this.#mutationTracker.onConnected(this.#lastMutationIDReceived);
    // push any outstanding mutations on reconnect.
    this.#rep.push().catch(() => {});
  }

  /**
   * Starts the deadline for one phase of a connection attempt, and returns a
   * function that cancels it.
   *
   * The two phases are measured separately because they fail for unrelated
   * reasons. `setup` covers local work — reading the cookie, the client group
   * ID and the active clients from IDB, then preparing and opening the socket
   * — whose duration says nothing about whether the server is reachable.
   * `ack` covers the wait for the server's response. Running them on one
   * budget meant a slow cold boot spent the server's time before the socket
   * existed, and reported a healthy server as unreachable.
   */
  #armConnectTimeout(
    lc: LogContext,
    attempt: ConnectAttemptControl,
    phase: 'setup' | 'ack',
  ): () => void {
    const {signal} = attempt.controller;

    // A deadline outlives the caller that armed it. The run loop stops waiting
    // on a canceled attempt and clears whatever deadline was running, but
    // #connectAttempt keeps going — its in-flight awaits do not all honor the
    // abort — so it can reach the setup-to-ack handover afterwards. A timer
    // armed at that point would have no owner left to clear it, and would
    // disconnect whichever attempt came next. Tying it to the signal means it
    // is cleared by any abort, whenever it happens and whoever holds it.
    if (signal.aborted) {
      return () => {};
    }

    const timeoutID = setTimeout(() => {
      lc.debug?.('Connection attempt timed out');
      this.#disconnect(
        lc,
        new ClientError({
          kind: ClientErrorKind.ConnectTimeout,
          message:
            (phase === 'setup'
              ? `Connection setup timed out after ${CONNECT_TIMEOUT_MS / 1000} seconds. `
              : `Server did not acknowledge the connection within ${CONNECT_TIMEOUT_MS / 1000} seconds. `) +
            `Connect events: ${JSON.stringify(attempt.events)}`,
        }),
      );
    }, CONNECT_TIMEOUT_MS);

    const clear = () => {
      clearTimeout(timeoutID);
      signal.removeEventListener('abort', clear);
    };
    signal.addEventListener('abort', clear, {once: true});
    return clear;
  }

  #addConnectEvent(
    lc: LogContext,
    attempt: ConnectAttemptControl,
    event: string,
  ): void {
    attempt.events.push([new Date(), event]);
    lc.debug?.('Connect event', event);
  }

  #disconnect(lc: LogContext, reason: ZeroError, closeCode?: CloseCode): void {
    const attempt = this.#currentConnectAttempt;
    if (attempt) {
      // Record the reason before aborting so legacy runtimes can read it from
      // ConnectAttemptControl.abortReason when signal.reason is unavailable.
      attempt.abortReason = reason;
      attempt.controller.abort();
    }

    if (shouldReportConnectError(reason)) {
      this.#connectErrorCount++;
      this.#metrics.lastConnectError.set(getLastConnectErrorValue(reason));
      this.#metrics.timeToConnectMs.set(DID_NOT_CONNECT_VALUE);
      this.#metrics.setConnectError(reason);
      if (
        this.#connectErrorCount % CHECK_CONNECTIVITY_ON_ERROR_FREQUENCY ===
        1
      ) {
        this.#checkConnectivity(`connectErrorCount=${this.#connectErrorCount}`);
      }
    }

    lc.info?.('disconnecting', {
      navigatorOnline: navigator?.onLine,
      reason: reason.kind,
      connectStart: this.#connectStart,
      totalToConnectStart: this.#totalToConnectStart,
      connectedAt: this.#connectedAt,
      connectionDuration: this.#connectedAt
        ? Date.now() - this.#connectedAt
        : 0,
      messageCount: this.#messageCount,
      connectionState: this.#connectionManager.state,
      connectErrorCount: this.#connectErrorCount,
    });

    const connectionStatus = this.#connectionManager.state.name;
    switch (connectionStatus) {
      case ConnectionStatus.Connected: {
        if (this.#connectStart !== undefined) {
          lc.error?.(
            'disconnect() called while connected but connect start time is defined.',
          );
          // this._connectStart reset below.
        }
        break;
      }
      case ConnectionStatus.Closed:
        lc.debug?.('disconnect() called while closed');
        return;

      case ConnectionStatus.Initializing:
      case ConnectionStatus.Disconnected:
      case ConnectionStatus.Connecting:
      case ConnectionStatus.NeedsAuth:
      case ConnectionStatus.Error:
        break;

      default:
        unreachable(connectionStatus);
    }

    if (
      this.#connectedAt !== 0 &&
      Date.now() - this.#connectedAt >= STABLE_CONNECTION_MS
    ) {
      this.#transportFailures = 0;
    }

    this.#socketResolver = resolver();
    this.#messageCount = 0;
    this.#connectStart = undefined; // don't reset this._totalToConnectStart
    this.#connectedAt = 0;
    this.#socket?.removeEventListener('message', this.#onMessage);
    this.#socket?.removeEventListener('open', this.#onOpen);
    this.#socket?.removeEventListener('close', this.#onClose);
    this.#socket?.close(closeCode);
    this.#socket = undefined;
    this.#lastMutationIDsSent.clear();
    this.#pokeHandler.handleDisconnect();
    this.#queryManager.clearGotQueriesAuthoritative();

    const transition = getErrorConnectionTransition(reason);

    switch (transition.status) {
      case ConnectionStatus.NeedsAuth:
        this.#connectionManager.needsAuth(transition.reason);
        break;
      case ConnectionStatus.Error:
        this.#connectionManager.error(transition.reason);
        break;
      case ConnectionStatus.Disconnected:
        this.#connectionManager.disconnected(transition.reason);
        break;
      case ConnectionStatus.Closed:
        this.#connectionManager.closed();
        break;
      case NO_STATUS_TRANSITION:
        if (!this.#connectionManager.isInTerminalState()) {
          this.#connectionManager.connecting(transition.reason);
        }
        break;
      default:
        unreachable(transition);
    }
  }

  #handlePokeStart(_lc: LogContext, pokeMessage: PokeStartMessage): void {
    this.#abortPingTimeout();
    this.#pokeHandler.handlePokeStart(pokeMessage[1]);
  }

  #handlePokePart(_lc: LogContext, pokeMessage: PokePartMessage): void {
    this.#abortPingTimeout();
    const lastMutationIDChangeForSelf = this.#pokeHandler.handlePokePart(
      pokeMessage[1],
    );
    if (lastMutationIDChangeForSelf !== undefined) {
      this.#lastMutationIDReceived = lastMutationIDChangeForSelf;
    }
  }

  #handlePokeChunk(chunk: Uint8Array): void {
    this.#abortPingTimeout();
    this.#pokeHandler.handlePokeChunk(chunk);
  }

  #handlePokeEnd(_lc: LogContext, pokeMessage: PokeEndMessage): void {
    this.#abortPingTimeout();
    const result = this.#pokeHandler.handlePokeEnd(pokeMessage[1]);
    if (result?.hasRows) {
      // Receiving row data indicates that the client is in a good state and
      // can reset the reload backoff state.
      this.#resetReloadBackoff();
    }
    if (result?.lastMutationIDChangeForSelf !== undefined) {
      this.#lastMutationIDReceived = result.lastMutationIDChangeForSelf;
    }
  }

  #onPokeError(error: unknown): void {
    const lc = this.#lc;
    lc.info?.(
      'poke error, disconnecting?',
      !this.#connectionManager.is(ConnectionStatus.Disconnected),
    );

    // It is theoretically possible that we get disconnected during the
    // async poke above. Only disconnect if we are not already
    // disconnected.
    if (!this.#connectionManager.is(ConnectionStatus.Disconnected)) {
      const errorStr = String(error);
      const isBaseCookieError = errorStr.includes('unexpected base cookie');
      this.#disconnect(
        lc,
        new ClientError({
          kind: isBaseCookieError
            ? ClientErrorKind.UnexpectedBaseCookie
            : ClientErrorKind.Internal,
          message: isBaseCookieError
            ? 'Server returned unexpected base cookie during sync'
            : `Poke processing error: ${errorStr}`,
        }),
      );
    }
  }

  #handlePullResponse(
    lc: LogContext,
    pullResponseMessage: PullResponseMessage,
  ): void {
    this.#abortPingTimeout();
    const body = pullResponseMessage[1];
    lc = lc.withContext('requestID', body.requestID);
    lc.debug?.('Handling pull response', body);
    const resolver = this.#pendingPullsByRequestID.get(body.requestID);
    if (!resolver) {
      // This can happen because resolvers are deleted
      // from this._pendingPullsByRequestID when pulls timeout.
      lc.debug?.('No resolver found');
      return;
    }
    resolver.resolve(pullResponseMessage[1]);
  }

  async pusher(req: PushRequest, requestID: string): Promise<PusherResult> {
    // The deprecation of pushVersion 0 predates zero-client
    assert(req.pushVersion === 1, 'Expected pushVersion 1');
    // If we are connecting we wait until we are connected.
    await this.#connectionReadyResolver.promise;
    const lc = this.#lc.withContext('requestID', requestID);
    lc.debug?.(`pushing ${req.mutations.length} mutations`);
    assert(this.#socket, 'Expected socket to be connected for push');

    const isMutationRecoveryPush =
      req.clientGroupID !== (await this.#rep.clientGroupID);
    // A recovery push is for a different client group, so nothing has been sent
    // for it on this connection.
    const toSend = isMutationRecoveryPush
      ? req.mutations
      : req.mutations.filter(
          m => m.id > (this.#lastMutationIDsSent.get(m.clientID) ?? 0),
        );
    lc.debug?.(
      isMutationRecoveryPush ? 'pushing for recovery' : 'pushing',
      toSend.length,
      'mutations of',
      req.mutations.length,
      'mutations.',
    );
    const now = Date.now();
    for (const m of toSend) {
      const timestamp = now - Math.round(performance.now() - m.timestamp);
      const zeroM =
        m.name === CRUD_MUTATION_NAME
          ? ({
              type: MutationType.CRUD,
              timestamp,
              id: m.id,
              clientID: m.clientID,
              name: m.name,
              args: [mapCRUD(m.args as CRUDMutationArg, this.#clientToServer)],
            } satisfies CRUDMutation)
          : ({
              type: MutationType.Custom,
              timestamp,
              id: m.id,
              clientID: m.clientID,
              name: m.name,
              args: [m.args],
            } satisfies CustomMutation);
      const msg: PushMessage = [
        'push',
        {
          timestamp: now,
          clientGroupID: req.clientGroupID,
          mutations: [zeroM],
          pushVersion: req.pushVersion,
          requestID,
          traceparent: this.#options.getTraceparent?.(),
        },
      ];
      this.#send(msg);
      if (!isMutationRecoveryPush) {
        this.#lastMutationIDsSent.set(m.clientID, m.id);
      }
    }
    return {
      httpRequestInfo: {
        errorMessage: '',
        httpStatusCode: 200,
      },
    };
  }

  async #runLoop() {
    this.#lc.info?.(`Starting Zero version: ${version}`);

    if (this.#server === null) {
      this.#lc.info?.('No socket origin provided, not starting connect loop.');
      this.#connectionManager.disconnected(
        new ClientError({
          kind: ClientErrorKind.NoSocketOrigin,
          message: 'No server socket origin provided',
        }),
      );
      return;
    }

    let runLoopCounter = 0;
    const bareLogContext = this.#lc;
    const getLogContext = () => {
      let lc = bareLogContext;
      if (this.#socket) {
        lc = addWebSocketIDFromSocketToLogContext(this.#socket, lc);
      }
      return lc.withContext('runLoopCounter', runLoopCounter);
    };

    // Set initial auth from options
    const {auth} = this.#options;
    this.setAuth(auth);

    // Wait for the local work every connect attempt starts with: the replica
    // loaded (the cookie is read once it is), the client group ID and the
    // active clients. On a slow device with a large replica this takes tens of
    // seconds, and none of it depends on the server, so it happens in
    // `initializing` instead of spending the connecting window and the setup
    // deadline of the first attempts.
    // A local store that never finishes loading must not keep the run loop
    // alive past close().
    const closeSignal = this.#closeSignal;
    const closed = resolver<void>();
    const onClose = () => closed.resolve();
    closeSignal.addEventListener('abort', onClose, {once: true});
    try {
      const result = await promiseRace({
        initialized: Promise.all([
          this.#rep.cookie,
          this.#rep.clientGroupID,
          this.#activeClientsManager,
        ]),
        closed: closed.promise,
      });
      if (result.key === 'closed') {
        this.#lc.debug?.('Closed while initializing, not connecting');
        return;
      }
    } catch {
      // The first connect attempt awaits the same promises and reports the
      // failure through the usual disconnect path.
    } finally {
      closeSignal.removeEventListener('abort', onClose);
    }
    this.#connectionManager.initialized();

    let backoffMs: number | undefined;
    let additionalConnectParams: Record<string, string> | undefined;

    while (this.#connectionManager.shouldContinueRunLoop()) {
      runLoopCounter++;
      let lc = getLogContext();
      backoffMs = RUN_LOOP_INTERVAL_MS;

      try {
        const currentState = this.#connectionManager.state;

        switch (currentState.name) {
          case ConnectionStatus.Connecting:
          case ConnectionStatus.Disconnected: {
            if (this.#visibilityWatcher.visibilityState === 'hidden') {
              this.#metrics.setDisconnectedWaitingForVisible();
              // reset this._totalToConnectStart since this client
              // is no longer trying to connect due to being hidden.
              this.#totalToConnectStart = undefined;
            }

            // If hidden, we wait for the tab to become visible before trying again.
            // or for a state change (e.g. an error)
            const visibilityResult = await promiseRace({
              visible: this.#visibilityWatcher.waitForVisible(),
              stateChange: this.#connectionManager.waitForStateChange(),
            });

            if (visibilityResult.key === 'stateChange') {
              throwIfConnectionError(visibilityResult.result);
              break;
            }

            // If a reload is pending, do not try to reconnect.
            if (this.#reloadScheduled()) {
              break;
            }

            const ready = this.#connectionReadyResolver;
            assert(
              this.#currentConnectAttempt === undefined,
              'Connection attempt already active',
            );
            const attempt: ConnectAttemptControl = {
              controller: new AbortController(),
              connected: resolver(),
              events: [],
            };
            this.#currentConnectAttempt = attempt;
            this.#addConnectEvent(lc, attempt, 'starting the connection');
            attempt.clearTimeout = this.#armConnectTimeout(
              lc,
              attempt,
              'setup',
            );
            const canceled = resolver<never>();
            const abortHandler = () => canceled.reject(attempt.abortReason);
            attempt.controller.signal.addEventListener('abort', abortHandler, {
              once: true,
            });
            try {
              try {
                await Promise.race([
                  this.#connectAttempt(lc, additionalConnectParams, attempt),
                  canceled.promise,
                ]);
              } catch (ex) {
                const error = isZeroError(ex)
                  ? ex
                  : new ClientError(
                      {
                        kind: ClientErrorKind.Internal,
                        message: getErrorMessage(ex),
                      },
                      {cause: ex},
                    );
                if (!attempt.controller.signal.aborted) {
                  this.#disconnect(lc, error);
                }
                ready.reject(error);
                if (this.#connectionReadyResolver === ready) {
                  this.#connectionReadyResolver = connectionReadyResolver();
                }
                throw error;
              }
              ready.resolve();
              additionalConnectParams = undefined;
            } finally {
              attempt.clearTimeout?.();
              attempt.controller.signal.removeEventListener(
                'abort',
                abortHandler,
              );
              if (this.#currentConnectAttempt === attempt) {
                this.#currentConnectAttempt = undefined;
              }
            }

            throwIfConnectionError(this.#connectionManager.state);

            // Now we have a new socket, update lc with the new wsid.
            assert(this.#socket, 'Expected socket after reconnection');
            lc = getLogContext();

            lc.debug?.('Connected successfully');
            break;
          }

          case ConnectionStatus.Connected: {
            const ready = this.#connectionReadyResolver;
            // When connected we wait for whatever happens first out of:
            // - After pingTimeoutMs we send a ping
            // - We get a message
            // - The tab becomes hidden (with a delay)
            // - We get a state change (e.g. an error or disconnect)

            const controller = new AbortController();
            this.#abortPingTimeout = () => controller.abort();
            const [pingTimeoutPromise, pingTimeoutAborted] = sleepWithAbort(
              this.#getPingTimeoutMs(),
              controller.signal,
            );

            try {
              const raceResult = await promiseRace({
                waitForPing: pingTimeoutPromise,
                waitForPingAborted: pingTimeoutAborted,
                tabHidden: this.#visibilityWatcher.waitForHidden(),
                stateChange: this.#connectionManager.waitForStateChange(),
              });

              switch (raceResult.key) {
                case 'waitForPing': {
                  await this.#ping(lc);
                  break;
                }

                case 'waitForPingAborted':
                  break;

                case 'tabHidden': {
                  const hiddenError = new ClientError({
                    kind: ClientErrorKind.Hidden,
                    message: 'Connection closed because tab was hidden',
                  });
                  this.#disconnect(lc, hiddenError);
                  break;
                }

                case 'stateChange': {
                  throwIfConnectionError(raceResult.result);
                  break;
                }

                default:
                  unreachable(raceResult);
              }
            } finally {
              if (
                !this.#connectionManager.is(ConnectionStatus.Connected) &&
                this.#connectionReadyResolver === ready
              ) {
                this.#connectionReadyResolver = connectionReadyResolver();
              }
            }

            break;
          }

          case ConnectionStatus.NeedsAuth: {
            // we pause the run loop and wait for connect() to be called with new credentials
            lc.info?.(
              `Run loop paused in needs-auth state. Call zero.connection.connect({auth}) to resume.`,
              currentState.reason,
            );
            const resumeResult = await promiseRace({
              connectRequest: this.#connectionManager.waitForConnectRequest(),
              stateChange: this.#connectionManager.waitForStateChange(),
            });
            if (resumeResult.key === 'connectRequest') {
              this.#connectionManager.resumeFromConnectRequest();
            }
            break;
          }

          case ConnectionStatus.Error: {
            // we pause the run loop and wait for a state change
            lc.info?.(
              `Run loop paused in error state. Call zero.connection.connect() to resume.`,
              currentState.reason,
              ...getErrorCauses(currentState.reason),
            );
            const resumeResult = await promiseRace({
              connectRequest: this.#connectionManager.waitForConnectRequest(),
              stateChange: this.#connectionManager.waitForStateChange(),
            });
            if (resumeResult.key === 'connectRequest') {
              this.#connectionManager.resumeFromConnectRequest();
            }
            break;
          }

          case ConnectionStatus.Closed:
            // run loop will terminate
            break;

          case ConnectionStatus.Initializing:
            // initialized() is called before the loop starts.
            unreachable();

          default:
            unreachable(currentState);
        }
      } catch (ex) {
        const isClientClosedError =
          isClientError(ex) && ex.kind === ClientErrorKind.ClientClosed;

        const transition = getErrorConnectionTransition(ex);

        if (
          !this.#connectionManager.is(ConnectionStatus.Connected) &&
          !isClientClosedError
        ) {
          // Only errors that stop the run loop are logged at error. Routine
          // reconnects (dropped sockets, timeouts, rebalances) and auth
          // failures are expected in practice.
          let level: LogLevel;
          switch (transition.status) {
            case ConnectionStatus.Error:
              level = 'error';
              break;
            case ConnectionStatus.Disconnected:
            case ConnectionStatus.Closed:
              level = 'info';
              break;
            default:
              level = 'warn';
          }
          const kind = isServerError(ex) ? ex.kind : 'Unknown Error';
          // Same reasoning as in #handleErrorMessage: a rejected client group
          // is recovered, so its connect failure is not an error either.
          if (kind === ErrorKind.ClientNotFound) {
            level = 'warn';
          }
          lc[level]?.('Failed to connect', ex, ...getErrorCauses(ex), kind, {
            lmid: this.#lastMutationIDReceived,
            baseCookie: this.#connectCookie,
          });
        }

        lc.debug?.(
          'Got an exception in the run loop',
          'state:',
          this.#connectionManager.state,
          'exception:',
          ex,
        );

        let sleepMs: number | undefined = undefined;
        switch (transition.status) {
          case NO_STATUS_TRANSITION: {
            // We continue the loop because the error does not indicate
            // a need to transition to a new state and we should continue retrying

            // A transport failure carries no backoff instructions, and its
            // usual cause clears within seconds, so it is retried soon, then
            // less often. Errors sent by the server keep the full interval,
            // adjusted by any backoff they carry.
            if (isTransportFailure(transition.reason)) {
              this.#transportFailures++;
              backoffMs = reconnectBackoffMs(
                this.#transportFailures,
                RUN_LOOP_INTERVAL_MS,
              );
            }

            const backoffParams = getBackoffParams(transition.reason);
            if (backoffParams) {
              if (backoffParams.minBackoffMs !== undefined) {
                backoffMs = Math.max(backoffMs, backoffParams.minBackoffMs);
              }
              if (backoffParams.maxBackoffMs !== undefined) {
                backoffMs = Math.min(backoffMs, backoffParams.maxBackoffMs);
              }
              additionalConnectParams = backoffParams.reconnectParams;
            }

            lc.debug?.(
              'Sleeping',
              backoffMs,
              'ms before reconnecting due to error, state:',
              this.#connectionManager.state,
            );
            sleepMs = backoffMs;
            break;
          }
          case ConnectionStatus.NeedsAuth: {
            lc.debug?.(
              'Auth error encountered, transitioning to needs-auth state',
            );
            this.#connectionManager.needsAuth(transition.reason);
            // run loop will enter the needs-auth state case and await a state change
            break;
          }
          case ConnectionStatus.Error: {
            lc.debug?.('Fatal error encountered, transitioning to error state');

            this.#connectionManager.error(transition.reason);
            // run loop will enter the error state case and await a state change
            break;
          }
          case ConnectionStatus.Disconnected: {
            this.#connectionManager.disconnected(transition.reason);
            break;
          }
          case ConnectionStatus.Closed: {
            break;
          }
          default:
            unreachable(transition);
        }

        // refresh to ensure any persisted snapshots that we're not refreshed
        // becasue refreshes are disabled while connecting and connected and
        // were not received via poke from the server, are picked up.
        // Do this before back off sleep.
        if (transition.status !== ConnectionStatus.Closed) {
          try {
            this.#forceEnableRefresh = true;
            await this.#rep.runRefresh();
          } catch (ex) {
            if (ex instanceof AbortError) {
              this.#lc.debug?.(
                `Refresh from storage did not complete before close.`,
              );
            } else {
              this.#lc.error?.(`Error during refresh from storage`, ex);
            }
          } finally {
            this.#forceEnableRefresh = false;
          }
        }

        if (sleepMs) {
          await sleep(sleepMs);
        }
      }
    }
  }

  async puller(req: PullRequest, requestID: string): Promise<PullerResult> {
    // The deprecation of pushVersion 0 predates zero-client
    assert(req.pullVersion === 1, 'Expected pullVersion 1');
    const lc = this.#lc.withContext('requestID', requestID);
    lc.debug?.('Pull', req);
    // Pull request for this instance's client group.  A no-op response is
    // returned as pulls for this client group are handled via poke over the
    // socket.
    if (req.clientGroupID === (await this.#rep.clientGroupID)) {
      return {
        httpRequestInfo: {
          errorMessage: '',
          httpStatusCode: 200,
        },
      };
    }

    // If we are connecting we wait until we are connected.
    await this.#connectionReadyResolver.promise;
    assert(
      this.#socket,
      'Expected socket to be connected for mutation recovery pull',
    );
    // Mutation recovery pull.
    lc.debug?.('Pull is for mutation recovery');
    const cookie = valita.parse(
      req.cookie,
      nullableVersionSchema,
      'passthrough',
    );
    const pullRequestMessage: PullRequestMessage = [
      'pull',
      {
        clientGroupID: req.clientGroupID,
        cookie,
        requestID,
      },
    ];
    this.#send(pullRequestMessage);
    const pullResponseResolver: Resolver<PullResponseBody> = resolver();
    this.#pendingPullsByRequestID.set(requestID, pullResponseResolver);
    try {
      const raceResult = await promiseRace({
        timeout: sleep(PULL_TIMEOUT_MS),
        success: pullResponseResolver.promise,
      });
      switch (raceResult.key) {
        case 'timeout':
          lc.debug?.('Mutation recovery pull timed out');
          throw new ClientError({
            kind: ClientErrorKind.PullTimeout,
            message: 'Pull timed out',
          });
        case 'success': {
          lc.debug?.('Returning mutation recovery pull response');
          const response = await pullResponseResolver.promise;
          return {
            response: {
              cookie: response.cookie,
              lastMutationIDChanges: response.lastMutationIDChanges,
              patch: [],
            },
            httpRequestInfo: {
              errorMessage: '',
              httpStatusCode: 200,
            },
          };
        }
        default:
          unreachable(raceResult);
      }
    } finally {
      pullResponseResolver.reject(
        new ClientError({
          kind: ClientErrorKind.PullTimeout,
          message: 'Pull timed out',
        }),
      );
      this.#pendingPullsByRequestID.delete(requestID);
    }
  }

  /**
   * Sets the authentication token on the replicache instance.
   *
   * @param auth - The authentication token to set.
   */
  setAuth(auth: string | undefined | null): void {
    checkAuthValid(this.#userID, auth);

    this.#rep.auth = toReplicacheAuthToken(auth);

    if (auth) {
      this.sendIfConnected(['updateAuth', {auth}]);
    }
  }

  /**
   * Starts a ping and waits for a pong.
   */
  async #ping(lc: LogContext): Promise<void> {
    lc.debug?.('pinging');
    const {promise, resolve} = resolver();
    this.#onPong = resolve;
    const pingMessage: PingMessage = ['ping', {}];
    const t0 = performance.now();
    assert(this.#socket, 'Expected socket to be connected for ping');
    this.#send(pingMessage);

    const raceResult = await promiseRace({
      waitForPong: promise,
      pingTimeout: sleep(this.#getPingTimeoutMs()),
      stateChange: this.#connectionManager.waitForStateChange(),
    });

    const delta = performance.now() - t0;
    switch (raceResult.key) {
      case 'waitForPong': {
        lc.debug?.('ping succeeded in', delta, 'ms');
        return;
      }

      case 'pingTimeout': {
        lc.info?.('ping failed in', delta, 'ms - disconnecting');
        const pingTimeoutError = new ClientError({
          kind: ClientErrorKind.PingTimeout,
          message: 'Server ping request failed',
        });
        this.#disconnect(lc, pingTimeoutError);
        throw pingTimeoutError;
      }

      case 'stateChange': {
        lc.debug?.(
          'ping aborted due to connection state change',
          raceResult.result,
        );
        throwIfConnectionError(raceResult.result);
        break;
      }

      default:
        unreachable(raceResult);
    }
  }

  // Sends a set of metrics to the server. Throws unless the server
  // returns 200.
  // TODO: Reenable metrics reporting
  async #reportMetrics(_allSeries: Series[]) {
    // if (this.#server === null) {
    //   this.#lc.info?.('Skipping metrics report, socketOrigin is null');
    //   return;
    // }
    // const body = JSON.stringify({series: allSeries});
    // const url = new URL('/api/metrics/v0/report', this.#server);
    // url.searchParams.set('clientID', this.#rep.clientID);
    // url.searchParams.set('clientGroupID', await this.#rep.clientGroupID);
    // url.searchParams.set('userID', this.#userID);
    // url.searchParams.set('requestID', nanoid());
    // const res = await fetch(url.toString(), {
    //   method: 'POST',
    //   body,
    //   keepalive: true,
    // });
    // if (!res.ok) {
    //   const maybeBody = await res.text();
    //   throw new Error(
    //     `unexpected response: ${res.status} ${res.statusText} body: ${maybeBody}`,
    //   );
    // }
  }

  #checkConnectivity(reason: string) {
    this.#checkConnectivityAsync(reason);
  }

  #checkConnectivityAsync(_reason: string) {
    // skipping connectivity checks for now - the server doesn't respond to
    // them so it just creates noise.
    // assert(this.#server);
    // if (this.#closed) {
    //   return;
    // }
    // try {
    //   await checkConnectivity(
    //     reason,
    //     this.#server,
    //     this.#lc,
    //     this.#closeAbortController.signal,
    //     this.#enableAnalytics,
    //   );
    // } catch (e) {
    //   this.#lc.info?.('Error checking connectivity for', reason, e);
    // }
  }
}

export class OnlineManager extends Subscribable<boolean> {
  #online = false;

  setOnline(online: boolean): void {
    if (this.#online === online) {
      return;
    }
    this.#online = online;
    this.notify(online);
  }

  get online(): boolean {
    return this.#online;
  }
}

export async function createSocket(
  rep: Pick<ReplicacheImpl, 'profileID'>,
  queryManager: Pick<QueryManager, 'getQueriesPatch'>,
  deleteClientsManager: Pick<DeleteClientsManager, 'getDeletedClients'>,
  socketOrigin: WSString,
  baseCookie: NullableVersion,
  clientID: string,
  clientGroupID: string,
  clientSchema: ClientSchema,
  userID: string | undefined,
  auth: string | undefined,
  lmid: number,
  wsid: string,
  debugPerf: boolean,
  lc: LogContext,
  userPushURL: string | undefined,
  userPushHeaders: Record<string, string> | undefined,
  userQueryURL: string | undefined,
  userQueryHeaders: Record<string, string> | undefined,
  additionalConnectParams: Record<string, string> | undefined,
  activeClientsManager: Pick<ActiveClientsManager, 'activeClients'>,
  maxHeaderLength = 1024 * 8,
  onEvent?: (event: string) => void,
): Promise<
  [
    WebSocket,
    Map<string, UpQueriesPatchOp> | undefined,
    DeleteClientsBody | undefined,
  ]
> {
  onEvent?.('reading the profile ID');
  const url = await createConnectionURL(
    socketOrigin,
    clientID,
    clientGroupID,
    userID,
    baseCookie,
    lmid,
    wsid,
    rep,
    debugPerf,
    additionalConnectParams,
    lc,
  );

  // Pass auth to the server via the `Sec-WebSocket-Protocol` header by passing
  // it as a `protocol` to the `WebSocket` constructor.  The empty string is an
  // invalid `protocol`, and will result in an exception, so pass undefined
  // instead.  encodeURIComponent to ensure it only contains chars allowed
  // for a `protocol`.
  const WS = mustGetBrowserGlobal('WebSocket');
  const queriesPatchP = queryManager.getQueriesPatch();
  onEvent?.('reading deleted clients');
  const deletedClientsArray = await deleteClientsManager.getDeletedClients();
  let deletedClients: DeleteClientsBody | undefined =
    convertDeletedClientsToBody(deletedClientsArray, clientGroupID);
  onEvent?.('reading desired queries');
  let queriesPatch: Map<string, UpQueriesPatchOp> | undefined =
    await queriesPatchP;
  const {activeClients} = activeClientsManager;

  let secProtocol = encodeSecProtocols(
    [
      'initConnection',
      {
        desiredQueriesPatch: [...queriesPatch.values()],
        deleted: skipEmptyDeletedClients(deletedClients),
        // The clientSchema only needs to be sent for the very first request.
        // Henceforth it is stored with the CVR and verified automatically.
        ...(baseCookie === null ? {clientSchema} : {}),
        userPushURL,
        userPushHeaders,
        userQueryURL,
        userQueryHeaders,
        activeClients: [...activeClients],
      },
    ],
    auth,
  );
  if (secProtocol.length > maxHeaderLength) {
    secProtocol = encodeSecProtocols(undefined, auth);
    if (secProtocol.length > maxHeaderLength) {
      lc.warn?.(
        `Encoded auth token length (${secProtocol.length}) exceeds ` +
          `ZeroOptions.maxHeaderLength (${maxHeaderLength}). This may ` +
          `cause connection failures.`,
      );
    }
    queriesPatch = undefined;
  } else {
    deletedClients = undefined;
  }
  onEvent?.('creating the WebSocket');
  const socket = new WS(
    // toString() required for RN URL polyfill.
    url.toString(),
    secProtocol,
  );
  socket.binaryType = 'arraybuffer';
  return [socket, queriesPatch, skipEmptyDeletedClients(deletedClients)];
}

export async function createConnectionURL(
  socketOrigin: HTTPString | WSString,
  clientID: string,
  clientGroupID: string,
  userID: string | undefined,
  baseCookie: string | null,
  lmid: number,
  wsid: string,
  rep: Pick<ReplicacheImpl<{}>, 'profileID'>,
  debugPerf: boolean,
  additionalConnectParams: Record<string, string> | undefined,
  lc: LogContext<unknown[], unknown[], unknown[], unknown[]>,
) {
  const url = new URL(
    appendPath(socketOrigin, `/sync/v${PROTOCOL_VERSION}/connect`),
  );
  const {searchParams} = url;
  searchParams.set('clientID', clientID);
  searchParams.set('clientGroupID', clientGroupID);
  if (userID !== undefined) {
    searchParams.set('userID', userID);
  }
  searchParams.set('baseCookie', baseCookie === null ? '' : String(baseCookie));
  searchParams.set('ts', String(performance.now()));
  searchParams.set('lmid', String(lmid));
  searchParams.set('wsid', wsid);
  searchParams.set('profileID', await rep.profileID);
  if (debugPerf) {
    searchParams.set('debugPerf', true.toString());
  }
  if (additionalConnectParams) {
    for (const k in additionalConnectParams) {
      if (searchParams.has(k)) {
        lc.warn?.(`skipping conflicting parameter ${k}`);
      } else {
        searchParams.set(k, additionalConnectParams[k]);
      }
    }
  }

  lc.info?.('Connecting to', url.toString());
  return url;
}

function skipEmptyArray<T>(
  arr: readonly T[] | undefined,
): readonly T[] | undefined {
  return arr && arr.length > 0 ? arr : undefined;
}

function skipEmptyDeletedClients(
  deletedClients: DeleteClientsBody | undefined,
): DeleteClientsBody | undefined {
  if (!deletedClients) {
    return undefined;
  }
  const {clientIDs, clientGroupIDs} = deletedClients;
  if (
    (!clientIDs || clientIDs.length === 0) &&
    (!clientGroupIDs || clientGroupIDs.length === 0)
  ) {
    return undefined;
  }
  const data: Writable<DeleteClientsBody> = {};
  data.clientIDs = skipEmptyArray(clientIDs);
  data.clientGroupIDs = skipEmptyArray(clientGroupIDs);
  return data;
}

function convertDeletedClientsToBody(
  deletedClients: DeletedClients,
  clientGroupID: ClientGroupID,
): DeleteClientsBody | undefined {
  if (deletedClients.length === 0) {
    return undefined;
  }

  const clientIDs = deletedClients
    .filter(pair => pair.clientID && pair.clientGroupID === clientGroupID)
    .map(pair => pair.clientID);
  if (clientIDs.length === 0) {
    return undefined;
  }

  // We no longer send clientGroupIDs
  return {clientIDs};
}

/**
 * Adds the wsid query parameter to the log context. If the URL does not
 * have a wsid we use a randomID instead.
 */
function addWebSocketIDFromSocketToLogContext(
  {url}: {url: string},
  lc: LogContext,
): LogContext {
  const wsid = new URL(url).searchParams.get('wsid') ?? nanoid();
  return addWebSocketIDToLogContext(wsid, lc);
}

function addWebSocketIDToLogContext(wsid: string, lc: LogContext): LogContext {
  return lc.withContext('wsid', wsid);
}

async function makeActiveClientsManager(
  clientGroupID: Promise<string>,
  clientID: string,
  signal: AbortSignal,
  onDelete: ActiveClientsManager['onDelete'],
  lc: LogContext,
): Promise<ActiveClientsManager> {
  // Timed from here rather than from the await in #connectAttempt: this runs
  // at construction, in parallel with everything else, so by the time an
  // attempt asks for it the wait is usually already over. Waiting for the
  // client group ID is the database opening, which is timed on its own.
  const groupID = await clientGroupID;
  const start = performance.now();
  const manager = await ActiveClientsManager.create(groupID, clientID, signal);
  const elapsed = performance.now() - start;

  // navigator.locks does not exist on React Native, where this falls back to
  // an in-process stand-in that only ever sees this client. That changes both
  // what the timing means and how much the client list can be trusted, so say
  // which one produced the number.
  const locks = getBrowserGlobal('navigator')?.locks ? 'native' : 'fallback';
  if (elapsed > SLOW_ACTIVE_CLIENTS_THRESHOLD_MS) {
    lc.warn?.(`Initializing active clients took ${Math.round(elapsed)}ms`, {
      locks,
    });
  } else {
    lc.debug?.('Initialized active clients in', Math.round(elapsed), 'ms', {
      locks,
    });
  }

  manager.onDelete = onDelete;
  return manager;
}
