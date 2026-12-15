import {LogContext, type LogLevel, type LogSink} from '@rocicorp/logger';
import {
  ReplicacheImpl,
  type ReplicacheImplOptions,
} from '../../../replicache/src/impl.ts';
import type {Store as KVStore} from '../../../replicache/src/kv/store.ts';
import {dropMatchingDatabases} from '../../../replicache/src/persist/collect-idb-databases.ts';
import type {Puller} from '../../../replicache/src/puller.ts';
import type {Pusher} from '../../../replicache/src/pusher.ts';
import type {ReplicacheOptions} from '../../../replicache/src/replicache-options.ts';
import type {
  ClientGroupID,
  ClientID,
} from '../../../replicache/src/sync/ids.ts';
import type {
  MutatorDefs,
  UpdateNeededReason as ReplicacheUpdateNeededReason,
} from '../../../replicache/src/types.ts';
import {assert, unreachable} from '../../../shared/src/asserts.ts';
import {getBrowserGlobal} from '../../../shared/src/browser-env.ts';
import {getDocumentVisibilityWatcher} from '../../../shared/src/document-visible.ts';
import {h64} from '../../../shared/src/hash.ts';
import type {ReadonlyJSONValue} from '../../../shared/src/json.ts';
import {must} from '../../../shared/src/must.ts';
import {type Resolver} from '../../../shared/src/resolver.ts';
import {emptyFunction} from '../../../shared/src/sentinels.ts';
import {assertTesting, TESTING} from '../../../shared/src/testing.ts';
import {ErrorKind} from '../../../zero-protocol/src/error-kind.ts';
import type {MutationID} from '../../../zero-protocol/src/mutation-id.ts';
import {clientSchemaFrom} from '../../../zero-schema/src/builder/schema-builder.ts';
import type {
  BaseDefaultContext,
  BaseDefaultSchema,
  DefaultContext,
  DefaultSchema,
} from '../../../zero-types/src/default-types.ts';
import type {Schema} from '../../../zero-types/src/schema.ts';
import type {ViewFactory} from '../../../zql/src/ivm/view.ts';
import {
  isMutatorRegistry,
  iterateMutators,
} from '../../../zql/src/mutate/mutator-registry.ts';
import type {
  AnyMutator,
  MutateRequest,
} from '../../../zql/src/mutate/mutator.ts';
import {createRunnableBuilder} from '../../../zql/src/query/create-builder.ts';
import {
  type ClientMetricMap,
  type MetricMap,
  isClientMetric,
} from '../../../zql/src/query/metrics-delegate.ts';
import type {QueryDelegate} from '../../../zql/src/query/query-delegate.ts';
import {
  type QueryOrQueryRequest,
  addContextToQuery,
} from '../../../zql/src/query/query-registry.ts';
import {
  type HumanReadable,
  type MaterializeOptions,
  type PreloadOptions,
  type RunOptions,
} from '../../../zql/src/query/query.ts';
import type {ConditionalSchemaQuery} from '../../../zql/src/query/schema-query.ts';
import type {TypedView} from '../../../zql/src/query/typed-view.ts';

import {ClientErrorKind} from './client-error-kind.ts';
import type {ConnectionManager} from './connection-manager.ts';
import {ConnectionStatus} from './connection-status.ts';
import {type Connection, ConnectionImpl} from './connection.ts';
import {ZeroContext} from './context.ts';
import {
  type BatchMutator,
  addTableCRUDProperties,
  makeCRUDMutateBatch,
} from './crud.ts';
import type {CustomMutatorDefs, MutatorResult} from './custom.ts';
import {shouldEnableAnalytics} from './enable-analytics.ts';
import {ClientError} from './error.ts';
import {type HTTPString} from './http-string.ts';
import {Inspector} from './inspector/inspector.ts';
import {IVMSourceBranch} from './ivm-branch.ts';
import {type LogOptions, createLogOptions} from './log-options.ts';
import type {MakeMutatePropertyType} from './make-mutate-property.ts';
import {addCustomMutatorsProperties} from './make-mutate-property.ts';
import {
  makeReplicacheMutators,
  type WithCRUD,
} from './make-replicache-mutators.ts';
import {MutationTracker} from './mutation-tracker.ts';
import {MutatorProxy} from './mutator-proxy.ts';
import type {UpdateNeededReason, ZeroOptions} from './options.ts';
import {QueryManager} from './query-manager.ts';
import {
  reloadScheduled,
  reloadWithReason,
  reportReloadReason,
  resetBackoff,
} from './reload-error-handler.ts';
import {ReplicacheClientStore} from './replicache-client-store.ts';
import {getServer} from './server-option.ts';
import {STORAGE_VERSION} from './storage-version.ts';
import {version} from './version.ts';
import {ZeroConnection, checkAuthValid} from './zero-connection.ts';
import {ZeroRep} from './zero-rep.ts';

export type TestingContext = {
  puller: Puller;
  pusher: Pusher;
  setReload: (r: () => void) => void;
  logOptions: LogOptions;
  connectStart: () => number | undefined;
  socketResolver: () => Resolver<WebSocket>;
  connectionManager: () => ConnectionManager;
  queryDelegate: () => QueryDelegate;
  queryManager: () => QueryManager;
  enableRefresh: () => boolean;
};

export const exposedToTestingSymbol = Symbol();
export const createLogOptionsSymbol = Symbol();

interface TestZero {
  [exposedToTestingSymbol]?: TestingContext;
  [createLogOptionsSymbol]?: (options: {
    consoleLogLevel: LogLevel;
    server: string | null;
  }) => LogOptions;
}

function asTestZero<
  S extends BaseDefaultSchema,
  MD extends CustomMutatorDefs | undefined,
  C extends BaseDefaultContext,
>(z: Zero<S, MD, C>): TestZero {
  return z as TestZero;
}

// These moved to zero-connection.ts with the connection half of the client.
export {
  CONNECT_TIMEOUT_MS,
  OnlineManager,
  PULL_TIMEOUT_MS,
  RUN_LOOP_INTERVAL_MS,
  createConnectionURL,
  createSocket,
} from './zero-connection.ts';

/**
 * Default timeout for ping operations. Controls both:
 * - How long to wait in idle before sending a ping
 * - How long to wait for a pong response
 */
export const DEFAULT_PING_TIMEOUT_MS = 5_000;

export const DEFAULT_DISCONNECT_HIDDEN_DELAY_MS = 5 * 60 * 1000;

/**
 * The amount of time we allow for continuous connecting attempts before
 * transitioning to disconnected state.
 */
export const DEFAULT_DISCONNECT_TIMEOUT_MS = 60 * 1_000;

const DEFAULT_QUERY_CHANGE_THROTTLE_MS = 10;

export const LOGGED_OUT_STORAGE_USER_ID = '__anonymous__';

function convertOnUpdateNeededReason(
  reason: ReplicacheUpdateNeededReason,
): UpdateNeededReason {
  return {type: reason.type};
}

function updateNeededReloadReasonMessage(reason: UpdateNeededReason) {
  const {type} = reason;
  let reasonMsg = '';
  switch (type) {
    case 'NewClientGroup':
      reasonMsg =
        "This client could not sync with a newer client. This is probably due to another tab loading a newer incompatible version of the app's code.";
      break;
    case 'VersionNotSupported':
      reasonMsg =
        "The server no longer supports this client's protocol version.";
      break;
    case 'SchemaVersionNotSupported':
      reasonMsg = 'Client and server schemas incompatible.';
      break;
    default:
      unreachable(type);
  }
  if (reason.message) {
    reasonMsg += ' ' + reason.message;
  }
  return reasonMsg;
}

const ON_CLIENT_STATE_NOT_FOUND_REASON_CLIENT =
  'The local persistent state needed to synchronize this client has been garbage collected or was found to be corrupt.';

const internalReplicacheImplMap = new WeakMap<object, ReplicacheImpl>();

export function getInternalReplicacheImplForTesting(
  z: object,
): ReplicacheImpl<MutatorDefs> {
  assertTesting();
  return must(internalReplicacheImplMap.get(z));
}

export type ZeroMutate<
  S extends Schema,
  MD extends CustomMutatorDefs | undefined,
  C,
> = MakeMutatePropertyType<S, MD, C> &
  // Also callable with MutateRequest: zero.mutate(mr)
  // oxlint-disable-next-line no-explicit-any
  ((mr: MutateRequest<any, S, C, any>) => MutatorResult);

export class Zero<
  const S extends BaseDefaultSchema = DefaultSchema,
  MD extends CustomMutatorDefs | undefined = undefined,
  C extends BaseDefaultContext = DefaultContext,
> {
  readonly version = version;

  readonly #rep: ReplicacheImpl<WithCRUD<MutatorDefs>>;
  readonly #server: HTTPString | null;
  readonly userID: string | undefined;
  readonly storageKey: string;

  readonly #lc: LogContext;
  readonly #logOptions: LogOptions;
  readonly #enableAnalytics: boolean;

  readonly #queryManager: QueryManager;
  readonly #ivmMain: IVMSourceBranch;
  readonly #mutationTracker: MutationTracker;

  readonly #onUpdateNeeded: (reason: UpdateNeededReason) => void;
  readonly #onClientStateNotFound: (kind: ErrorKind, message: string) => void;

  /**
   * The timeout in milliseconds for ping operations. Controls both:
   * - How long to wait in idle before sending a ping
   * - How long to wait for a pong response
   *
   * Total time to detect a dead connection is 2 × pingTimeoutMs.
   *
   * The new value will take effect on the next ping cycle.
   */
  pingTimeoutMs: number;

  readonly #zeroContext: ZeroContext;

  #closeAbortController = new AbortController();

  readonly #visibilityWatcher;

  /**
   * The connection to zero-cache: the socket, the run loop and the connection
   * state. Everything it needs from this class is passed to its constructor.
   */
  readonly #zeroConnection: ZeroConnection;
  readonly #connection: Connection;
  #inspector: Inspector | undefined;

  readonly #options: ZeroOptions<S, MD, C>;
  readonly #kvStore: ZeroOptions<S, MD, C>['kvStore'];

  /**
   * Query builders for each table in the schema.
   *
   * @deprecated Use {@link createBuilder} to create query builders instead.
   */
  readonly query: ConditionalSchemaQuery<S>;

  // Store as field to allow test subclass to override. Web API doesn't allow
  // overwriting location fields for security reasons.
  #reload = () => getBrowserGlobal('location')?.reload();

  /**
   * Constructs a new Zero client.
   */

  constructor(options: ZeroOptions<S, MD, C>) {
    const {
      userID,
      storageKey,
      onOnlineChange,
      onUpdateNeeded,
      onClientStateNotFound,
      onStorageFailure,
      hiddenTabDisconnectDelay = DEFAULT_DISCONNECT_HIDDEN_DELAY_MS,
      pingTimeoutMs = DEFAULT_PING_TIMEOUT_MS,
      disconnectTimeoutMs = DEFAULT_DISCONNECT_TIMEOUT_MS,
      schema,
      batchViewUpdates = applyViewUpdates => applyViewUpdates(),
      maxRecentQueries = 0,
      slowMaterializeThreshold = 5_000,
    } = options;

    if (userID === '') {
      throw new ClientError({
        kind: ClientErrorKind.Internal,
        message:
          'ZeroOptions.userID should not be empty. Omit it entirely for logged-out clients.',
      });
    }

    checkAuthValid(userID ?? undefined, options.auth);

    const cacheURL = options.cacheURL ?? options.server;
    const server = getServer(cacheURL);
    this.#enableAnalytics = shouldEnableAnalytics(
      server,
      false /*options.enableAnalytics,*/, // Reenable analytics
    );

    let {kvStore = 'idb'} = options;
    if (kvStore === 'idb') {
      if (!getBrowserGlobal('indexedDB')) {
        // oxlint-disable-next-line no-console
        console.warn(
          'IndexedDB is not supported in this environment. Falling back to memory storage.',
        );
        kvStore = 'mem';
      }
    }

    if (hiddenTabDisconnectDelay < 0) {
      throw new ClientError({
        kind: ClientErrorKind.Internal,
        message: 'ZeroOptions.hiddenTabDisconnectDelay must not be negative.',
      });
    }

    this.#kvStore = kvStore;

    this.pingTimeoutMs = pingTimeoutMs;

    this.#options = options;

    this.#logOptions = this.#createLogOptions({
      consoleLogLevel: options.logLevel ?? 'warn',
      server: null, //server, // Reenable remote logging
      enableAnalytics: this.#enableAnalytics,
      consoleLogSink: options.logSink,
    });
    const logOptions = this.#logOptions;

    const sink = logOptions.logSink;
    const lc = new LogContext(logOptions.logLevel, {}, sink);

    this.#mutationTracker = new MutationTracker(
      lc,
      (upTo: MutationID) =>
        this.#zeroConnection.sendIfConnected(['ackMutationResponses', upTo]),
      error => this.#zeroConnection.disconnect(lc, error),
    );

    this.#ivmMain = new IVMSourceBranch(schema.tables);

    const {enableLegacyQueries = false} = schema;

    const replicacheMutators = makeReplicacheMutators<S, C>(
      schema,
      options.mutators,
      this.context,
      lc,
    );

    this.storageKey = storageKey ?? '';

    const {clientSchema, hash} = clientSchemaFrom(schema);

    // Create a hash that includes storage key, URL configuration, and query parameters
    const nameKey = JSON.stringify({
      storageKey: this.storageKey,
      mutateUrl: options.mutateURL ?? '',
      queryUrl: options.queryURL ?? options.getQueriesURL ?? '',
    });
    const hashedKey = h64(nameKey).toString(36);
    // Logged-out clients still need a stable local storage namespace.
    // This sentinel is only for IDB naming; logged-out connections omit userID on the wire.
    const storageScopedUserID = userID ?? LOGGED_OUT_STORAGE_USER_ID;

    const replicacheOptions: ReplicacheOptions<WithCRUD<MutatorDefs>> = {
      // What the local database holds depends on the ClientSchema and on how
      // Zero stores it (STORAGE_VERSION).
      schemaVersion: `${STORAGE_VERSION}.${hash}`,
      logLevel: logOptions.logLevel,
      logSinks: [logOptions.logSink],
      mutators: replicacheMutators,
      name: `zero-${storageScopedUserID}-${hashedKey}`,
      pusher: (req, reqID) => this.#zeroConnection.pusher(req, reqID),
      puller: (req, reqID) => this.#zeroConnection.puller(req, reqID),
      pushDelay: 0,
      requestOptions: {
        maxDelayMs: 0,
        minDelayMs: 0,
      },
      licenseKey: 'zero-client-static-key',
      kvStore,
    };

    this.#visibilityWatcher = getDocumentVisibilityWatcher(
      getBrowserGlobal('document'),
      hiddenTabDisconnectDelay,
      this.#closeAbortController.signal,
    );

    this.#zeroContext = new ZeroContext(
      lc,
      this.#ivmMain,
      (ast, ttl, gotCallback) => {
        if (enableLegacyQueries) {
          return this.#queryManager.addLegacy(ast, ttl, gotCallback);
        }
        // legacy queries are client side only. Do not track with the server
        return emptyFunction;
      },
      (ast, customQueryID, ttl, gotCallback) =>
        this.#queryManager.addCustom(ast, customQueryID, ttl, gotCallback),
      (ast, ttl) => {
        if (enableLegacyQueries) {
          this.#queryManager.updateLegacy(ast, ttl);
        }
      },
      (customQueryID, ttl) =>
        this.#queryManager.updateCustom(customQueryID, ttl),
      () => this.#queryManager.flushBatch(),
      batchViewUpdates,
      this.#addMetric,
      assertValidRunOptions,
      this.#visibilityWatcher,
    );

    this.query = createRunnableBuilder(this.#zeroContext, schema);

    const replicacheImplOptions: ReplicacheImplOptions = {
      enableClientGroupForking: false,
      enableMutationRecovery: false,
      enablePullAndPushInOpen: false, // Zero calls push in its connection management code
      enableRefresh: () => this.#zeroConnection.enableRefresh(),
      onClientsDeleted: deletedClients =>
        this.#zeroConnection.onClientsDeleted(deletedClients),
      zero: new ZeroRep(
        this.#zeroContext,
        this.#ivmMain,
        options.mutators !== undefined,
        this.#mutationTracker,
      ),
    };

    const rep = new ReplicacheImpl(replicacheOptions, replicacheImplOptions);
    this.#rep = rep;

    if (TESTING) {
      internalReplicacheImplMap.set(this, rep);
    }
    this.#server = server;
    this.userID = userID ?? undefined;
    this.#lc = lc.withContext('clientID', rep.clientID);

    if (userID === 'anon' && !options.auth) {
      this.#lc.warn?.(
        'ZeroOptions.userID "anon" is deprecated for logged-out clients. Omit it entirely for logged-out clients.',
      );
    }

    const clientStore = new ReplicacheClientStore(rep, schema);
    this.#mutationTracker.setClientIDAndWatch(rep.clientID, clientStore);

    // Members that are not created yet (the query manager, the update-needed
    // and client-state-not-found callbacks) are passed as functions that look
    // them up when called. None of them is called before this constructor
    // returns.
    this.#zeroConnection = new ZeroConnection({
      lc: this.#lc,
      server,
      userID: this.userID,
      options,
      schema,
      clientSchema,
      kvStore,
      enableAnalytics: this.#enableAnalytics,
      disconnectTimeoutMs,
      getPingTimeoutMs: () => this.pingTimeoutMs,
      onOnlineChange,
      rep,
      clientStore,
      queryManager: {
        getQueriesPatch: lastPatch =>
          this.#queryManager.getQueriesPatch(lastPatch),
        handleClosed: reason => this.#queryManager.handleClosed(reason),
        handleTransformErrors: errors =>
          this.#queryManager.handleTransformErrors(errors),
        markGotQueriesAuthoritative: () =>
          this.#queryManager.markGotQueriesAuthoritative(),
        clearGotQueriesAuthoritative: () =>
          this.#queryManager.clearGotQueriesAuthoritative(),
      },
      mutationTracker: this.#mutationTracker,
      visibilityWatcher: this.#visibilityWatcher,
      closeSignal: this.#closeAbortController.signal,
      onUpdateNeeded: reason => this.#onUpdateNeeded(reason),
      onClientStateNotFound: (kind, message) =>
        this.#onClientStateNotFound(kind, message),
      reloadScheduled,
      resetReloadBackoff: resetBackoff,
    });

    this.#connection = new ConnectionImpl(
      this.#zeroConnection.connectionManager,
      this.#lc,
      auth => this.#zeroConnection.setAuth(auth),
    );

    const onUpdateNeededCallback = (reason: UpdateNeededReason) => {
      if (onUpdateNeeded) {
        onUpdateNeeded(reason);
      } else {
        reloadWithReason(
          this.#lc,
          this.#reload,
          reason.type,
          updateNeededReloadReasonMessage(reason),
        );
      }
    };
    this.#onUpdateNeeded = onUpdateNeededCallback;
    this.#rep.onUpdateNeeded = reason => {
      onUpdateNeededCallback(convertOnUpdateNeededReason(reason));
    };

    this.#onClientStateNotFound = (kind: ErrorKind, message: string) => {
      if (onClientStateNotFound) {
        onClientStateNotFound();
      } else {
        reloadWithReason(this.#lc, this.#reload, kind, message);
      }
    };
    this.#rep.onClientStateNotFound = () => {
      this.#onClientStateNotFound(
        ErrorKind.ClientNotFound,
        ON_CLIENT_STATE_NOT_FOUND_REASON_CLIENT,
      );
    };
    this.#rep.onStorageFailure = onStorageFailure ?? null;

    const mutatorProxy = new MutatorProxy(
      this.#lc,
      this.#zeroConnection.connectionManager,
      this.#mutationTracker,
    );

    // Create a callable function that handles zero.mutate(mr) calls.
    // The CRUD table properties (e.g. zero.mutate.issues.insert(args)) are added by makeCRUDMutate.
    const {mutators} = options;

    // If mutators is a MutatorRegistry, we store the mutator in a Map so we can quickly check if it was registered.
    const registeredMutators: Set<AnyMutator> = new Set(
      isMutatorRegistry(mutators) ? iterateMutators(mutators) : undefined,
    );

    // oxlint-disable-next-line @typescript-eslint/no-explicit-any
    const callableMutate = (mr: MutateRequest<any, S, C, any>) => {
      if (!registeredMutators.has(mr.mutator)) {
        throw new Error(
          `Mutator "${mr.mutator.mutatorName}" is not registered. ` +
            `Mutators must be registered with the Zero constructor before use.`,
        );
      }
      const repMutator = rep.mutate[mr.mutator.mutatorName] as unknown as (
        args?: unknown,
      ) => MutatorResult;
      return mutatorProxy.wrapCustomMutator(
        mr.mutator.mutatorName,
        repMutator,
      )(mr.args);
    };

    const mutateBatch = makeCRUDMutateBatch<S>(schema, rep.mutate);

    if (schema.enableLegacyMutators) {
      addTableCRUDProperties(schema, callableMutate, rep.mutate);
    }

    // This is the legacy mutators. They are added to zero.mutate.<mutatorName>.
    if (mutators && !isMutatorRegistry(mutators)) {
      addCustomMutatorsProperties(
        mutators as CustomMutatorDefs,
        mutatorProxy,
        callableMutate as unknown as Record<string, unknown>,
        rep.mutate,
      );
    }

    // oxlint-disable-next-line @typescript-eslint/no-explicit-any
    this.mutate = callableMutate as any;
    this.mutateBatch = mutateBatch;

    this.#queryManager = new QueryManager(
      this.#lc,
      this.#mutationTracker,
      rep.clientID,
      schema.tables,
      msg => {
        let body = msg[1];
        if (this.#options.getTraceparent) {
          body = {
            ...msg[1],
            traceparent: this.#options.getTraceparent?.(),
          };
        }

        this.#zeroConnection.sendIfConnected([msg[0], body]);
      },
      clientStore,
      maxRecentQueries,
      options.queryChangeThrottleMs ?? DEFAULT_QUERY_CHANGE_THROTTLE_MS,
      slowMaterializeThreshold,
      error => {
        this.#zeroConnection.disconnect(lc, error);
      },
    );

    reportReloadReason(this.#lc);

    this.#zeroConnection.start();

    this.#expose();

    if (TESTING) {
      asTestZero(this)[exposedToTestingSymbol] = {
        puller: (req, reqID) => this.#zeroConnection.puller(req, reqID),
        pusher: (req, reqID) => this.#zeroConnection.pusher(req, reqID),
        setReload: (r: () => void) => {
          this.#reload = r;
        },
        logOptions: this.#logOptions,
        connectStart: () => this.#zeroConnection.connectStart,
        socketResolver: () => this.#zeroConnection.socketResolver,
        connectionManager: () => this.#zeroConnection.connectionManager,
        queryDelegate: () => this.#zeroContext,
        queryManager: () => this.#queryManager,
        enableRefresh: () => this.#zeroConnection.enableRefresh(),
      };
    }
  }

  #expose() {
    // Expose the Zero instance to the global scope.
    // oxlint-disable-next-line @typescript-eslint/no-explicit-any
    const g = globalThis as any;
    if (g.__zero === undefined) {
      g.__zero = this;
    } else if (g.__zero instanceof Zero) {
      const prev = g.__zero;
      g.__zero = {
        [prev.clientID]: prev,
        [this.clientID]: this,
      };
    } else {
      g.__zero[this.clientID] = this;
    }
  }

  #unexpose() {
    // oxlint-disable-next-line @typescript-eslint/no-explicit-any
    const g = globalThis as any;
    assert(g.__zero !== undefined, 'No global zero instance found');
    if (g.__zero instanceof Zero) {
      assert(
        g.__zero === this,
        'Global zero instance does not match this instance',
      );
      delete g.__zero;
    } else {
      delete g.__zero[this.clientID];
      if (Object.entries(g.__zero).length === 1) {
        g.__zero = Object.values(g.__zero)[0];
      }
    }
  }

  #createLogOptions(options: {
    consoleLogLevel: LogLevel;
    server: HTTPString | null;
    enableAnalytics: boolean;
    consoleLogSink?: LogSink | undefined;
  }): LogOptions {
    if (TESTING) {
      const testZero = asTestZero(this);
      if (testZero[createLogOptionsSymbol]) {
        return testZero[createLogOptionsSymbol](options);
      }
    }
    return createLogOptions(options);
  }

  /**
   * Preloads data for a query into the cache, without keeping it in memory.
   *
   * This function is useful when you want to populate the cache ahead of time,
   * for example after login, to avoid a flash of loading screen on the next page.
   *
   * Returns an object with three properties:
   * - `complete`: a Promise that resolves when the server has confirmed the
   *   data on this connection
   * - `cached`: a Promise that resolves as soon as the store holds a
   *   server-confirmed result, from this connection or a previous one
   * - `cleanup`: a function that can be called to cancel the preload
   *
   * @example
   * ```ts
   * const {complete, cleanup} = zero.preload(userQuery);
   * await complete;
   * // Now the data is cached and can be used immediately
   * ```
   */
  preload<
    TTable extends keyof S['tables'] & string,
    TInput extends ReadonlyJSONValue | undefined,
    TOutput extends ReadonlyJSONValue | undefined,
    TReturn,
  >(
    query: QueryOrQueryRequest<TTable, TInput, TOutput, S, TReturn, C>,
    options?: PreloadOptions,
  ) {
    return this.#zeroContext.preload(
      addContextToQuery(query, this.context),
      options,
    );
  }

  /**
   * Executes a query once and returns the results.
   *
   * By default, runs immediately with whatever data is available locally.
   * Use `{type: 'complete'}` to wait for fresh results from the server, or
   * `{type: 'cached'}` to accept a result the server confirmed on a previous
   * connection when the store holds one.
   *
   * @param query - The query to execute
   * @param runOptions - Options controlling query execution
   * @returns A Promise resolving to the query results
   *
   * @example
   * ```ts
   * // Run with local data only
   * const users = await zero.run(userQuery);
   *
   * // Wait for server sync
   * const freshUsers = await zero.run(userQuery, {type: 'complete'});
   * ```
   */
  run<
    TTable extends keyof S['tables'] & string,
    TInput extends ReadonlyJSONValue | undefined,
    TOutput extends ReadonlyJSONValue | undefined,
    TReturn,
  >(
    query: QueryOrQueryRequest<TTable, TInput, TOutput, S, TReturn, C>,
    runOptions?: RunOptions,
  ): Promise<HumanReadable<TReturn>> {
    return this.#zeroContext.run(
      addContextToQuery(query, this.context),
      runOptions,
    );
  }

  get context(): C {
    return this.#options.context as C;
  }

  /**
   * Creates a materialized view of a query that stays synchronized with the database.
   *
   * The materialized view automatically updates when the underlying data changes.
   * When done with the view, call `view.destroy()` to clean up subscriptions.
   *
   * Optionally accepts a factory function to create a custom view implementation.
   *
   * @param query - The query to materialize
   * @param factory - Optional factory function to create a custom view
   * @param options - Options controlling view behavior
   * @returns A TypedView that stays synchronized with the data
   *
   * @example
   * ```ts
   * // Create a standard view
   * const view = zero.materialize(userQuery);
   * console.log(view.data); // Current query results
   * view.destroy(); // Clean up when done
   *
   * // Create a custom view
   * const customView = zero.materialize(userQuery, (query) => new MyCustomView(query));
   * ```
   */
  materialize<
    TTable extends keyof S['tables'] & string,
    TInput extends ReadonlyJSONValue | undefined,
    TOutput extends ReadonlyJSONValue | undefined,
    TReturn,
  >(
    query: QueryOrQueryRequest<TTable, TInput, TOutput, S, TReturn, C>,
    options?: MaterializeOptions,
  ): TypedView<HumanReadable<TReturn>>;
  materialize<
    T,
    TTable extends keyof S['tables'] & string,
    TInput extends ReadonlyJSONValue | undefined,
    TOutput extends ReadonlyJSONValue | undefined,
    TReturn,
  >(
    query: QueryOrQueryRequest<TTable, TInput, TOutput, S, TReturn, C>,
    factory: ViewFactory<TTable, S, TReturn, T>,
    options?: MaterializeOptions,
  ): T;
  materialize<
    T,
    TTable extends keyof S['tables'] & string,
    TInput extends ReadonlyJSONValue | undefined,
    TOutput extends ReadonlyJSONValue | undefined,
    TReturn,
  >(
    query: QueryOrQueryRequest<TTable, TInput, TOutput, S, TReturn, C>,
    factoryOrOptions?: ViewFactory<TTable, S, TReturn, T> | MaterializeOptions,
    maybeOptions?: MaterializeOptions,
  ) {
    const q = addContextToQuery(query, this.context);

    let factory;
    let options;
    if (typeof factoryOrOptions === 'function') {
      factory = factoryOrOptions;
      options = maybeOptions;
    } else {
      options = factoryOrOptions;
    }
    return this.#zeroContext.materialize(q, factory, options);
  }

  /**
   * The server URL that this Zero instance is configured with.
   */
  get server(): HTTPString | null {
    return this.#server;
  }

  /**
   * The name of the IndexedDB database in which the data of this
   * instance of Zero is stored.
   */
  get idbName(): string {
    return this.#rep.idbName;
  }

  /**
   * The KV store backing this instance of Zero. Its `kind` is the storage
   * currently in use: `'idb'`, `'mem'`, `'op-sqlite'`, `'expo-sqlite'`, or
   * whatever a custom store reports. An IndexedDB store that fails to open
   * falls back to memory, so `kind` can change from `'idb'` to `'mem'` after
   * the first read or write.
   */
  get kvStore(): KVStore {
    return this.#rep.kvStore;
  }

  /**
   * The schema version of the data understood by this application.
   * See [[ZeroOptions.schemaVersion]].
   */
  get schemaVersion(): string {
    return this.#rep.schemaVersion;
  }

  /**
   * The schema passed into Zero when it was constructed.
   *
   * This can be paired with the inspector API to explore the client cache for
   * debugging or tooling. The inspector exposes the raw key/value map as well
   * as the per-table rows that back `zero.query[tableName].run()`.
   *
   * ```ts
   * const inspector = __zero.inspector;
   * const client = inspector.client;
   *
   * console.log('client map:', await client.map());
   *
   * for (const tableName of Object.keys(__zero.schema.tables)) {
   *   console.table(await client.rows(tableName));
   * }
   * ```
   */
  get schema(): S {
    return this.#options.schema;
  }

  /**
   * The client ID for this instance of Zero. Each instance
   * gets a unique client ID.
   */
  get clientID(): ClientID {
    return this.#rep.clientID;
  }

  get clientGroupID(): Promise<ClientGroupID> {
    return this.#rep.clientGroupID;
  }

  /**
   * Use to execute mutations. The primary flow is to call
   * `zero.mutate(mutationRequest)` with your registered custom mutators:
   *
   * ```ts
   * await zero.mutate(
   *   mutators.myMutator({id: '1', title: 'First issue'}),
   * );
   * ```
   *
   * When `schema.enableLegacyMutators` is true, legacy conveniences are added:
   * - Table-scoped CRUD helpers, e.g. `zero.mutate.issue.create` / `set` / `update` / `delete`
   * - Your custom mutators exposed directly on `zero.mutate`
   *
   * ```ts
   * await zero.mutate.issue.create({id: '1', title: 'First issue', priority: 'high'});
   * await zero.mutate.comment.create({id: '1', text: 'First comment', issueID: '1'});
   * await zero.mutate.myMutator({id: '1', title: 'First issue'});
   * ```
   *
   * The `update` methods support partials. Unspecified or `undefined` fields
   * are left unchanged:
   *
   * ```ts
   * // Priority left unchanged.
   * await zero.mutate.issue.update({id: '1', title: 'Updated title'});
   * ```
   */
  readonly mutate: ZeroMutate<S, MD, C>;

  /**
   * Provides a way to batch multiple CRUD mutations together:
   *
   * ```ts
   * await zero.mutateBatch(m => {
   *   await m.issue.create({id: '1', title: 'First issue'});
   *   await m.comment.create({id: '1', text: 'First comment', issueID: '1'});
   * });
   * ```
   *
   * Batch sends all mutations in a single transaction. If one fails, all are
   * rolled back together. Batch can also be more efficient than making many
   * individual mutations.
   *
   * `mutateBatch` is not allowed inside another `mutateBatch` call. Doing so
   * will throw an error.
   *
   * @deprecated Use `zero.mutate(mutationRequest)`
   */
  readonly mutateBatch: BatchMutator<S>;

  /**
   * The connection API for managing Zero's connection lifecycle.
   *
   * Use this to monitor connection state and manually control connections.
   *
   * @example
   * ```ts
   * // Subscribe to connection state changes
   * z.connection.state.subscribe(state => {
   *   console.log('Connection state:', state.name);
   * });
   *
   * // Manually resume connection from error state
   * await z.connection.connect();
   * ```
   */
  get connection(): Connection {
    return this.#connection;
  }

  /**
   * Whether this Zero instance has been closed.
   *
   * Once a Zero instance has been closed it no longer syncs, you can no
   * longer query or mutate data with it, and its query views stop updating.
   */
  get closed(): boolean {
    return this.#zeroConnection.connectionManager.is(ConnectionStatus.Closed);
  }

  /**
   * Closes this Zero instance.
   *
   * Once a Zero instance has been closed it no longer syncs, you can no
   * longer query or mutate data with it, and its query views stop updating.
   */
  async close(): Promise<void> {
    const lc = this.#lc.withContext('close');

    try {
      if (this.closed) {
        lc.debug?.('close() called on already closed instance');
        return;
      }

      lc.debug?.('Closing Zero instance. Stack:', new Error().stack);

      this.#zeroConnection.close(lc);
      lc.debug?.('Aborting closeAbortController due to close()');
      this.#closeAbortController.abort();
      this.#zeroConnection.stopMetrics();
      const ret = await this.#rep.close();
      this.#unexpose();
      return ret;
    } catch (e) {
      lc.error?.('Error closing Zero instance', e);
      throw e;
    } finally {
      this.#zeroConnection.connectionManager.closed();
    }
  }

  /**
   * A rough heuristic for whether the client is currently online and
   * authenticated.
   *
   * @deprecated Use `connection` instead, which provides more detailed connection state.
   */
  get online(): boolean {
    return this.#zeroConnection.online;
  }

  /**
   * Subscribe to online status changes.
   *
   * This is useful when you want to update state based on the online status.
   *
   * @param listener - The listener to subscribe to.
   * @returns A function to unsubscribe the listener.
   *
   * @deprecated Use `connection` instead, which provides more detailed connection state.
   */
  onOnline = (listener: (online: boolean) => void): (() => void) =>
    this.#zeroConnection.onOnline(listener);

  /**
   * `inspector` is an object that can be used to inspect the state of the
   * queries a Zero instance uses. It is intended for debugging purposes.
   */
  get inspector(): Inspector {
    // We use esbuild dropLabels to strip this code when we build the code for the bundle size dashboard.
    // https://esbuild.github.io/api/#ignore-annotations
    // /packages/zero/tool/build.ts

    // oxlint-disable-next-line no-unused-labels
    BUNDLE_SIZE: {
      return (this.#inspector ??= new Inspector(
        this.#rep,
        this.#queryManager,
        this.#zeroContext,
        () => this.#zeroConnection.getConnectedSocket(),
      ));
    }
  }

  async delete(): Promise<{deleted: string[]; errors: unknown[]}> {
    await this.close();
    const {dropped, errors} = await dropMatchingDatabases(
      database => database.replicacheName === this.#rep.name,
      {kvStore: this.#kvStore},
    );
    return {deleted: dropped, errors};
  }

  #addMetric: <K extends keyof MetricMap>(
    metric: K,
    value: number,
    ...args: MetricMap[K]
  ) => void = (metric, value, ...args) => {
    assert(isClientMetric(metric), `Invalid metric: ${metric}`);
    this.#queryManager.addMetric(
      metric as keyof ClientMetricMap,
      value,
      ...(args as ClientMetricMap[keyof ClientMetricMap]),
    );
  };
}

function assertValidRunOptions(_options?: RunOptions): void {}
