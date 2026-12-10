import {emptyArray} from '../../shared/src/sentinels.ts';
import {ChangeIndex} from '../../zql/src/ivm/change-index.ts';
import {ChangeType} from '../../zql/src/ivm/change-type.ts';
import {
  applyChange,
  emptyViewValue,
  skipYields,
  type ViewChange,
} from './bindings.ts';
import {
  type AnyViewFactory,
  type Change,
  type Entry,
  type ErroredQuery,
  type Format,
  type Input,
  type Node,
  type Output,
  type Query,
  type QueryErrorDetails,
  type QueryResultDetails,
  type Schema,
  type Stream,
  type TTL,
} from './zero.ts';

export type State = [Entry, QueryResultDetails];

/**
 * The reactive store a {@link SolidView} publishes to. Solid 1 and Solid 2
 * have incompatible store APIs, so each binding supplies its own
 * implementation and the view itself stays free of `solid-js` imports.
 */
export interface ViewStore {
  /**
   * Replaces the rows. They are matched to the ones already in the store by
   * their id (`idSymbol`), so unchanged rows keep their identity.
   */
  setRoot(root: Entry): void;

  /** Mutates the rows in place. */
  updateRoot(update: (root: Entry) => void): void;

  /** Replaces the result details with what `update` returns. */
  updateDetails(update: (prev: QueryResultDetails) => QueryResultDetails): void;
}

const COMPLETE: QueryResultDetails = Object.freeze({type: 'complete'});
export const UNKNOWN: QueryResultDetails = Object.freeze({type: 'unknown'});
const CACHED: QueryResultDetails = Object.freeze({type: 'cached'});

/**
 * What a destroyed view publishes to. A query that completes or fails after
 * its view was destroyed must not write to the store, which by then may hold
 * the result of the view that replaced it.
 */
const CLOSED: ViewStore = {
  setRoot() {},
  updateRoot() {},
  updateDetails() {},
};

/**
 * SolidView bridges Zero's incremental view updates with Solid's reactive
 * store.
 *
 * The challenge: Zero pushes individual row changes (add/remove/edit) as they
 * arrive, but updating Solid's store on each push is expensive. We batch
 * changes until transaction commit, then apply them all at once.
 *
 * Two code paths optimize for different scenarios:
 *
 *   1. BULK INSERT (builderRoot path): When building from empty, we skip
 *      Solid's reactive tracking entirely and build a plain JS object. This is
 *      5x faster for large initial loads. The store diffs the final result
 *      into Solid.
 *
 *   2. INCREMENTAL UPDATE (#pendingChanges path): For existing views, we queue
 *      changes and apply them in-place to the store's draft, which handles
 *      diffing and reactivity.
 *
 *
 *   push(change)
 *       │
 *       ▼
 *   ┌─────────────────────────────────┐
 *   │ builderRoot defined?            │
 *   │ (building from empty)           │
 *   └─────────────────────────────────┘
 *       │yes                │no
 *       ▼                   ▼
 *   Build plain JS      Queue in
 *   object (fast)       #pendingChanges
 *       │                   │
 *       └───────┬───────────┘
 *               ▼
 *         onTransactionCommit()
 *               │
 *       ┌───────┴──────────┐
 *       │                  │
 *   builderRoot      store.updateRoot(draft =>
 *   → store.setRoot()  applyChange(draft, ..., mutate: true))
 */
export class SolidView implements Output {
  readonly #input: Input;
  readonly #format: Format;
  readonly #onDestroy: () => void;
  readonly #retry: () => void;

  #store: ViewStore;

  // Optimization: if the store is currently empty we build up
  // the view on a plain old JS object stored at #builderRoot, and return
  // that for the new state on transaction commit.  This avoids building up
  // large views from scratch via solid produce.  The proxy object used by
  // solid produce is slow and in this case we don't care about solid tracking
  // the fine grained changes (everything has changed, it's all new).  For a
  // test case with a view with 3000 rows, each row having 2 children, this
  // optimization reduced #applyChanges time from 743ms to 133ms.
  #builderRoot: Entry | undefined;
  #pendingChanges: ViewChange[] = [];
  // A result type transition requested while row changes are waiting for the
  // next commit. It is applied with them, so a cached claim never reaches the
  // store before the rows it is about.
  #pendingResultType:
    | ((prev: QueryResultDetails) => QueryResultDetails)
    | undefined;
  #held = false;
  readonly #updateTTL: (ttl: TTL) => void;

  constructor(
    input: Input,
    onTransactionCommit: (cb: () => void) => void,
    format: Format,
    onDestroy: () => void,
    queryComplete: true | ErroredQuery | Promise<true>,
    updateTTL: (ttl: TTL) => void,
    store: ViewStore,
    retry: () => void,
  ) {
    this.#input = input;
    onTransactionCommit(this.#onTransactionCommit);
    this.#format = format;
    this.#onDestroy = onDestroy;
    this.#updateTTL = updateTTL;
    this.#retry = retry;

    input.setOutput(this);

    const initialRoot = this.#createEmptyRoot();
    this.#applyChangesToRoot(
      skipYields(input.fetch({})),
      node => ({type: 'add', node}),
      initialRoot,
    );

    this.#store = store;
    const details =
      queryComplete === true
        ? COMPLETE
        : 'error' in queryComplete
          ? this.#makeError(queryComplete)
          : UNKNOWN;
    store.setRoot(initialRoot);
    store.updateDetails(() => details);

    if (isEmptyRoot(initialRoot)) {
      this.#builderRoot = this.#createEmptyRoot();
    }

    if (queryComplete !== true && !('error' in queryComplete)) {
      void queryComplete
        .then(() => {
          this.#store.updateDetails(() => COMPLETE);
        })
        .catch((error: ErroredQuery) => {
          // Through the pending path: a deferred attach that fails is
          // published with the commit of its batch, not during it.
          this.#transitionResultType(() => this.#makeError(error));
        });
    }
  }

  #makeError(error: ErroredQuery): QueryErrorDetails {
    const message = error.message ?? 'An unknown error occurred';
    return {
      type: 'error',
      retry: this.#retry,
      refetch: this.#retry,
      error: {
        type: error.error,
        message,
        ...(error.details ? {details: error.details} : {}),
      },
    };
  }

  destroy(): void {
    this.#store = CLOSED;
    this.#onDestroy();
  }

  /**
   * The store holds the server-confirmed result of this query from a
   * previous connection. Never downgrades 'complete'/'error'; freshness stays
   * a promise only the connection can keep, so nothing that waits on
   * 'complete' resolves here.
   */
  markCached(): void {
    this.#transitionResultType(prev =>
      prev.type === 'unknown' ? CACHED : prev,
    );
  }

  /** The got key was deleted (eviction) before this connection confirmed it. */
  unmarkCached(): void {
    this.#transitionResultType(prev =>
      prev.type === 'cached' ? UNKNOWN : prev,
    );
  }

  /**
   * Called before a deferred pipeline hydrates this view over several tasks
   * (see `ViewFactory`). Rows already only reach the store at commit; this
   * makes result type transitions wait for that commit too, including when
   * the hydration produced no rows.
   */
  holdData(): void {
    this.#held = true;
  }

  #transitionResultType(
    transition: (prev: QueryResultDetails) => QueryResultDetails,
  ): void {
    if (this.#held || this.#hasUncommittedChanges()) {
      // The last requested transition wins; each is a no-op unless the state
      // it expects is current, so the net effect at commit is correct.
      this.#pendingResultType = transition;
    } else {
      this.#store.updateDetails(transition);
    }
  }

  #hasUncommittedChanges(): boolean {
    return (
      (this.#builderRoot !== undefined && !isEmptyRoot(this.#builderRoot)) ||
      this.#pendingChanges.length > 0
    );
  }

  #onTransactionCommit = () => {
    this.#held = false;
    const builderRoot = this.#builderRoot;
    if (builderRoot) {
      if (!isEmptyRoot(builderRoot)) {
        this.#store.setRoot(builderRoot);
        this.#builderRoot = undefined;
      }
    } else {
      try {
        this.#applyChanges(this.#pendingChanges, c => c);
      } finally {
        this.#pendingChanges = [];
      }
    }
    const pendingResultType = this.#pendingResultType;
    if (pendingResultType) {
      this.#pendingResultType = undefined;
      this.#store.updateDetails(pendingResultType);
    }
  };

  push(change: Change) {
    // Delay updating the solid store state until the transaction commit
    // (because each update of the solid store is quite expensive).  If
    // this.#builderRoot is defined apply the changes to it (we are building
    // from an empty root), otherwise queue the changes to be applied
    // to the store at the end of the transaction but read the relationships
    // now as they are only valid to read when the push is received.
    if (this.#builderRoot) {
      this.#applyChangeToRoot(
        materializeRelationships(change),
        this.#builderRoot,
      );
    } else {
      this.#pendingChanges.push(materializeRelationships(change));
    }
    return emptyArray;
  }

  #applyChanges<T>(changes: Iterable<T>, mapper: (v: T) => ViewChange): void {
    this.#store.updateRoot(root => {
      this.#applyChangesToRoot<T>(changes, mapper, root);
      if (isEmptyRoot(root)) {
        this.#builderRoot = this.#createEmptyRoot();
      }
    });
  }

  #applyChangesToRoot<T>(
    changes: Iterable<T>,
    mapper: (v: T) => ViewChange,
    root: Entry,
  ) {
    for (const change of changes) {
      this.#applyChangeToRoot(mapper(change), root);
    }
  }

  #applyChangeToRoot(change: ViewChange, root: Entry) {
    applyChange(
      root,
      change,
      this.#input.getSchema(),
      '',
      this.#format,
      true /* withIDs */,
      true /* mutate */,
    );
  }

  #createEmptyRoot(): Entry {
    return {
      '': emptyViewValue(this.#format),
    };
  }

  updateTTL(ttl: TTL): void {
    this.#updateTTL(ttl);
  }
}

function materializeRelationships(change: Change): ViewChange {
  switch (change[ChangeIndex.TYPE]) {
    case ChangeType.ADD:
      return {
        type: 'add',
        node: materializeNodeRelationships(change[ChangeIndex.NODE]),
      };
    case ChangeType.REMOVE:
      return {
        type: 'remove',
        node: materializeNodeRelationships(change[ChangeIndex.NODE]),
      };
    case ChangeType.CHILD:
      return {
        type: 'child',
        node: {row: change[ChangeIndex.NODE].row},
        child: {
          relationshipName: change[ChangeIndex.CHILD_DATA].relationshipName,
          change: materializeRelationships(
            change[ChangeIndex.CHILD_DATA].change,
          ),
        },
      };
    case ChangeType.EDIT:
      return {
        type: 'edit',
        node: {row: change[ChangeIndex.NODE].row},
        oldNode: {row: change[ChangeIndex.OLD_NODE].row},
      };
  }
}

function materializeNodeRelationships(node: Node): Node {
  const relationships: Record<string, () => Stream<Node>> = {};
  for (const relationship in node.relationships) {
    const materialized: Node[] = [];
    for (const n of skipYields(node.relationships[relationship]())) {
      materialized.push(materializeNodeRelationships(n));
    }
    relationships[relationship] = () => materialized;
  }
  return {
    row: node.row,
    relationships,
  };
}

function isEmptyRoot(entry: Entry) {
  const data = entry[''];
  return data === undefined || (Array.isArray(data) && data.length === 0);
}

export function createSolidViewFactory(store: ViewStore, retry?: () => void) {
  function solidViewFactory<
    TTable extends keyof TSchema['tables'] & string,
    TSchema extends Schema,
    TReturn,
  >(
    _query: Query<TTable, TSchema, TReturn>,
    input: Input,
    format: Format,
    onDestroy: () => void,
    onTransactionCommit: (cb: () => void) => void,
    queryComplete: true | ErroredQuery | Promise<true>,
    updateTTL: (ttl: TTL) => void,
  ) {
    return new SolidView(
      input,
      onTransactionCommit,
      format,
      onDestroy,
      queryComplete,
      updateTTL,
      store,
      retry || (() => {}),
    );
  }

  solidViewFactory satisfies AnyViewFactory;

  return solidViewFactory;
}
