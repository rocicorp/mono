import {
  createEffect,
  createMemo,
  createSignal,
  onCleanup,
  untrack,
  type Accessor,
} from 'solid-js';
import {
  addContextToQuery,
  asQueryInternals,
  DEFAULT_TTL_MS,
} from '../../zero-solid/src/bindings.ts';
import {
  normalizeOptions,
  type QueryResult,
  type UseQuery,
  type UseQueryOptions,
} from '../../zero-solid/src/query-result.ts';
import {
  createSolidViewFactory,
  UNKNOWN,
  type SolidView,
} from '../../zero-solid/src/solid-view.ts';
import {
  type BaseDefaultContext,
  type BaseDefaultSchema,
  type DefaultContext,
  type DefaultSchema,
  type Falsy,
  type HumanReadable,
  type PullRow,
  type QueryOrQueryRequest,
  type ReadonlyJSONValue,
} from '../../zero-solid/src/zero.ts';
import {useZero} from './use-zero.ts';
import {createViewState} from './view-store.ts';

// The data is typed as defined even for a falsy query: the overloads of
// UseQuery are what callers see, and they add the `undefined`.
export const useQuery: UseQuery = <
  TTable extends keyof TSchema['tables'] & string,
  TInput extends ReadonlyJSONValue | undefined,
  TOutput extends ReadonlyJSONValue | undefined,
  TSchema extends BaseDefaultSchema = DefaultSchema,
  TReturn = PullRow<TTable, TSchema>,
  TContext extends BaseDefaultContext = DefaultContext,
>(
  querySignal: Accessor<
    | QueryOrQueryRequest<TTable, TInput, TOutput, TSchema, TReturn, TContext>
    | Falsy
  >,
  options?: UseQueryOptions | Accessor<UseQueryOptions>,
): QueryResult<TReturn> => {
  const [refetchKey, setRefetchKey] = createSignal(0);

  const refetch = () => {
    setRefetchKey(k => k + 1);
  };

  const zero = useZero<TSchema, undefined, TContext>();

  // Handle possibly falsy queries
  const q = createMemo(() => {
    const query = querySignal();
    if (!query) return undefined;
    return addContextToQuery(query, zero().context);
  });

  const hash = createMemo(() => {
    const query = q();
    return query === undefined
      ? undefined
      : asQueryInternals(query).hash() + zero().clientID;
  });
  const ttl = createMemo(
    () => normalizeOptions(options)?.ttl ?? DEFAULT_TTL_MS,
  );

  let view: SolidView | undefined;

  // A derived store rather than a plain one written to from a memo: Solid 2
  // does not allow writing to reactive state while computing, and deferring
  // the materialization to an effect would make every query start out empty,
  // even when its rows are already available locally.
  const state = createViewState(store => {
    // Depend on hash instead of query to avoid recreating the view when the
    // query object changes but the hash is the same.
    const currentHash = hash();
    refetchKey();

    const query = currentHash === undefined ? undefined : untrack(q);

    // If query is falsy, don't create a view and reset state to undefined
    if (!query) {
      store.setRoot({'': undefined});
      store.updateDetails(() => UNKNOWN);
      return;
    }

    const v = zero().materialize(
      query,
      createSolidViewFactory(store, refetch),
      {
        // Untracked: a ttl change updates the live view through the effect
        // below, and depending on it here would tear the view down and build a
        // new one instead.
        ttl: untrack(ttl),
      },
    );
    view = v;

    onCleanup(() => {
      v.destroy();
      view = undefined;
    });
  });

  // Update TTL on existing view when it changes.
  createEffect(
    ttl,
    currentTTL => {
      view?.updateTTL(currentTTL);
    },
    {defer: true},
  );

  return [() => state[0][''] as HumanReadable<TReturn>, () => state[1]];
};
