import {
  createEffect,
  createMemo,
  createSignal,
  on,
  onCleanup,
  untrack,
  type Accessor,
} from 'solid-js';
import {createStore} from 'solid-js/store';
import {
  addContextToQuery,
  asQueryInternals,
  DEFAULT_TTL_MS,
} from './bindings.ts';
import {
  normalizeOptions,
  type QueryResult,
  type UseQuery,
  type UseQueryOptions,
} from './query-result.ts';
import {createSolidViewFactory, UNKNOWN, type State} from './solid-view.ts';
import {useZero} from './use-zero.ts';
import {createViewStore} from './view-store.ts';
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
  type TTL,
} from './zero.ts';

// Deprecated in 0.22
/**
 * @deprecated Use {@link UseQueryOptions} instead.
 */
export type CreateQueryOptions = {
  ttl?: TTL | undefined;
};

// Deprecated in 0.22
/**
 * @deprecated Use {@link useQuery} instead.
 */
export function createQuery<
  TTable extends keyof TSchema['tables'] & string,
  TInput extends ReadonlyJSONValue | undefined,
  TOutput extends ReadonlyJSONValue | undefined,
  TSchema extends BaseDefaultSchema = DefaultSchema,
  TReturn = PullRow<TTable, TSchema>,
  TContext extends BaseDefaultContext = DefaultContext,
>(
  querySignal: Accessor<
    QueryOrQueryRequest<TTable, TInput, TOutput, TSchema, TReturn, TContext>
  >,
  options?: CreateQueryOptions | Accessor<CreateQueryOptions>,
): QueryResult<TReturn> {
  return useQuery(querySignal, options);
}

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
  const [state, setState] = createStore<State>([
    {
      '': undefined,
    },
    UNKNOWN,
  ]);
  const initialRefetchKey = 0;
  const [refetchKey, setRefetchKey] = createSignal(initialRefetchKey);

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

  const qi = createMemo(() => {
    const query = q();
    if (!query) return undefined;
    return asQueryInternals(query);
  });

  // Undefined rather than the string `undefined` + the client id: this feeds
  // the guard below, and concatenating a missing hash produced a string that
  // was never equal to undefined, leaving that guard unreachable.
  const hash = createMemo(() => {
    const internals = qi();
    return internals === undefined
      ? undefined
      : internals.hash() + zero().clientID;
  });
  const ttl = createMemo(
    () => normalizeOptions(options)?.ttl ?? DEFAULT_TTL_MS,
  );

  const view = createMemo(() => {
    // Depend on hash instead of query to avoid recreating the view when the
    // query object changes but the hash is the same.
    const currentHash = hash();
    refetchKey();

    // If query is falsy, don't create a view and reset state to undefined
    if (currentHash === undefined) {
      setState([{'': undefined}, UNKNOWN]);
      return undefined;
    }

    const untrackedQuery = untrack(q);
    if (!untrackedQuery) {
      setState([{'': undefined}, UNKNOWN]);
      return undefined;
    }

    const v = zero().materialize(
      untrackedQuery,
      createSolidViewFactory(createViewStore(setState), refetch),
      {
        // Untracked: a ttl change updates the live view through the effect
        // below, and depending on it here would tear the view down and build
        // a new one instead. Read at materialize time rather than once at
        // setup, so a view built later -- because the query changed -- gets
        // the ttl in effect by then rather than the one this hook started
        // with.
        ttl: untrack(ttl),
      },
    );

    onCleanup(() => v.destroy());

    return v;
  });

  // Update TTL on existing view when it changes.
  createEffect(
    on(
      ttl,
      currentTTL => {
        view()?.updateTTL(currentTTL);
      },
      {defer: true},
    ),
  );

  return [() => state[0][''] as HumanReadable<TReturn>, () => state[1]];
};
