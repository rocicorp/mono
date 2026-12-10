import type {
  BaseDefaultContext,
  BaseDefaultSchema,
  DefaultContext,
  DefaultSchema,
  Falsy,
  HumanReadable,
  PullRow,
  QueryOrQueryRequest,
  QueryResultDetails,
  ReadonlyJSONValue,
  TTL,
} from './zero.ts';

// The parts of useQuery that the Solid 1 and Solid 2 bindings share. This
// module does not import solid-js, which resolves to a different major
// version in each binding: an accessor is `() => T` in both.

export type QueryResult<TReturn> = readonly [
  () => HumanReadable<TReturn>,
  () => QueryResultDetails & {},
];

/**
 * Result type for "maybe queries" - queries that may be falsy.
 * The data value can be undefined when the query is falsy/disabled.
 */
export type MaybeQueryResult<TReturn> = readonly [
  () => HumanReadable<TReturn> | undefined,
  () => QueryResultDetails & {},
];

export type UseQueryOptions = {
  ttl?: TTL | undefined;
};

/**
 * The signature of `useQuery`, which each binding implements with its own
 * reactive primitives.
 */
export interface UseQuery {
  // Query - returns QueryResult<TReturn>
  <
    TTable extends keyof TSchema['tables'] & string,
    TInput extends ReadonlyJSONValue | undefined,
    TOutput extends ReadonlyJSONValue | undefined,
    TSchema extends BaseDefaultSchema = DefaultSchema,
    TReturn = PullRow<TTable, TSchema>,
    TContext extends BaseDefaultContext = DefaultContext,
  >(
    querySignal: () => QueryOrQueryRequest<
      TTable,
      TInput,
      TOutput,
      TSchema,
      TReturn,
      TContext
    >,
    options?: UseQueryOptions | (() => UseQueryOptions),
  ): QueryResult<TReturn>;

  // Maybe query - the data is undefined while the query is falsy
  <
    TTable extends keyof TSchema['tables'] & string,
    TInput extends ReadonlyJSONValue | undefined,
    TOutput extends ReadonlyJSONValue | undefined,
    TSchema extends BaseDefaultSchema = DefaultSchema,
    TReturn = PullRow<TTable, TSchema>,
    TContext extends BaseDefaultContext = DefaultContext,
  >(
    querySignal: () =>
      | QueryOrQueryRequest<TTable, TInput, TOutput, TSchema, TReturn, TContext>
      | Falsy,
    options?: UseQueryOptions | (() => UseQueryOptions),
  ): MaybeQueryResult<TReturn>;
}

/** Reads options that were passed either as a value or as an accessor. */
export function normalizeOptions(
  options: UseQueryOptions | (() => UseQueryOptions) | undefined,
): UseQueryOptions | undefined {
  return typeof options === 'function' ? options() : options;
}
