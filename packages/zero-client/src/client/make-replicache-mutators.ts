import type {LogContext} from '@rocicorp/logger';
import type {MutatorDefs} from '../../../replicache/src/types.ts';
import type {ReadonlyJSONValue} from '../../../shared/src/json.ts';
import {
  CRUD_MUTATION_NAME,
  type CRUDMutationArg,
} from '../../../zero-protocol/src/mutation.ts';
import type {Schema} from '../../../zero-types/src/schema.ts';
import {customMutatorKey} from '../../../zql/src/mutate/custom.ts';
import {
  isMutatorRegistry,
  type AnyMutatorRegistry,
} from '../../../zql/src/mutate/mutator-registry.ts';
import {isMutator, type Mutator} from '../../../zql/src/mutate/mutator.ts';
import {ClientErrorKind} from './client-error-kind.ts';
import type {MutationTransaction} from './client-store.ts';
import {makeCRUDMutator} from './crud.ts';
import type {CustomMutatorDefs, CustomMutatorImpl} from './custom.ts';
import {makeCustomMutator, TransactionImpl} from './custom.ts';
import {ClientError} from './error.ts';
import {toReplicacheMutator} from './replicache-client-store.ts';
import type {WriteTransaction} from './replicache-types.ts';

/**
 * The CRUD mutator as it is registered with Replicache.
 */
type ReplicacheCRUDMutator = (
  tx: WriteTransaction,
  crudArg: CRUDMutationArg,
) => Promise<void>;

export type WithCRUD<MD extends MutatorDefs> = MD & {
  [CRUD_MUTATION_NAME]: ReplicacheCRUDMutator;
};

// Every mutator registered with Replicache is made with `toReplicacheMutator`,
// which gives the mutator the Replicache write transaction as the
// `MutationTransaction` the code that runs mutators is written against.

export function extendReplicacheMutators<S extends Schema, C>(
  lc: LogContext,
  context: C,
  mutators: AnyMutatorRegistry | CustomMutatorDefs,
  schema: S,
  mutateObject: Record<string, unknown>,
): void {
  // Recursively process mutator definitions at arbitrary depth
  const processMutators = (mutators: object, path: string[]) => {
    for (const [key, mutator] of Object.entries(mutators)) {
      if (key === '~') {
        // Skip phantom type
        continue;
      }

      path.push(key);
      if (isMutator(mutator)) {
        const fullKey = customMutatorKey('.', path);
        mutateObject[fullKey] = toReplicacheMutator(
          schema,
          makeMutator(lc, mutator, schema, context),
        );
      } else if (typeof mutator === 'function') {
        const fullKey = customMutatorKey('|', path);
        mutateObject[fullKey] = toReplicacheMutator(
          schema,
          makeCustomMutator(
            lc,
            // oxlint-disable-next-line no-explicit-any
            mutator as CustomMutatorImpl<any>,
            schema,
            context,
          ),
        );
      } else if (mutator !== null && typeof mutator === 'object') {
        processMutators(mutator, path);
      }
      path.pop();
    }
  };

  processMutators(mutators, []);
}

function makeMutator<
  TArgs extends ReadonlyJSONValue | undefined,
  TSchema extends Schema,
  TContext,
  TWrappedTransaction,
>(
  lc: LogContext,
  mutator: Mutator<TArgs, TSchema, TContext, TWrappedTransaction>,
  schema: TSchema,
  context: TContext,
): (
  mutationTx: MutationTransaction,
  args: ReadonlyJSONValue,
) => Promise<ReadonlyJSONValue | void> {
  return async (
    mutationTx: MutationTransaction,
    args: ReadonlyJSONValue,
  ): Promise<ReadonlyJSONValue | void> => {
    const tx = new TransactionImpl(lc, mutationTx, schema);
    // fn does input validation internally
    return await mutator.fn({
      args: args as TArgs,
      ctx: context,
      tx: tx,
    });
  };
}

/**
 * Creates Replicache mutators from mutator definitions.
 *
 * This function processes mutator definitions at arbitrary depth, supporting both
 * new-style mutator definitions and legacy custom mutator implementations. It creates
 * a mutator object with the CRUD mutator and any provided custom mutators, with keys
 * generated based on their path in the mutator definition hierarchy.
 *
 * @template S - The schema type that defines the structure of the data
 * @template C - The type of the context object passed to mutators
 *
 * @param schema - The schema instance used for validation and type checking
 * @param mutators - The mutator definitions to process, can be nested objects or custom mutator definitions
 * @param context - The context to be passed to mutators
 * @param lc - The log context used for logging operations
 *
 * @returns A mutator definitions object containing the CRUD mutator and any custom mutators
 *
 * @remarks
 * - New-style mutator definitions use '.' as a separator in their keys
 * - Legacy custom mutator implementations use '|' as a separator in their keys
 * - The CRUD mutator can be disabled by setting `enableLegacyMutators: false` in the schema
 */
export function makeReplicacheMutators<const S extends Schema, C>(
  schema: S,
  mutators: AnyMutatorRegistry | CustomMutatorDefs | undefined,
  context: C,
  lc: LogContext,
): WithCRUD<MutatorDefs> {
  const {enableLegacyMutators = false} = schema;

  const replicacheMutators = {
    [CRUD_MUTATION_NAME]: enableLegacyMutators
      ? toReplicacheMutator(schema, makeCRUDMutator(schema))
      : // TODO(arv): This code is unreachable since the public API prevents
        // calling CRUD mutators when enableLegacyMutators is false. Remove this.
        () =>
          Promise.reject(
            new ClientError({
              kind: ClientErrorKind.Internal,
              message: 'Zero CRUD mutators are not enabled.',
            }),
          ),
  };

  if (mutators) {
    if (isMutatorRegistry(mutators)) {
      extendFromMutatorRegistry(
        lc,
        context,
        mutators,
        schema,
        replicacheMutators,
      );
    } else {
      extendReplicacheMutators(
        lc,
        context,
        mutators as CustomMutatorDefs,
        schema,
        replicacheMutators,
      );
    }
  }

  return replicacheMutators;
}

/**
 * Extends replicache mutators from a MutatorRegistry.
 * Walks the registry tree and wraps each Mutator.fn for Replicache.
 */
function extendFromMutatorRegistry<S extends Schema, C>(
  lc: LogContext,
  context: C,
  registry: AnyMutatorRegistry,
  schema: S,
  mutateObject: Record<string, unknown>,
): void {
  const walk = (node: unknown) => {
    if (typeof node !== 'object' || node === null) {
      return;
    }
    for (const value of Object.values(node)) {
      if (isMutator<S>(value)) {
        // Mutator.fn already handles validation internally
        mutateObject[value.mutatorName] = toReplicacheMutator(
          schema,
          (
            mutationTx: MutationTransaction,
            args: ReadonlyJSONValue,
          ): Promise<ReadonlyJSONValue | void> => {
            const tx = new TransactionImpl(lc, mutationTx, schema);
            return value.fn({args, ctx: context, tx});
          },
        );
      } else if (typeof value === 'object' && value !== null) {
        // Nested namespace
        walk(value);
      }
    }
  };
  walk(registry);
}
