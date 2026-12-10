import {
  createContext,
  createEffect,
  createMemo,
  createSignal,
  omit,
  onCleanup,
  untrack,
  useContext,
  type Accessor,
  type Element,
} from 'solid-js';
import {
  Zero,
  type BaseDefaultContext,
  type BaseDefaultSchema,
  type CustomMutatorDefs,
  type DefaultContext,
  type DefaultSchema,
  type ZeroOptions,
} from '../../zero-solid/src/zero.ts';

// A null default rather than none, so that useZero can say what is missing
// instead of Solid's generic missing-provider error.
const ZeroContext = createContext<// oxlint-disable-next-line no-explicit-any
Accessor<Zero<any, any, any>> | null>(null);

export function useZero<
  S extends BaseDefaultSchema = DefaultSchema,
  MD extends CustomMutatorDefs | undefined = undefined,
  Context extends BaseDefaultContext = DefaultContext,
>(): () => Zero<S, MD, Context> {
  const zero = useContext(ZeroContext);

  if (zero === null) {
    throw new Error('useZero must be used within a ZeroProvider');
  }
  return zero;
}

export function ZeroProvider<
  S extends BaseDefaultSchema = DefaultSchema,
  MD extends CustomMutatorDefs | undefined = undefined,
  Context extends BaseDefaultContext = DefaultContext,
>(
  props: {
    children: Element;
    /**
     * Called after ZeroProvider constructs a new Zero instance.
     *
     * This runs only when the provider creates Zero from options, and is not
     * called when an existing instance is passed with `zero`.
     */
    init?: (zero: Zero<S, MD, Context>) => void;
  } & (
    | {
        zero: Zero<S, MD, Context>;
      }
    | ZeroOptions<S, MD, Context>
  ),
) {
  const [rotationGeneration, setRotationGeneration] = createSignal(0);

  const auth = createMemo(() => ('auth' in props ? props.auth : undefined));
  const hasAuth = createMemo(() => typeof auth() === 'string');

  const zero = createMemo(() => {
    rotationGeneration();

    if ('zero' in props) {
      return props.zero;
    }

    hasAuth();

    // The type `omit` returns adds `undefined` to the optional properties,
    // which `ZeroOptions` does not accept once an app registers its
    // `DefaultTypes`.
    const options = omit(props, 'children', 'auth', 'init') as ZeroOptions<
      S,
      MD,
      Context
    >;

    const authValue = untrack(auth);
    let rotationRequested = false;

    const scheduleRotation = () => {
      if (rotationRequested) {
        return;
      }
      rotationRequested = true;
      setRotationGeneration(gen => gen + 1);
    };

    // No `batchViewUpdates`: Solid 2 batches writes on its own, until the
    // next microtask.
    const createdZero = new Zero({
      ...options,
      ...(authValue !== undefined ? {auth: authValue} : {}),
      onClientStateNotFound: () => {
        if (rotationRequested) {
          return;
        }

        if (options.onClientStateNotFound) {
          try {
            options.onClientStateNotFound();
            return;
          } catch {
            // rotate since zero client is now closed
          }
        }

        scheduleRotation();
      },
    });
    props.init?.(createdZero);
    onCleanup(() => createdZero.close());
    return createdZero;
  });

  // A new token for the same instance: reconnect with it. Any other change
  // of `auth` (logging in or out) has already replaced the instance above.
  createEffect(
    () => ({zero: zero(), auth: auth(), owned: !('zero' in props)}),
    (current, prev) => {
      if (
        current.owned &&
        prev?.zero === current.zero &&
        typeof prev.auth === 'string' &&
        typeof current.auth === 'string' &&
        prev.auth !== current.auth
      ) {
        void current.zero.connection.connect({auth: current.auth});
      }
    },
  );

  return ZeroContext({
    value: zero,
    get children() {
      return props.children;
    },
  });
}
