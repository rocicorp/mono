import {produce, reconcile, type SetStoreFunction} from 'solid-js/store';
import {idSymbol} from './bindings.ts';
import type {State, ViewStore} from './solid-view.ts';

const reconcileOptions = {
  // solidjs's types want a string, but a symbol works
  key: idSymbol as unknown as string,
};

/** Adapts a Solid 1 store setter to the store a `SolidView` publishes to. */
export function createViewStore(setState: SetStoreFunction<State>): ViewStore {
  return {
    setRoot: root => setState(0, reconcile(root, reconcileOptions)),
    // Through the path of what it changes. Given a function for the
    // whole state, Solid walks every row in the store to unwrap the result,
    // whatever the function changed: about 5 ms for 3000 rows, which this
    // would otherwise cost on every transaction.
    updateRoot: update => setState(0, produce(update)),
    // Except here, where it happens once or twice in the life of a view. The
    // path setter merges the new details into the old ones, which would keep
    // the fields of an error around and cannot write to the frozen constants.
    updateDetails: update => setState(prev => [prev[0], update(prev[1])]),
  };
}
