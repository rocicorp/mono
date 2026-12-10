import {createStore, reconcile, runWithOwner, type Store} from 'solid-js';
import {idSymbol} from '../../zero-solid/src/bindings.ts';
import {
  UNKNOWN,
  type State,
  type ViewStore,
} from '../../zero-solid/src/solid-view.ts';

const rowID = (row: {[idSymbol]?: string | undefined}) => row[idSymbol];

/**
 * Creates the derived store that holds the result of a query. `derive` runs
 * as its derivation and gets the store a `SolidView` publishes to. That store
 * can be written to both while `derive` runs and afterwards, until `derive`
 * runs again, by which time the view has to be destroyed.
 */
export function createViewState(
  derive: (store: ViewStore) => void,
): Store<State> {
  const [state, setState] = createStore<State>(
    draft => {
      // A view publishes its initial rows while the derivation runs, when
      // only the draft can be written to. What it publishes later, when
      // transactions commit, goes through the setter.
      //
      // Not through the draft, although Solid keeps it writable after the
      // derivation returns: as of solid-js 2.0.5, when the value written was
      // itself read from the draft, such a write is compared with what the
      // slot held at the last flush instead of what it holds now. Moving rows
      // within an array does that, and loses rows.
      //
      // Without an owner, because a mutation made in a component body or in a
      // computation commits right there, where the development build of Solid
      // rejects writes. This one comes from outside the reactive graph, like
      // a write made by an event handler.
      let deriving = true;
      const write = (update: (draft: State) => void) =>
        deriving ? update(draft) : runWithOwner(null, () => setState(update));
      try {
        derive({
          setRoot: root =>
            write(draft => {
              reconcile(root, rowID)(draft[0]);
            }),
          updateRoot: update => write(draft => update(draft[0])),
          updateDetails: update =>
            write(draft => {
              draft[1] = update(draft[1]);
            }),
        });
      } finally {
        deriving = false;
      }
    },
    [{'': undefined}, UNKNOWN],
  );
  return state;
}
