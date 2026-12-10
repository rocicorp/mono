import {batch, createEffect, createRoot} from 'solid-js';
import {createStore} from 'solid-js/store';
import {benchSolidView} from './solid-view-bench.ts';
import {UNKNOWN, type State} from './solid-view.ts';
import {createViewStore} from './view-store.ts';

benchSolidView('Solid 1', {
  createState() {
    const [state, setState] = createStore<State>([{'': undefined}, UNKNOWN]);
    return {state, store: createViewStore(setState), dispose() {}};
  },
  // What ZeroProvider passes to Zero as batchViewUpdates.
  publish: batch,
  observe(read) {
    createRoot(() => createEffect(read));
  },
});
