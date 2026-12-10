import {createEffect, createRoot, flush} from 'solid-js';
import {benchSolidView} from '../../zero-solid/src/solid-view-bench.ts';
import type {ViewStore} from '../../zero-solid/src/solid-view.ts';
import {createViewState} from './view-store.ts';

benchSolidView('Solid 2', {
  createState() {
    let store: ViewStore | undefined;
    const {state, dispose} = createRoot(dispose => ({
      state: createViewState(s => {
        store = s;
      }),
      dispose,
    }));
    if (!store) {
      throw new Error('The derivation did not run');
    }
    return {state, store, dispose};
  },
  // Solid 2 publishes writes at the next microtask. Flushing here measures
  // that work instead of leaving it out.
  publish(write) {
    write();
    flush();
  },
  observe(read) {
    createRoot(() => createEffect(read, () => {}));
  },
});
