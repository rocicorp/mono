// The app's own worker script: the package's worker, with the app's store.
import {runWorker} from 'sw-pkg/run-worker';
import {create} from './my-store.ts';

runWorker({createStore: create});
