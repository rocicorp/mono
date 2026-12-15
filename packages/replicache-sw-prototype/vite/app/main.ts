// An app that installed the package and is built with Vite.
import {connect} from 'sw-pkg';
// A module the worker is to load, built as an entry of its own.
import storeURL from './my-store.ts?worker&url';

const kind = new URLSearchParams(location.search).get('store') ?? 'idb';
const rep = await connect({
  name: `vite-${kind}`,
  pullInterval: 300,
  pushURL: '/push',
  pullURL: '/pull',
  mutators: {
    async increment(tx, {key, delta}: {key: string; delta: number}) {
      const value = (((await tx.get(key)) as number | undefined) ?? 0) + delta;
      await tx.set(key, value);
      return value;
    },
  },
  ...(kind === 'worker'
    ? {
        // The app's own worker script. Written out in full, because that
        // is how Vite finds the script and builds it.
        createWorker: name =>
          new SharedWorker(new URL('./my-worker.ts', import.meta.url), {
            type: 'module',
            name,
          }),
      }
    : {}),
  kvStore:
    kind === 'worker'
      ? 'worker'
      : kind === 'url'
        ? new URL(storeURL, location.href)
        : kind === 'raw'
          ? new URL('./my-store.ts', import.meta.url)
          : 'idb',
});
Object.assign(window, {rep});
rep.subscribe(
  tx => tx.get('count'),
  count => (document.getElementById('count')!.textContent = String(count ?? 0)),
);
document.getElementById('inc')!.onclick = () =>
  rep.mutate.increment({key: 'count', delta: 1});
