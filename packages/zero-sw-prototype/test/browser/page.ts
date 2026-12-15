import {connect} from '../../src/browser.ts';
import {mutators, openIssues, schema, tableQuery, zql} from '../app.ts';

const params = new URLSearchParams(location.search);
const store = params.get('store') ?? 'idb';
const started = performance.now();
const zero = await connect({
  workerURL: new URL('../../src/worker.js', import.meta.url),
  name: `test-${store}`,
  server: `ws://${location.host}`,
  schema,
  mutators,
  kvStore:
    store === 'url'
      ? new URL('./custom-store.js', import.meta.url)
      : (store as 'idb' | 'mem'),
});

const counters = zero.materialize(tableQuery('counter'));
counters.addListener(rows => {
  const n = rows.find(row => row.id === 'c')?.n;
  document.getElementById('count')!.textContent = String(n ?? 0);
});
const issues = zero.materialize(openIssues());
// Everything there is, in memory only once a tab asks: for timing startup.
const big = params.has('big') ? zero.materialize(zql.list.limit(10)) : undefined;
await zero.ready;
const ready = performance.now() - started;

document.getElementById('inc')!.onclick = () => zero.mutate.bump({id: 'c'});
Object.assign(window, {zero, issues, big, ready, tableQuery});
