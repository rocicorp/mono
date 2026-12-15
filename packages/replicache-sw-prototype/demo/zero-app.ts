import {connect} from '../src/browser.ts';
import {tableQuery, zeroMutators} from './zero-mutators.ts';

const rep = await connect({
  workerURL: new URL('../src/worker.js', import.meta.url),
  name: 'demo-zero',
  mutators: zeroMutators,
  zero: `ws://${location.host}`,
});
rep.desire(tableQuery('counter'));
Object.assign(window, {rep});

rep.subscribe(
  tx => tx.get('e/counter/c'),
  row => {
    const n = (row as {n: number} | undefined)?.n ?? 0;
    document.getElementById('count')!.textContent = String(n);
  },
);
document.getElementById('inc')!.onclick = () =>
  rep.mutate.bump({table: 'counter', id: 'c'});
