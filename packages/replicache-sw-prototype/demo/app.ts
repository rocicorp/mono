import {connect} from '../src/browser.ts';
import {httpPuller, httpPusher, type Entry} from '../src/mod.ts';
import {create} from './custom-store.ts';
import {mutators} from './mutators.ts';

const $ = (id: string) => document.getElementById(id)!;

// ?store=mem, ?store=tab or ?store=url picks another kind of store.
// ?net=tab makes the tabs talk to the server, as with a custom pusher.
const params = new URLSearchParams(location.search);
const kind = params.get('store') ?? 'idb';
const network =
  params.get('net') === 'tab'
    ? {pusher: httpPusher('/push'), puller: httpPuller('/pull')}
    : {pushURL: '/push', pullURL: '/pull'};
const rep = await connect({
  // Next to this script in demo/out, see the build script.
  workerURL: new URL('../src/worker.js', import.meta.url),
  name: `demo-${kind}${params.get("net") === "tab" ? "-net-tab" : ""}`,
  pullInterval: 2000,
  mutators,
  ...network,
  kvStore:
    kind === 'tab'
      ? {create}
      : kind === 'url'
        ? new URL('./custom-store.js', import.meta.url)
        : (kind as 'idb' | 'mem'),
});
Object.assign(window, {rep});

rep.subscribe(
  tx => tx.get('count'),
  count => ($('count').textContent = String(count ?? 0)),
);

rep.subscribe(
  tx => tx.scan({prefix: 'item/'}),
  (items: Entry[]) =>
    $('items').replaceChildren(
      ...items.map(([, text]) => {
        const li = document.createElement('li');
        li.textContent = String(text);
        return li;
      }),
    ),
);

$('inc').onclick = () => rep.mutate.increment({key: 'count', delta: 1});

$('add').onsubmit = e => {
  e.preventDefault();
  const input = $('text') as HTMLInputElement;
  const key = `item/${Date.now()}-${rep.clientID}`;
  void rep.mutate.put({key, value: input.value});
  input.value = '';
};

setInterval(() => {
  $('status').textContent =
    `client ${rep.clientID.slice(0, 8)}, ` +
    `${rep.pendingCount} not confirmed by the server, ` +
    `${rep.unackedCount} not yet stored by the worker`;
}, 200);
