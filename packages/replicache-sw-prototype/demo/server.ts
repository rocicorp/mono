import {readFile} from 'node:fs/promises';
import {createServer} from 'node:http';
import type {AddressInfo} from 'node:net';
import {fileURLToPath} from 'node:url';
import type {Socket} from '../src/zero-link.ts';
import {WebSocketServer} from 'ws';
import {Backend} from './backend.ts';
import {ZeroBackend} from './zero-backend.ts';

const types: Record<string, string> = {
  html: 'text/html',
  js: 'text/javascript',

};

/** Serves the demo page and a push/pull backend. `failing` simulates an outage. */
export async function start(port: number) {
  const backend = new Backend();
  // `from`: the Referer of each push and pull, which says who made it.
  const state = {failing: false, from: [] as string[]};

  const server = createServer(async (req, res) => {
    const {pathname} = new URL(req.url!, 'http://localhost');
    try {
      if (req.method === 'POST') {
        state.from.push(req.headers.referer ?? '');
        if (state.failing) {
          res.writeHead(503).end();
          return;
        }
        let text = '';
        for await (const chunk of req) {
          text += chunk;
        }
        const body = JSON.parse(text);
        const result =
          pathname === '/push' ? await backend.push(body) : backend.pull(body);
        res.writeHead(200, {'content-type': 'application/json'});
        res.end(JSON.stringify(result ?? {}));
        return;
      }
      const file = pathname === '/' ? '/index.html' : pathname;
      const content = await readFile(new URL(`.${file}`, import.meta.url));
      res.writeHead(200, {'content-type': types[file.split('.').pop()!]});
      res.end(content);
    } catch (e) {
      res.writeHead(500).end(String(e));
    }
  });

  // The mock Zero server, on the same port.
  const zero = new ZeroBackend();
  new WebSocketServer({server}).on('connection', (ws, req) => {
    const socket: Socket = {
      binaryType: 'arraybuffer',
      onmessage: null,
      onclose: null,
      onerror: null,
      send: data => ws.send(data),
      close: () => ws.close(),
    };
    // Before `connect`, which may close it at once.
    ws.on('message', data => socket.onmessage?.({data: String(data)}));
    ws.on('close', () => socket.onclose?.());
    zero.connect(new URL(req.url!, 'ws://localhost').href, socket);
  });

  await new Promise<void>(resolve => server.listen(port, resolve));
  const url = `http://localhost:${(server.address() as AddressInfo).port}/`;
  return {backend, zero, state, url, close: () => server.close()};
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const {url} = await start(Number(process.env.PORT ?? 8787));
  console.log(`Open ${url} in two or more tabs`);
}
