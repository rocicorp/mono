import {readFile} from 'node:fs/promises';
import {createServer} from 'node:http';
import type {AddressInfo} from 'node:net';
import {WebSocketServer} from 'ws';
import type {Socket} from '../../src/zero-link.ts';
import {mutators, rowsOf, schema} from '../app.ts';
import {MockZero} from '../mock-zero.ts';

const types: Record<string, string> = {
  html: 'text/html',
  js: 'text/javascript',
};

/** Serves the test page and, on the same port, the mock Zero server. */
export async function start() {
  const server = createServer(async (req, res) => {
    const {pathname} = new URL(req.url!, 'http://localhost');
    try {
      const file = pathname === '/' ? '/index.html' : pathname;
      const content = await readFile(new URL(`.${file}`, import.meta.url));
      res.writeHead(200, {'content-type': types[file.split('.').pop()!]});
      res.end(content);
    } catch (e) {
      res.writeHead(404).end(String(e));
    }
  });

  const zero = new MockZero(schema, mutators, rowsOf);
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
    zero.connect(
      new URL(req.url!, 'ws://localhost').href,
      req.headers['sec-websocket-protocol']!,
      socket,
    );
  });

  await new Promise<void>(resolve => server.listen(0, resolve));
  const url = `http://localhost:${(server.address() as AddressInfo).port}/`;
  return {zero, url, close: () => server.close()};
}
