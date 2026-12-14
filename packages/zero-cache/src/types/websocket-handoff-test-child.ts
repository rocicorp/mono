// A process that receives WebSocket handoffs, forked by
// websocket-handoff.test.ts. It sends each message a client sends back to its
// parent, and a ['busy', ms] message blocks it, which delays its acknowledgement
// of a socket sent right after.
import {WebSocketServer} from 'ws';
import {createSilentLogContext} from '../../../shared/src/logging-test-utils.ts';
import {must} from '../../../shared/src/must.ts';
import {parentWorker} from './processes.ts';
import {installWebSocketReceiver} from './websocket-handoff.ts';

const parent = must(parentWorker);

parent.on('message', (msg: unknown) => {
  if (Array.isArray(msg) && msg[0] === 'busy') {
    const until = Date.now() + (msg[1] as number);
    while (Date.now() < until) {
      // Block the event loop.
    }
  }
});

installWebSocketReceiver(
  createSilentLogContext(),
  new WebSocketServer({noServer: true}),
  ws => ws.on('message', data => process.send?.(String(data))),
  parent,
);

process.send?.('ready');
