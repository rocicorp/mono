import type {IncomingMessage} from 'node:http';
import {Server} from 'node:http';
import type {Socket} from 'node:net';
import {getSystemErrorName} from 'node:util';
import type {LogContext} from '@rocicorp/logger';
import {WebSocketServer, type ServerOptions, type WebSocket} from 'ws';
import {assert} from '../../../shared/src/asserts.ts';
import {serializableSubset, type IncomingMessageSubset} from './http.ts';
import type {MESSAGE_TYPES} from './processes.ts';
import {type Receiver, type Sender, type Worker} from './processes.ts';
import {closeWithError, PROTOCOL_ERROR} from './ws.ts';

export type HandoffSpec<P> = {
  payload: P;
  sender: Sender;
};

/**
 * The WebSocketHandoff is a function that either returns the payload and
 * receiver, or invokes the specified `callback` with the payload and
 * receiver. It must not do both.
 *
 * Similarly, an error can be handled by throwing synchronously from the
 * function, or invoking the `onerror` callback.
 *
 * Alternatively, `accept` completes the upgrade in this process (with
 * optional additional response `headers`) instead of handing it off.
 */
export type WebSocketHandoff<P> = (
  message: IncomingMessageSubset,
  callback: (h: HandoffSpec<P>) => void,
  onerror: (reason: unknown) => void,
  accept: (onConnection: (ws: WebSocket) => void, headers?: string[]) => void,
) => HandoffSpec<P> | void;

export type WebSocketReceiver<P> = (
  ws: WebSocket,
  payload: P,
  msg: IncomingMessageSubset,
) => void;

export type WebSocketHandoffHandler = (
  message: IncomingMessageSubset,
  socket: Socket,
  head: ArrayBuffer,
) => void;

type SocketHandle = {
  reading: boolean;
  readStart(): number;
  readStop(): number;
};

function socketHandle(socket: Socket): SocketHandle | null | undefined {
  return (socket as Socket & {_handle?: SocketHandle | null | undefined})
    ._handle;
}

/**
 * When a socket is sent to another process, Node keeps the handle open in the
 * sending process until the receiver acknowledges it. If the handle is still
 * reading, anything the client sends in the meantime is read by the sending
 * process and dropped. Stopping the read leaves those bytes in the kernel's
 * socket buffer for the receiving process.
 *
 * This mirrors what `net.Socket.prototype.pause()` does to the handle so
 * that {@link startReading} (or the socket itself) can start it again. Like
 * `pause()`, it destroys the socket if the read can't be stopped. The socket is
 * still handed off then, and the receiver sees it as closed during the handoff.
 */
function stopReading(socket: Socket) {
  const handle = socketHandle(socket);
  if (handle) {
    handle.reading = false;
    const err = handle.readStop();
    if (err) {
      socket.destroy(new Error(`read ${getSystemErrorName(err)}`));
    }
  }
}

/**
 * Undoes {@link stopReading} for a socket that stays in this process, which is
 * the case when the handoff fails or the sender is an in-process channel
 * (`SINGLE_PROCESS` mode), in which case the socket is upgraded here or by the
 * receiver.
 * A socket received from another process has a fresh handle that is already
 * reading. Returns false, having destroyed the socket, if it can't be read.
 */
function startReading(socket: Socket): boolean {
  const handle = socketHandle(socket);
  if (handle && !handle.reading) {
    handle.reading = true;
    // Like Node's own tryReadStart(): an errno means the socket can't be read
    // (e.g. it closed in the meantime), so destroy it.
    const err = handle.readStart();
    if (err) {
      socket.destroy(new Error(`read ${getSystemErrorName(err)}`));
      return false;
    }
  }
  return true;
}

/**
 * Ensures that a WebSocket always has an `error` listener, whether or not its
 * owner adds one. It only logs, because ws closes the connection itself.
 */
function logWebSocketErrors(lc: LogContext, ws: WebSocket) {
  ws.on('error', error => lc.debug?.('websocket error', error));
}

/**
 * Installs websocket handoff logic from either an http.Server
 * receiving requests, or a parent Worker process
 * that is handing off requests to this process.
 */
function createWebSocketHandoffHandler<P>(
  lc: LogContext,
  handoff: WebSocketHandoff<P>,
  serverOptions?: ServerOptions,
): WebSocketHandoffHandler {
  const wss = new WebSocketServer(
    serverOptions ?? {
      noServer: true,
    },
  );
  const extraHeaders = new WeakMap<IncomingMessage, string[]>();
  wss.on('headers', (headers, req) => {
    headers.push(...(extraHeaders.get(req) ?? []));
  });
  return (
    message: IncomingMessageSubset,
    socket: Socket,
    head: ArrayBuffer,
  ) => {
    // The http.Server removes its own listeners from an upgraded socket.
    socket.on('error', error => {
      lc.warn?.('socket error during websocket handoff', error);
      socket.destroy();
    });

    let sent = false;

    function send({payload, sender}: HandoffSpec<P>) {
      assert(!sent, 'Handoff callback already invoked');
      sent = true;

      const data = [
        'handoff',
        {
          message: serializableSubset(message),
          head,
          payload,
        },
      ] satisfies Handoff<P>;

      // "This event is guaranteed to be passed an instance of the <net.Socket> class"
      // https://nodejs.org/api/http.html#event-upgrade
      stopReading(socket);
      try {
        sender.send(data, socket);
      } catch (e) {
        startReading(socket);
        throw e;
      }
    }

    function onError(error: unknown) {
      // Returning an error on the HTTP handshake looks like a hanging connection
      // (at least from Chrome) and doesn't report any meaningful error in the browser.
      // Instead, finish the upgrade to a websocket and then close it with an error.
      if (!startReading(socket)) {
        lc.warn?.('websocket closed before it could be rejected', error);
        return;
      }
      wss.handleUpgrade(
        message as IncomingMessage,
        socket,
        Buffer.from(head),
        ws => {
          logWebSocketErrors(lc, ws);
          closeWithError(lc, ws, error, PROTOCOL_ERROR);
        },
      );
    }

    function accept(onConnection: (ws: WebSocket) => void, headers?: string[]) {
      if (headers?.length) {
        extraHeaders.set(message as IncomingMessage, headers);
      }
      if (!startReading(socket)) {
        lc.warn?.('websocket closed before it could be accepted');
        return;
      }
      wss.handleUpgrade(
        message as IncomingMessage,
        socket,
        Buffer.from(head),
        ws => {
          logWebSocketErrors(lc, ws);
          onConnection(ws);
        },
      );
    }

    try {
      const spec = handoff(message, send, onError, accept);
      if (spec) {
        send(spec);
      }
    } catch (error) {
      onError(error);
    }
  };
}

/**
 * Installs websocket handoff logic from either an http.Server
 * receiving requests, or a parent Worker process
 * that is handing off requests to this process.
 */
export function installWebSocketHandoff<P>(
  lc: LogContext,
  handoff: WebSocketHandoff<P>,
  source: Server | Worker,
  serverOptions?: ServerOptions,
) {
  const handle = createWebSocketHandoffHandler(lc, handoff, serverOptions);

  if (source instanceof Server) {
    // handoff messages from an HTTP server
    source.on('upgrade', handle);
  } else {
    // handoff messages from this worker's parent.
    source.onMessageType<Handoff<P>>('handoff', (msg, socket) => {
      const {message, head} = msg;
      // As in installWebSocketReceiver(), the socket is missing if the
      // connection closed while it was being sent.
      if (!socket) {
        lc.warn?.('websocket closed during handoff');
        return;
      }
      handle(message, socket as Socket, head);
    });
  }
}

export function installWebSocketReceiver<P>(
  lc: LogContext,
  server: WebSocketServer,
  receive: WebSocketReceiver<P>,
  receiver: Receiver,
  onAbort?: ((payload: P) => void) | undefined,
  onReceived?: ((payload: P) => void) | undefined,
) {
  receiver.onMessageType<Handoff<P>>('handoff', (msg, socket) => {
    const {message, head, payload} = msg;
    onReceived?.(payload);
    // Per https://nodejs.org/api/child_process.html#subprocesssendmessage-sendhandle-options-callback
    //
    // > Any 'message' handlers in the subprocess should verify that socket
    // > exists, as the connection may have been closed during the time it
    // > takes to send the connection to the child.
    // In SINGLE_PROCESS mode such a socket arrives destroyed, not undefined.
    if (!socket || (socket as Socket).destroyed) {
      lc.warn?.('websocket closed during handoff');
      onAbort?.(payload);
      return;
    }
    try {
      if (!startReading(socket as Socket)) {
        lc.warn?.('websocket closed during handoff');
        onAbort?.(payload);
        return;
      }
      server.handleUpgrade(
        message as IncomingMessage,
        socket as Socket,
        Buffer.from(head),
        ws => {
          logWebSocketErrors(lc, ws);
          // Guard against WebSocket being closed during handoff.
          // This can happen due to network issues or client disconnection
          // between the time the socket was sent and when handleUpgrade completes.
          if (ws.readyState === ws.CLOSED || ws.readyState === ws.CLOSING) {
            lc.warn?.('websocket closed during upgrade, skipping receive');
            onAbort?.(payload);
            return;
          }
          // resolve() because a void callback may return any value.
          Promise.resolve(receive(ws, payload, message)).catch(e =>
            closeWithError(lc, ws, e),
          );
        },
      );
    } catch (e) {
      lc.warn?.('error during websocket handleUpgrade', e);
      (socket as Socket)?.destroy?.();
      onAbort?.(payload);
    }
  });
}

export type Handoff<P> = [
  typeof MESSAGE_TYPES.handoff,
  {
    message: IncomingMessageSubset;
    head: ArrayBuffer;
    payload: P;
  },
];
