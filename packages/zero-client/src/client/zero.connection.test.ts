import {afterEach, beforeEach, expect, test, vi} from 'vitest';
import {decodeSecProtocols} from '../../../zero-protocol/src/connect.ts';
import {ErrorKind} from '../../../zero-protocol/src/error-kind.ts';
import {ErrorOrigin} from '../../../zero-protocol/src/error-origin.ts';
import {ProtocolError} from '../../../zero-protocol/src/error.ts';
import {ClientErrorKind} from './client-error-kind.ts';
import {ConnectionStatus} from './connection-status.ts';
import {ClientError} from './error.ts';
import {MockSocket, zeroForTest} from './test-utils.ts';

beforeEach(() => {
  vi.stubGlobal('WebSocket', MockSocket as unknown as typeof WebSocket);
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

test('reconnect replaces a connected socket without changing the client or auth', async () => {
  const z = zeroForTest({auth: 'initial-token'});
  await z.triggerConnected();
  const first = await z.socket;
  const clientID = z.clientID;

  await z.connection.connect();
  expect(await z.socket).toBe(first);

  await Promise.all([z.connection.reconnect(), z.connection.reconnect()]);
  expect(first.closed).toBe(true);
  expect(z.connection.state.current.name).toBe(ConnectionStatus.Connecting);
  const replacement = await z.socket;
  expect(replacement).not.toBe(first);
  expect(decodeSecProtocols(replacement.protocol).authToken).toBe(
    'initial-token',
  );
  await z.triggerConnected();
  expect(z.clientID).toBe(clientID);
  expect(await z.socket).toBe(replacement);
});

test('reconnect from a connected listener starts a fresh cookie handshake immediately', async () => {
  vi.useFakeTimers();
  const z = zeroForTest({auth: undefined});
  const first = await z.socket;
  const unsubscribe = z.connection.state.subscribe(state => {
    if (state.name === ConnectionStatus.Connected) {
      unsubscribe();
      void z.connection.reconnect();
    }
  });

  await z.triggerConnected();
  await vi.advanceTimersByTimeAsync(0);
  expect(first.closed).toBe(true);
  expect(z.connectingStart()).toBe(Date.now());
  expect(await z.socket).not.toBe(first);
  await z.triggerConnected();
});

test('closing during the connected notification cancels a requested reconnect', async () => {
  const z = zeroForTest();
  let reconnect: Promise<void> | undefined;
  z.connection.state.subscribe(state => {
    if (state.name === ConnectionStatus.Connected) {
      reconnect = z.connection.reconnect();
      void z.close();
    }
  });

  await z.triggerMessage(['connected', {wsid: 'first'}]);
  await z.waitForConnectionStatus(ConnectionStatus.Closed);
  await expect(reconnect).resolves.toBeUndefined();
});

test('reconnect only replaces an active connection', async () => {
  const z = zeroForTest();
  const first = await z.socket;
  await z.connection.reconnect();
  expect(await z.socket).toBe(first);
  await z.triggerConnected();

  await z.triggerError({
    kind: ErrorKind.Unauthorized,
    message: 'auth error',
    origin: ErrorOrigin.ZeroCache,
  });
  await z.waitForConnectionStatus(ConnectionStatus.NeedsAuth);
  await z.connection.reconnect();
  expect(z.connection.state.current.name).toBe(ConnectionStatus.NeedsAuth);
  await z.close();
  await z.connection.reconnect();
  expect(z.connection.state.current.name).toBe(ConnectionStatus.Closed);
});

test('run-loop error->connect race', async () => {
  const z = zeroForTest({auth: 'initial-token'});

  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);

  // Trigger a non-auth error
  await z.triggerError({
    kind: ErrorKind.Internal,
    message: 'internal error',
    origin: ErrorOrigin.ZeroCache,
  });
  await z.waitForConnectionStatus(ConnectionStatus.Error);

  // Reconnect without providing auth opts - should keep existing auth
  await z.connection.connect();
  const currentSocket = await z.socket;
  expect(decodeSecProtocols(currentSocket.protocol).authToken).toBe(
    'initial-token',
  );
  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);
});

test('run-loop error->connect race using state.subscribe', async () => {
  const z = zeroForTest({auth: 'initial-token'});

  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);

  let connectPromise: Promise<void> | undefined = undefined;
  z.connection.state.subscribe(state => {
    if (state.name === ConnectionStatus.Error) {
      connectPromise = z.connection.connect();
    }
  });

  // Trigger a non-auth error
  await z.triggerError({
    kind: ErrorKind.Internal,
    message: 'internal error',
    origin: ErrorOrigin.ZeroCache,
  });
  await z.waitForConnectionStatus(ConnectionStatus.Error);

  // Reconnect without providing auth opts - should keep existing auth
  await vi.waitFor(() => expect(connectPromise).toBeDefined());
  await connectPromise;
  const currentSocket = await z.socket;
  expect(decodeSecProtocols(currentSocket.protocol).authToken).toBe(
    'initial-token',
  );
  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);
});

test('run-loop needs-auth->connect race', async () => {
  const z = zeroForTest({auth: 'initial-token'});

  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);

  // Trigger auth error
  await z.triggerError({
    kind: ErrorKind.Unauthorized,
    message: 'auth error',
    origin: ErrorOrigin.ZeroCache,
  });
  await z.waitForConnectionStatus(ConnectionStatus.NeedsAuth);

  await z.connection.connect({auth: 'next-token'});
  const currentSocket = await z.socket;
  expect(decodeSecProtocols(currentSocket.protocol).authToken).toBe(
    'next-token',
  );
  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);
});

test('run-loop needs-auth->connect race using state.subscribe', async () => {
  const z = zeroForTest({auth: 'initial-token'});

  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);

  let connectPromise: Promise<void> | undefined = undefined;
  z.connection.state.subscribe(state => {
    if (state.name === ConnectionStatus.NeedsAuth) {
      connectPromise = z.connection.connect({auth: 'next-token'});
    }
  });

  // Trigger auth error
  await z.triggerError({
    kind: ErrorKind.Unauthorized,
    message: 'auth error',
    origin: ErrorOrigin.ZeroCache,
  });
  await z.waitForConnectionStatus(ConnectionStatus.NeedsAuth);

  await vi.waitFor(() => expect(connectPromise).toBeDefined());
  await connectPromise;
  const currentSocket = await z.socket;
  expect(decodeSecProtocols(currentSocket.protocol).authToken).toBe(
    'next-token',
  );
  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);
});

test('close after needs-auth does not restart connecting', async () => {
  const z = zeroForTest({auth: 'initial-token'});

  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);

  // close event races needs auth w/o closing the socket
  z.connectionManager.needsAuth(
    new ProtocolError({
      kind: ErrorKind.AuthInvalidated,
      message: 'auth invalidated',
      origin: ErrorOrigin.ZeroCache,
    }),
  );
  await z.waitForConnectionStatus(ConnectionStatus.NeedsAuth);

  await z.triggerClose();

  expect(z.connectionStatus).toBe(ConnectionStatus.NeedsAuth);
});

test('close after error does not restart connecting', async () => {
  const z = zeroForTest({auth: 'initial-token'});

  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);

  // close event races error w/o closing the socket
  z.connectionManager.error(
    new ClientError({
      kind: ClientErrorKind.Internal,
      message: 'internal error',
    }),
  );
  await z.waitForConnectionStatus(ConnectionStatus.Error);
  await z.triggerClose();
  expect(z.connectionStatus).toBe(ConnectionStatus.Error);
});

test('connect without auth then auth before needs-auth', async () => {
  const z = zeroForTest({auth: undefined});

  await z.connection.connect();
  const initialSocket = await z.socket;
  expect(decodeSecProtocols(initialSocket.protocol).authToken).toBe(undefined);

  await z.connection.connect({auth: 'next-token'});

  // Trigger auth error
  await z.triggerError({
    kind: ErrorKind.Unauthorized,
    message: 'auth error',
    origin: ErrorOrigin.ZeroCache,
  });

  await z.connection.connect({auth: 'next-token'});
  const currentSocket = await z.socket;
  expect(decodeSecProtocols(currentSocket.protocol).authToken).toBe(
    'next-token',
  );
  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);
});

test('connect({auth}) while connecting keeps current socket', async () => {
  const z = zeroForTest({auth: undefined});

  const initialSocket = await z.socket;
  expect(z.connectionStatus).toBe(ConnectionStatus.Connecting);
  expect(decodeSecProtocols(initialSocket.protocol).authToken).toBe(undefined);

  await z.connection.connect({auth: 'next-token'});

  const currentSocket = await z.socket;
  expect(currentSocket).toBe(initialSocket);
  expect(decodeSecProtocols(currentSocket.protocol).authToken).toBe(undefined);

  await z.triggerConnected();
  await z.waitForConnectionStatus(ConnectionStatus.Connected);
});
