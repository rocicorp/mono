// Found by running zbugs on these bindings: logging out threw
// REACTIVE_WRITE_IN_OWNED_SCOPE from `useConnectionState`, and Zero reported
// "Error closing Zero instance".
//
// ZeroProvider closes the instance it created from the cleanup of its memo,
// which runs while the memo is being recomputed. Closing changes the
// connection state and notifies its subscribers before returning, while the
// subscription of `useConnectionState` is still there.
import {createSignal, flush, type Element} from 'solid-js';
import {beforeEach, expect, test, vi} from 'vitest';
import {
  Zero as ZeroConstructor,
  type ConnectionState,
  type Schema,
} from '../../zero-solid/src/zero.ts';
import {renderHook} from './test/render-hook.tsx';
import {useConnectionState} from './use-connection-state.ts';
import {ZeroProvider} from './use-zero.ts';

vi.mock('../../zero-solid/src/zero.ts', () => ({
  Zero: vi.fn(),
}));

const ZeroMock = vi.mocked(ZeroConstructor);

beforeEach(() => {
  ZeroMock.mockReset();
});

/**
 * As much of Zero as the provider and `useConnectionState` use. Like the real
 * one, closing it notifies the subscribers of the connection state before it
 * returns.
 */
function createFakeZero(clientID: string) {
  const listeners = new Set<(state: ConnectionState) => void>();
  let current: ConnectionState = {name: 'connected'};
  const close = vi.fn(() => {
    current = {name: 'closed', reason: 'closed'} as ConnectionState;
    for (const listener of listeners) {
      listener(current);
    }
  });
  return {
    clientID,
    close,
    connection: {
      connect: vi.fn(),
      state: {
        get current() {
          return current;
        },
        subscribe(listener: (state: ConnectionState) => void) {
          listeners.add(listener);
          return () => listeners.delete(listener);
        },
      },
    },
  };
}

test('replacing the instance while useConnectionState is subscribed', () => {
  const first = createFakeZero('first');
  const second = createFakeZero('second');
  ZeroMock.mockImplementationOnce(function () {
    return first as never;
  }).mockImplementationOnce(function () {
    return second as never;
  });

  const [auth, setAuth] = createSignal<string | undefined>('token');
  const {result: connectionState, cleanup} = renderHook(useConnectionState, {
    wrapper: (props: {children: Element}) => (
      <ZeroProvider schema={{} as Schema} cacheURL={null} auth={auth()}>
        {props.children}
      </ZeroProvider>
    ),
  });
  expect(connectionState().name).toBe('connected');

  // Logging out: the provider replaces the instance.
  setAuth(undefined);
  flush();

  expect(first.close).toHaveBeenCalledTimes(1);
  expect(first.close.mock.results[0]).toEqual({
    type: 'return',
    value: undefined,
  });
  expect(ZeroMock).toHaveBeenCalledTimes(2);
  expect(connectionState().name).toBe('connected');
  cleanup();
});
