import {createMemo, createSignal, onCleanup, type Accessor} from 'solid-js';
import type {ConnectionState} from '../../zero-solid/src/zero.ts';
import {useZero} from './use-zero.ts';

/**
 * Tracks the connection status of the current Zero instance.
 *
 * @returns The connection status of the Zero instance.
 * @see {@link ConnectionState} for more details on the connection state.
 */
export function useConnectionState(): Accessor<ConnectionState> {
  const zero = useZero();

  // The subscription only says that the state changed; the state itself is
  // read from the current instance. A notification from an instance that is
  // being replaced therefore cannot leave its state behind.
  //
  // `ownedWrite`, because the state can change while a computation runs:
  // ZeroProvider closes the instance it replaces from the cleanup of a memo.
  const [changes, setChanges] = createSignal(0, {ownedWrite: true});
  const state = createMemo(() => {
    const {state} = zero().connection;
    onCleanup(state.subscribe(() => setChanges(n => n + 1)));
    return state;
  });

  return createMemo(() => {
    changes();
    return state().current;
  });
}
