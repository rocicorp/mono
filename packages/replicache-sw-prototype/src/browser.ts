import {Rep, type Mutators} from './client.ts';
import type {Puller, Pusher} from './protocol.ts';
import type {WorkerConfig} from './worker.ts';

/** Everything a tab does to join: start or find the worker, and hold a lock. */
export async function connect<M extends Mutators>(
  workerURL: string | URL,
  config: WorkerConfig,
  mutators: M,
  network: {pusher: Pusher; puller: Puller},
): Promise<Rep<M>> {
  const worker = new SharedWorker(workerURL, {
    type: 'module',
    name: JSON.stringify(config),
  });
  // A MessagePort has no close event. The tab holds this lock for as long as
  // it lives, and the worker learns of its death by being granted the lock.
  const lockName = `rep-tab:${crypto.randomUUID()}`;
  await new Promise<void>(held => {
    void navigator.locks.request(lockName, () => {
      held();
      return new Promise(() => {});
    });
  });
  const rep = new Rep({port: worker.port, mutators, lockName, ...network});
  // The hub has the tab the user last looked at talk to the server: a tab in
  // the background is throttled and may be frozen.
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') {
      rep.active();
    }
  });
  return rep;
}
