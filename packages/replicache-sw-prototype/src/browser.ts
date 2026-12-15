import {Rep, type Mutators} from './client.ts';
import type {WorkerConfig} from './worker.ts';

/** Everything a tab does to join: start or find the worker, and hold a lock. */
export async function connect<M extends Mutators>(
  workerURL: string | URL,
  config: WorkerConfig,
  mutators: M,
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
  return new Rep({port: worker.port, mutators, lockName});
}
