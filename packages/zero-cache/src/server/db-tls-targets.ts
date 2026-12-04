import {
  runsChangeStreamer,
  type NormalizedZeroConfig,
} from '../config/normalize.ts';
import type {DbTarget} from '../db/tls/check.ts';

/**
 * The databases that this process tree connects to, for the startup TLS
 * check.
 */
export function dbTlsTargets(
  config: NormalizedZeroConfig,
  numSyncers: number,
): DbTarget[] {
  const runChangeStreamer = runsChangeStreamer(config);
  const targets: DbTarget[] = [];
  if (
    config.upstream.type === 'pg' &&
    (runChangeStreamer || (numSyncers > 0 && config.enableCrudMutations))
  ) {
    targets.push({role: 'upstream', url: config.upstream.db});
  }
  if (numSyncers > 0) {
    targets.push({role: 'cvr', url: config.cvr.db});
  }
  if (
    // The change-streamer keeps its change log in the change database,
    // except in high-availability mode, which keeps it in SQLite.
    (runChangeStreamer && !config.upstream.pgHighAvailabilityReplication) ||
    // View-syncers without a change-streamer URI find the change-streamer
    // through the change database.
    (numSyncers > 0 && !runChangeStreamer && !config.changeStreamer.uri)
  ) {
    targets.push({role: 'change', url: config.change.db});
  }
  return targets;
}
