import {mkdtemp, rm, writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {LogContext} from '@rocicorp/logger';
import {afterEach, beforeEach, expect, test} from 'vitest';
import type {LogConfig} from '../../../../shared/src/logging.ts';
import {Database} from '../../../../zqlite/src/db.ts';
import {getPragmaConfig} from '../../workers/replicator.ts';
import {initReplica} from '../change-source/common/replica-schema.ts';
import {AutoResetSignal} from '../change-streamer/schema/tables.ts';
import {initReplicationState} from './schema/replication-state.ts';
import {ThreadWriteWorkerClient} from './write-worker-client.ts';

const lc = new LogContext();
const logConfig: LogConfig = {level: 'error', format: 'text'};
let dir: string;
let file: string;
let worker: ThreadWriteWorkerClient;

beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), 'zero-replica-setup-'));
  file = join(dir, 'replica.db');
  worker = new ThreadWriteWorkerClient();
});

afterEach(async () => {
  try {
    await worker.stop();
  } finally {
    await rm(dir, {recursive: true, force: true});
  }
});

test('prepares a restored replica without blocking the caller', async () => {
  await initReplica(lc, 'test-replica', file, (_lc, db) => {
    initReplicationState(db, [], '01');
    return Promise.resolve();
  });

  using lock = new Database(lc, file);
  lock.exec('BEGIN EXCLUSIVE');
  // Replica setup needs the database. Only the caller can release this lock,
  // so setup cannot finish if it blocks the caller's event loop.
  const unlock = setTimeout(() => lock.exec('ROLLBACK'), 100);
  try {
    await expect(
      worker.setupReplica('serving', {file}, logConfig, 'serving-replicator'),
    ).resolves.toMatchObject({file, walMode: 'wal2'});
    expect(lock.inTransaction).toBe(false);
  } finally {
    clearTimeout(unlock);
    if (lock.inTransaction) {
      lock.exec('ROLLBACK');
    }
  }

  await worker.init(file, 'serving', getPragmaConfig(), logConfig);
  expect(await worker.getSubscriptionState()).toMatchObject({
    replicaVersion: '01',
    watermark: '01',
    backfills: [],
  });
});

test('preserves intentional auto-reset errors from replica setup', async () => {
  await writeFile(file, 'not a SQLite database');

  await expect(
    worker.setupReplica('serving', {file}, logConfig, 'serving-replicator'),
  ).rejects.toThrow(AutoResetSignal);
});
