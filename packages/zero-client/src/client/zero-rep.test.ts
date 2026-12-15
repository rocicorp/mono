import {LogContext} from '@rocicorp/logger';
import {describe, expect, test, vi} from 'vitest';
import type {InternalDiff} from '../../../replicache/src/btree/node.ts';
import {newWriteLocal} from '../../../replicache/src/db/write.ts';
import * as FormatVersion from '../../../replicache/src/format-version-enum.ts';
import type {FrozenJSONValue} from '../../../replicache/src/frozen-json.ts';
import type {Hash} from '../../../replicache/src/hash.ts';
import {SYNC_HEAD_NAME} from '../../../replicache/src/sync/sync-head-name.ts';
import {createSilentLogContext} from '../../../shared/src/logging-test-utils.ts';
import {must} from '../../../shared/src/must.ts';
import type {Row} from '../../../zero-protocol/src/data.ts';
import type {MemorySource} from '../../../zql/src/ivm/memory-source.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeEdit,
  makeSourceChangeRemove,
} from '../../../zql/src/ivm/source.ts';
import {schema} from '../../../zql/src/query/test/test-schemas.ts';
import {
  ZeroContext,
  type AddCustomQuery,
  type AddQuery,
  type FlushQueryChanges,
  type UpdateCustomQuery,
  type UpdateQuery,
} from './context.ts';
import {IVMSourceBranch} from './ivm-branch.ts';
import type {MutationTracker} from './mutation-tracker.ts';
import {createDb} from './test/create-db.ts';
import {
  fromReplicacheAuthToken,
  toReplicacheAuthToken,
  ZeroRep,
} from './zero-rep.ts';

describe('toReplicacheAuthToken', () => {
  test('returns provided auth token when defined', () => {
    expect(toReplicacheAuthToken('my-token')).toBe('my-token');
  });

  test('returns empty string when auth token missing', () => {
    expect(toReplicacheAuthToken(undefined)).toBe('');
    expect(toReplicacheAuthToken(null)).toBe('');
    expect(toReplicacheAuthToken('')).toBe('');
  });
});

describe('fromReplicacheAuthToken', () => {
  test('returns undefined for falsey string tokens', () => {
    expect(fromReplicacheAuthToken('')).toBeUndefined();
    expect(fromReplicacheAuthToken(null as unknown as string)).toBeUndefined();
    expect(
      fromReplicacheAuthToken(undefined as unknown as string),
    ).toBeUndefined();
  });

  test('returns auth token when provided', () => {
    expect(fromReplicacheAuthToken('my-token')).toBe('my-token');
  });

  test('round-trips values produced by toReplicacheAuthToken', () => {
    expect(fromReplicacheAuthToken(toReplicacheAuthToken('my-token'))).toBe(
      'my-token',
    );
    expect(
      fromReplicacheAuthToken(toReplicacheAuthToken(undefined)),
    ).toBeUndefined();
  });
});

describe('ZeroRep feeds the IVM sources', () => {
  let timestamp = 42;

  function setup(customMutatorsEnabled: boolean) {
    const branch = new IVMSourceBranch(schema.tables);
    let batches = 0;
    const context = new ZeroContext(
      new LogContext('info'),
      branch,
      null as unknown as AddQuery,
      null as unknown as AddCustomQuery,
      null as unknown as UpdateQuery,
      null as unknown as UpdateCustomQuery,
      null as unknown as FlushQueryChanges,
      applyViewUpdates => {
        batches++;
        applyViewUpdates();
      },
      () => {},
      () => {},
    );
    const rep = new ZeroRep(
      context,
      branch,
      customMutatorsEnabled,
      null as unknown as MutationTracker,
    );
    return {branch, context, rep, batches: () => batches};
  }

  /** What `source` is pushed from now on, in order. */
  function recordPushes(
    name: string,
    source: MemorySource,
    log: unknown[],
  ): void {
    const pushAdds = source.pushAdds.bind(source);
    const push = source.push.bind(source);
    vi.spyOn(source, 'pushAdds').mockImplementation(rows => {
      log.push([name, 'pushAdds', rows.slice()]);
      return pushAdds(rows);
    });
    vi.spyOn(source, 'push').mockImplementation(change => {
      log.push([name, 'push', change]);
      return push(change);
    });
  }

  const data = (branch: IVMSourceBranch, name: string): Row[] => [
    ...must(branch.getSource(name)).data,
  ];

  const issue = (id: string, title = id) => ({
    id,
    title,
    description: '',
    closed: false,
    ownerId: null,
    createdAt: 1,
  });
  const label = (id: string) => ({id, name: id});
  const aggregate = {['_0_key']: 0, ['_0_value']: 2, ['_0_version']: '01'};

  test('init loads the rows of the commit, one batch per table, and makes pipelines ready', async () => {
    const {branch, context, rep, batches} = setup(false);
    const {dagStore, syncHash} = await createDb(
      [
        ['e/label/l2', label('l2')],
        ['e/issue/i2', issue('i2')],
        ['e/label/l1', label('l1')],
        ['e/issue/i1', issue('i1')],
        ['g/h1', label('not a row')],
      ],
      timestamp++,
    );
    const log: unknown[] = [];
    recordPushes('issue', must(branch.getSource('issue')), log);
    recordPushes('label', must(branch.getSource('label')), log);

    expect(context.pipelinesReady).toBe(false);
    await rep.init(syncHash, dagStore);

    expect(log).toEqual([
      ['issue', 'pushAdds', [issue('i1'), issue('i2')]],
      ['label', 'pushAdds', [label('l1'), label('l2')]],
    ]);
    expect(branch.version).toBe(syncHash);
    expect(context.pipelinesReady).toBe(true);
    expect(batches()).toBe(1);
  });

  test('advance applies key diffs as row changes: aggregate rows first, then table rows in key order', async () => {
    const {branch, rep, batches} = setup(false);
    const {dagStore, syncHash} = await createDb(
      [
        ['e/issue/i1', issue('i1')],
        ['e/issue/i3', issue('i3')],
      ],
      timestamp++,
    );
    await rep.init(syncHash, dagStore);
    const log: unknown[] = [];
    recordPushes('issue', must(branch.getSource('issue')), log);
    recordPushes('label', must(branch.getSource('label')), log);
    recordPushes('aggregate:q', must(branch.getSource('aggregate:q')), log);
    const before = batches();

    const diffs = [
      {op: 'add', key: 'a/q/0', newValue: aggregate},
      {op: 'add', key: 'd/c1/h1', newValue: null},
      {
        op: 'change',
        key: 'e/issue/i1',
        oldValue: issue('i1'),
        newValue: issue('i1', 'edited'),
      },
      {op: 'add', key: 'e/issue/i2', newValue: issue('i2')},
      {op: 'del', key: 'e/issue/i3', oldValue: issue('i3')},
      {op: 'add', key: 'e/label/l1', newValue: label('l1')},
      {op: 'add', key: 'e/label/l2', newValue: label('l2')},
      {op: 'add', key: 'g/h1', newValue: null},
    ] as unknown as InternalDiff;
    rep.advance(syncHash, 'head2' as Hash, diffs);

    expect(log).toEqual([
      ['aggregate:q', 'pushAdds', [aggregate]],
      [
        'issue',
        'push',
        makeSourceChangeEdit(issue('i1', 'edited'), issue('i1')),
      ],
      ['issue', 'pushAdds', [issue('i2')]],
      // pushAdds pushes row by row into a source that has rows.
      ['issue', 'push', makeSourceChangeAdd(issue('i2'))],
      ['issue', 'push', makeSourceChangeRemove(issue('i3'))],
      ['label', 'pushAdds', [label('l1'), label('l2')]],
    ]);
    expect(data(branch, 'issue')).toEqual([issue('i1', 'edited'), issue('i2')]);
    expect(data(branch, 'label')).toEqual([label('l1'), label('l2')]);
    expect(data(branch, 'aggregate:q')).toEqual([aggregate]);
    expect(branch.version).toBe('head2');
    expect(batches()).toBe(before + 1);
  });

  test('advance from a hash the sources are not at throws', async () => {
    const {rep} = setup(false);
    const {dagStore, syncHash} = await createDb([], timestamp++);
    await rep.init(syncHash, dagStore);
    expect(() => rep.advance('other' as Hash, 'head2' as Hash, [])).toThrow(
      `Expected head must match the main head. Got: ${syncHash}, expected: other`,
    );
  });

  test('getTxData is nothing without custom mutators', async () => {
    const {rep} = setup(false);
    const {dagStore, syncHash} = await createDb([], timestamp++);
    await rep.init(syncHash, dagStore);
    expect(rep.getTxData(syncHash)).toBeUndefined();
  });

  test('getTxData has a fork of the sources at the rows of the desired commit', async () => {
    const {branch, context, rep} = setup(true);
    const {dagStore, syncHash} = await createDb(
      [['e/issue/i1', issue('i1')]],
      timestamp++,
    );
    await rep.init(syncHash, dagStore);
    rep.auth = 'a-token';

    const w = await newWriteLocal(
      syncHash,
      'mutator_name',
      JSON.stringify([]),
      null,
      await dagStore.write(),
      timestamp++,
      'client-id',
      FormatVersion.Latest,
    );
    const lc = createSilentLogContext();
    await w.put(lc, 'e/issue/i2', issue('i2') as unknown as FrozenJSONValue);
    await w.del(lc, 'e/issue/i1');
    await w.put(lc, 'g/h1', null);
    const head = await w.commit(SYNC_HEAD_NAME);

    const same = await must(rep.getTxData(syncHash));
    expect(same.ivmSources).not.toBe(branch);
    expect(same.ivmSources.version).toBe(syncHash);
    expect(data(same.ivmSources, 'issue')).toEqual([issue('i1')]);
    expect(same.token).toBe('a-token');
    expect(same.context).toBe(context);

    const txData = await must(rep.getTxData(head));
    expect(txData.ivmSources.version).toBe(head);
    expect(data(txData.ivmSources, 'issue')).toEqual([issue('i2')]);
    // The main sources stay where they are.
    expect(branch.version).toBe(syncHash);
    expect(data(branch, 'issue')).toEqual([issue('i1')]);

    const forked = txData.fork();
    expect(forked.ivmSources).not.toBe(txData.ivmSources);
    expect(data(forked.ivmSources, 'issue')).toEqual([issue('i2')]);
  });
});
