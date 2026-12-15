import {describe, expect, test} from 'vitest';
import {MemStore} from '../../../../replicache/src/kv/mem-store.ts';
import type {Read, Store, Write} from '../../../../replicache/src/kv/store.ts';
import type {Row} from '../../../../zero-protocol/src/data.ts';
import type {SnapshotUpdate, SnapshotUpdatePart} from '../client-store.ts';
import {
  inContextPorts,
  type Down,
  type PendingMutation,
  type Port,
  type Up,
} from './hub-protocol.ts';
import type {Hub} from './hub.ts';
import {RowKeys, type RowID} from './mutation-transaction.ts';
import {Storage} from './storage.ts';
import {
  aggregateTables,
  newHub,
  newStoreName,
  random,
  schema,
  settle,
  testLogContext,
} from './store-test-utils.ts';

type Rows = Map<string, Map<RowID, Row>>;

const keys = new RowKeys(schema.tables);

/** One end of a port to the hub, with what a tab store makes of the rows. */
class Client {
  readonly clientID: string;
  readonly port: Port<Up, Down>;
  readonly received: Down[] = [];
  /** The rows of the snapshot as the messages so far make them. */
  readonly rows: Rows = new Map();
  #requestID = 0;
  /** Called with every message, after it was applied to `rows`. */
  onMessage: (message: Down) => void = () => {};

  constructor(hub: Hub, clientID: string, hello = true) {
    this.clientID = clientID;
    const [port, hubPort] = inContextPorts<Up, Down>();
    this.port = port;
    hub.connect(hubPort);
    port.onmessage = ({data}) => {
      this.received.push(data);
      this.#apply(data);
      this.onMessage(data);
    };
    if (hello) {
      port.postMessage({type: 'hello', clientID});
    }
  }

  #apply(message: Down) {
    const set = (table: string, row: Row) => {
      let rows = this.rows.get(table);
      if (!rows) {
        this.rows.set(table, (rows = new Map()));
      }
      rows.set(keys.id(table, row), row);
    };
    switch (message.type) {
      case 'rows':
        for (const [table, rows] of message.rows) {
          for (const row of rows) {
            // Each row of the snapshot is sent once.
            expect(this.rows.get(table)?.has(keys.id(table, row))).not.toBe(
              true,
            );
            set(table, row);
          }
        }
        break;
      case 'init':
      case 'snapshot':
        for (const op of message.type === 'init'
          ? message.catchUp
          : message.rows) {
          if (op.op === 'clear') {
            this.rows.clear();
          } else if (op.op === 'put') {
            set(op.table, op.row);
          } else {
            this.rows.get(op.table)?.delete(keys.id(op.table, op.id));
          }
        }
        break;
    }
  }

  /** The rows by table, in the order of their keys as strings. */
  get snapshot(): Record<string, Row[]> {
    return Object.fromEntries(
      [...this.rows]
        .filter(([, rows]) => rows.size > 0)
        .map(([table, rows]): [string, Row[]] => [
          table,
          [...rows]
            .toSorted(([a], [b]) => (String(a) < String(b) ? -1 : 1))
            .map(([, row]) => row),
        ])
        .sort(([a], [b]) => (a < b ? -1 : 1)),
    );
  }

  of<T extends Down['type']>(type: T): Extract<Down, {type: T}>[] {
    return this.received.filter(
      (message): message is Extract<Down, {type: T}> => message.type === type,
    );
  }

  get init(): Extract<Down, {type: 'init'}> {
    const [init] = this.of('init');
    expect(init, `init of ${this.clientID}`).toBeDefined();
    return init;
  }

  post(message: Up): void {
    this.port.postMessage(message);
  }

  /** Sends an update and resolves with the hub's answer. */
  async update(
    baseCookie: string | null,
    cookie: string,
    parts: SnapshotUpdatePart[] = [],
    lastMutationIDChanges: Record<string, number> = {},
  ) {
    const requestID = ++this.#requestID;
    const update: SnapshotUpdate = {
      baseCookie,
      cookie,
      lastMutationIDChanges,
      parts,
    };
    this.post({type: 'snapshotUpdate', requestID, update});
    return await this.result('snapshotUpdateResult', requestID);
  }

  async desiredQueries(clientID: string) {
    const requestID = ++this.#requestID;
    this.post({type: 'desiredQueries', requestID, clientID});
    return (await this.result('desiredQueriesResult', requestID)).hashes;
  }

  async result<T extends 'snapshotUpdateResult' | 'desiredQueriesResult'>(
    type: T,
    requestID: number,
  ): Promise<Extract<Down, {type: T}>> {
    for (let i = 0; i < 1000; i++) {
      for (const message of this.received) {
        if (
          (message.type === 'snapshotUpdateResult' ||
            message.type === 'desiredQueriesResult') &&
          message.requestID === requestID &&
          isOfType(message, type)
        ) {
          return message;
        }
      }
      await settle(1);
    }
    throw new Error(`No ${type} for request ${requestID}`);
  }

  mutate(id: number, name = 'bump'): PendingMutation {
    const mutation = {
      clientID: this.clientID,
      id,
      name,
      args: {id: 'c'},
      timestamp: 1000 + id,
    };
    this.post({type: 'mutate', mutation});
    return mutation;
  }
}

function isOfType<T extends Down['type']>(
  message: Down,
  type: T,
): message is Extract<Down, {type: T}> {
  return message.type === type;
}

const issue = (id: string, rank = 1): Row => ({
  id,
  title: id,
  open: true,
  rank,
  ownerID: null,
});
const put = (tableName: string, value: Row) =>
  ({op: 'put', tableName, value}) as const;

describe('a client that starts', () => {
  test('on a new database gets an empty snapshot and a client group ID', async () => {
    const hub = newHub();
    const a = new Client(hub, 'a');
    await settle();
    expect(a.received).toEqual([
      {
        type: 'init',
        clientGroupID: expect.stringMatching(/^[0-9a-v]{18}$/),
        cookie: null,
        catchUp: [],
        pending: [],
        gotQueries: [],
      },
    ]);
    const b = new Client(hub, 'b');
    await settle();
    expect(b.init.clientGroupID).toBe(a.init.clientGroupID);
  });

  test('gets the rows by table, then what is pending and got', async () => {
    // Pages of about two rows.
    const hub = newHub(undefined, {pageBytes: 200});
    const a = new Client(hub, 'a');
    const rows = Array.from({length: 20}, (_, i) =>
      issue(`i${String(i).padStart(2, '0')}`),
    );
    const member = {issueID: 'i00', userID: 'u1', role: 'owner'};
    const count = {['_0_key']: 0, ['_0_value']: 20};
    await a.update(null, '01', [
      {
        gotQueriesPatch: [
          {op: 'put', hash: 'h2'},
          {op: 'put', hash: 'h1'},
        ],
        rowsPatch: [
          ...rows.map(row => put('issue', row)),
          put('member', member),
          put(aggregateTables.issueCount, count),
        ],
      },
    ]);
    const m1 = a.mutate(1);
    await settle();

    const b = new Client(hub, 'b');
    await settle(20);
    const rowMessages = b.of('rows');
    // Several chunks, and nothing but rows before `init`.
    expect(rowMessages.length).toBeGreaterThan(5);
    expect(b.received.at(-1)).toEqual(b.init);
    expect(b.received.length).toBe(rowMessages.length + 1);
    expect(b.init).toEqual({
      type: 'init',
      clientGroupID: a.init.clientGroupID,
      cookie: '01',
      catchUp: [],
      pending: [m1],
      gotQueries: ['h1', 'h2'],
    });
    expect(b.snapshot).toEqual({
      [aggregateTables.issueCount]: [count],
      issue: rows,
      member: [member],
    });
  });
});

describe('a snapshot update', () => {
  async function setup() {
    const name = newStoreName();
    const hub = newHub(name);
    const a = new Client(hub, 'a');
    const b = new Client(hub, 'b');
    await settle();
    return {name, hub, a, b};
  }

  test('is stored and told to every client, with rows resolved', async () => {
    const {hub, a, b} = await setup();
    const groups = aggregateTables.issuesByOpen;
    const comments = aggregateTables.commentCount;
    expect(
      await a.update(
        null,
        '01',
        [
          {
            desiredQueriesPatches: {
              a: [{op: 'put', hash: 'q2'}],
              b: [{op: 'put', hash: 'q1'}],
            },
            gotQueriesPatch: [
              {op: 'put', hash: 'q2'},
              {op: 'put', hash: 'q1'},
            ],
            rowsPatch: [
              put('issue', issue('i1')),
              put('issue', issue('i2')),
              put('member', {issueID: 'i1', userID: 'u1', role: 'owner'}),
              put(comments, {['issue_id']: 'i1', ['_0_value']: 2}),
              put(groups, {open: true, ['_0_key']: 'true', ['_0_value']: 2}),
            ],
            mutationsPatch: [
              {
                op: 'put',
                mutation: {id: {clientID: 'a', id: 1}, result: {}},
              },
            ],
          },
          {
            gotQueriesPatch: [{op: 'del', hash: 'q2'}],
            rowsPatch: [
              // Columns are merged into the row that is there.
              {
                op: 'update',
                tableName: 'issue',
                id: {id: 'i1'},
                merge: {title: 'changed', rank: 5},
              },
              // With `constrain`, only those columns are left.
              {
                op: 'update',
                tableName: 'member',
                id: {issueID: 'i1', userID: 'u1'},
                merge: {role: 'admin', extra: true},
                constrain: ['issueID', 'userID', 'role'],
              },
              {op: 'del', tableName: 'issue', id: {id: 'i2'}},
              {op: 'del', tableName: 'issue', id: {id: 'never-there'}},
              {
                op: 'update',
                tableName: comments,
                id: {['issue_id']: 'i1'},
                merge: {['_0_value']: 3},
              },
            ],
            mutationsPatch: [{op: 'del', id: {clientID: 'b', id: 4}}],
          },
        ],
        {a: 1},
      ),
    ).toEqual({type: 'snapshotUpdateResult', requestID: 1, failure: undefined});

    const snapshot: Down = {
      type: 'snapshot',
      cookie: '01',
      lastMutationIDChanges: {a: 1},
      rows: [
        {op: 'put', table: 'issue', row: issue('i1')},
        {op: 'put', table: 'issue', row: issue('i2')},
        {
          op: 'put',
          table: 'member',
          row: {issueID: 'i1', userID: 'u1', role: 'owner'},
        },
        {
          op: 'put',
          table: comments,
          row: {['issue_id']: 'i1', ['_0_value']: 2},
        },
        {
          op: 'put',
          table: groups,
          row: {open: true, ['_0_key']: 'true', ['_0_value']: 2},
        },
        {
          op: 'put',
          table: 'issue',
          row: {...issue('i1'), title: 'changed', rank: 5},
        },
        {
          op: 'put',
          table: 'member',
          row: {issueID: 'i1', userID: 'u1', role: 'admin'},
        },
        {op: 'del', table: 'issue', id: {id: 'i2'}},
        {op: 'del', table: 'issue', id: {id: 'never-there'}},
        {
          op: 'put',
          table: comments,
          row: {['issue_id']: 'i1', ['_0_value']: 3},
        },
      ],
      // What is different after the update, by hash.
      gotQueryChanges: [{hash: 'q1', got: true}],
      mutationResults: [
        {op: 'put', clientID: 'a', mutationID: 1, result: {}},
        {op: 'del', clientID: 'b', mutationID: 4},
      ],
    };
    // The sender gets it before the answer, the other client just the same.
    expect(a.received.slice(1)).toEqual([
      snapshot,
      {type: 'snapshotUpdateResult', requestID: 1, failure: undefined},
    ]);
    expect(b.received.slice(1)).toEqual([snapshot]);

    // A client that starts now gets the rows as the update left them.
    const c = new Client(hub, 'c');
    await settle();
    expect(c.snapshot).toEqual(a.snapshot);
    expect(c.snapshot).toEqual({
      [comments]: [{['issue_id']: 'i1', ['_0_value']: 3}],
      [groups]: [{open: true, ['_0_key']: 'true', ['_0_value']: 2}],
      issue: [{...issue('i1'), title: 'changed', rank: 5}],
      member: [{issueID: 'i1', userID: 'u1', role: 'admin'}],
    });
    expect(c.init.cookie).toBe('01');
    expect(c.init.gotQueries).toEqual(['q1']);
    expect(await c.desiredQueries('a')).toEqual(['q2']);
    expect(await c.desiredQueries('b')).toEqual(['q1']);
  });

  test('a clear, in whichever list, removes rows, got and desired queries, and results', async () => {
    for (const cleared of [
      {gotQueriesPatch: [{op: 'clear'}]},
      {desiredQueriesPatches: {zzz: [{op: 'clear'}]}},
      {rowsPatch: [{op: 'clear'}]},
    ] satisfies SnapshotUpdatePart[]) {
      const {hub, a} = await setup();
      await a.update(null, '01', [
        {
          desiredQueriesPatches: {a: [{op: 'put', hash: 'q1'}]},
          gotQueriesPatch: [{op: 'put', hash: 'q1'}],
          rowsPatch: [
            put('issue', issue('i1')),
            put(aggregateTables.issueCount, {['_0_key']: 0, ['_0_value']: 1}),
          ],
        },
      ]);
      // Changes of the same update that come after the clear apply.
      await a.update('01', '02', [
        {
          ...cleared,
          mutationsPatch: [
            {op: 'put', mutation: {id: {clientID: 'a', id: 1}, result: {}}},
          ],
        },
        {
          gotQueriesPatch: [{op: 'put', hash: 'q2'}],
          rowsPatch: [put('issue', issue('i2'))],
        },
      ]);
      expect(a.of('snapshot')[1]).toEqual({
        type: 'snapshot',
        cookie: '02',
        lastMutationIDChanges: {},
        rows: [{op: 'clear'}, {op: 'put', table: 'issue', row: issue('i2')}],
        gotQueryChanges: [
          {hash: 'q1', got: false},
          {hash: 'q2', got: true},
        ],
        mutationResults: [
          {op: 'clear'},
          {op: 'put', clientID: 'a', mutationID: 1, result: {}},
        ],
      });
      const c = new Client(hub, 'c');
      await settle();
      expect(c.snapshot).toEqual({issue: [issue('i2')]});
      expect(c.init.gotQueries).toEqual(['q2']);
      expect(await c.desiredQueries('a')).toEqual([]);
    }
  });

  test('is applied once when two clients deliver it', async () => {
    const {a, b} = await setup();
    const part = (n: number): SnapshotUpdatePart => ({
      rowsPatch: [
        {op: 'put', tableName: 'counter', value: {id: 'c', n}},
        // Would not survive being applied twice.
        put('issue', issue(`i${n}`)),
        {op: 'del', tableName: 'issue', id: {id: `i${n - 1}`}},
      ],
      mutationsPatch: [
        {op: 'put', mutation: {id: {clientID: 'a', id: n}, result: {}}},
      ],
    });
    // Both get the same step from the server.
    const results = await Promise.all([
      a.update(null, '01', [part(1)], {a: 1}),
      b.update(null, '01', [part(1)], {a: 1}),
    ]);
    expect(results.map(r => r.failure)).toEqual([undefined, undefined]);
    expect(a.of('snapshot')).toHaveLength(1);
    expect(b.of('snapshot')).toEqual(a.of('snapshot'));

    // One gets two steps merged into one, the other one by one, later.
    expect(
      (await a.update('01', '03', [part(2), part(3)], {a: 3})).failure,
    ).toBeUndefined();
    expect((await b.update('01', '02', [part(2)], {a: 2})).failure).toBe(
      undefined,
    );
    expect((await b.update('02', '03', [part(3)], {a: 3})).failure).toBe(
      undefined,
    );
    for (const client of [a, b]) {
      expect(client.of('snapshot').map(m => m.cookie)).toEqual(['01', '03']);
      expect(client.snapshot).toEqual({
        counter: [{id: 'c', n: 3}],
        issue: [issue('i3')],
      });
    }
    // The answer to an update that was applied already comes after the
    // snapshot message of the update that did it.
    const types = b.received.map(m => m.type);
    expect(types.lastIndexOf('snapshot')).toBeLessThan(
      types.indexOf('snapshotUpdateResult', types.indexOf('snapshot') + 2),
    );
  });

  test('that does not start at the snapshot is the unexpected base cookie error', async () => {
    const {hub, a, b} = await setup();
    await a.update(null, '01', [{rowsPatch: [put('issue', issue('i1'))]}]);
    await a.update('01', '02', []);
    const before = [...b.received];

    // From a snapshot the hub is not at, to one it does not have.
    const {failure} = await b.update('01', '03', [
      {rowsPatch: [put('issue', issue('i2'))]},
    ]);
    expect(failure).toEqual({
      kind: 'unexpectedBaseCookie',
      message:
        'unexpected base cookie for poke: {"baseCookie":"01","cookie":"03"}, the snapshot is at "02"',
    });
    // As `PokeHandler` and `ZeroConnection` look for it.
    expect(failure?.message).toContain('unexpected base cookie for poke');
    expect((await b.update('05', '06', [])).failure?.kind).toBe(
      'unexpectedBaseCookie',
    );
    expect((await b.update(null, '03', [])).failure?.kind).toBe(
      'unexpectedBaseCookie',
    );
    // Nothing was applied, and nobody was told anything.
    expect(b.of('snapshot')).toEqual(before.filter(m => m.type === 'snapshot'));
    const c = new Client(hub, 'c');
    await settle();
    expect(c.init.cookie).toBe('02');
    expect(c.snapshot).toEqual({issue: [issue('i1')]});

    // The same snapshot again is nothing, and going back is an error.
    expect((await b.update('02', '02', [])).failure).toBeUndefined();
    expect((await b.update('02', '01', [])).failure?.kind).toBe('invalid');
    expect(b.of('snapshot')).toHaveLength(2);
  });

  test('that cannot be made sense of is refused as a whole', async () => {
    const {hub, a} = await setup();
    const good = put('issue', issue('i1'));
    for (const [bad, message] of [
      [put('nope', {id: 'x'}), 'there is no table nope'],
      [put('issue', {id: null, title: 'no key'}), 'Invalid row of table issue'],
      [
        put('member', {issueID: 'i1', userID: ['u'], role: 'x'}),
        'Invalid row of table member',
      ],
      [
        put(aggregateTables.issueCount, {['_0_value']: 1}),
        'Invalid row of table aggregate:',
      ],
    ] as const) {
      const {failure} = await a.update(
        null,
        '01',
        [
          {
            gotQueriesPatch: [{op: 'put', hash: 'q1'}],
            rowsPatch: [good, bad],
          },
        ],
        {a: 1},
      );
      expect(failure?.kind).toBe('invalid');
      expect(failure?.message).toContain(message);
    }
    expect(a.of('snapshot')).toEqual([]);
    const c = new Client(hub, 'c');
    await settle();
    expect(c.received).toEqual([{...a.init}]);
    // And the hub goes on.
    expect((await a.update(null, '01', [{rowsPatch: [good]}])).failure).toBe(
      undefined,
    );
  });

  test('drops the mutations it confirms from the log', async () => {
    const {hub, a, b} = await setup();
    const a1 = a.mutate(1);
    const b1 = b.mutate(1);
    const a2 = a.mutate(2);
    const a3 = a.mutate(3);
    await settle();
    await a.update(null, '01', [], {a: 2, other: 7});
    const c = new Client(hub, 'c');
    await settle();
    expect(c.init.pending).toEqual([b1, a3]);
    expect([a1, a2]).toHaveLength(2);
  });
});

/** A store that can hold back or fail its commits, and says when they ran. */
class TestStore implements Store {
  readonly #store: MemStore;
  readonly events: string[];
  /** A commit waits for this. */
  gate: Promise<void> = Promise.resolve();
  failCommits = false;

  constructor(name: string, events: string[] = []) {
    this.#store = new MemStore(name);
    this.events = events;
  }

  read(): Promise<Read> {
    return this.#store.read();
  }

  async write(): Promise<Write> {
    const write = await this.#store.write();
    const puts: string[] = [];
    return {
      has: key => write.has(key),
      get: key => write.get(key),
      put: (key, value) => {
        puts.push(key);
        return write.put(key, value);
      },
      del: key => write.del(key),
      commit: async () => {
        await this.gate;
        if (this.failCommits) {
          throw new Error('disk full');
        }
        await write.commit();
        this.events.push(`commit ${puts.join(' ')}`);
      },
      release: () => write.release(),
      get closed() {
        return write.closed;
      },
    };
  }

  close(): Promise<void> {
    return this.#store.close();
  }

  get closed(): boolean {
    return this.#store.closed;
  }
}

describe('a mutation', () => {
  test('is in storage before any client is told, the sender included', async () => {
    const name = newStoreName();
    const events: string[] = [];
    const store = new TestStore(name, events);
    const hub = newHub(store);
    const a = new Client(hub, 'a');
    const b = new Client(hub, 'b');
    await settle();
    events.length = 0;
    for (const client of [a, b]) {
      client.onMessage = message => {
        if (message.type === 'mutation') {
          events.push(`${client.clientID} told ${message.mutation.id}`);
        }
      };
    }

    let open = () => {};
    store.gate = new Promise(resolve => {
      open = resolve;
    });
    const m1 = a.mutate(1);
    await settle(20);
    // Not stored yet: nobody knows of it.
    expect(events).toEqual([]);

    open();
    await settle();
    expect(events).toEqual(['commit l/1 log', 'a told 1', 'b told 1']);
    expect((await new Storage(new MemStore(name)).open()).log).toEqual([
      {seq: 1, mutation: m1},
    ]);
  });

  test('of every client is in one order, the same for all', async () => {
    const hub = newHub();
    const a = new Client(hub, 'a');
    const b = new Client(hub, 'b');
    await settle();
    const sent: PendingMutation[] = [];
    for (let id = 1; id <= 10; id++) {
      sent.push(a.mutate(id), b.mutate(id));
    }
    await settle(20);
    const order = (client: Client) =>
      client.of('mutation').map(m => m.mutation);
    expect(order(a)).toEqual(sent);
    expect(order(b)).toEqual(sent);
    const c = new Client(hub, 'c');
    await settle();
    expect(c.init.pending).toEqual(sent);
    expect(order(c)).toEqual([]);
  });

  test('that is not of the client that sent it is not stored', async () => {
    const {lc, log} = testLogContext();
    const hub = newHub(undefined, {lc});
    const a = new Client(hub, 'a');
    await settle();
    a.post({
      type: 'mutate',
      mutation: {clientID: 'b', id: 1, name: 'm', args: null, timestamp: 1},
    });
    await settle();
    expect(a.of('mutation')).toEqual([]);
    expect(log.filter(([level]) => level === 'error')).toEqual([
      ['error', 'Client', 'a', 'sent a mutation of client', 'b'],
    ]);
  });

  test('that cannot be stored fails the hub, and every client is told', async () => {
    const store = new TestStore(newStoreName());
    const {lc, log} = testLogContext();
    const hub = newHub(store, {lc});
    const a = new Client(hub, 'a');
    const b = new Client(hub, 'b');
    await settle();
    store.failCommits = true;
    a.mutate(1);
    await settle();
    const failed = {
      type: 'failed',
      message: 'The hub failed storing a mutation: Error: disk full',
    };
    expect(a.received.at(-1)).toEqual(failed);
    expect(b.received.at(-1)).toEqual(failed);
    expect(a.of('mutation')).toEqual([]);
    expect(log.filter(([level]) => level === 'error')).toHaveLength(1);

    // Nothing is done after that.
    store.failCommits = false;
    a.mutate(2);
    b.post({type: 'desiredQueries', requestID: 1, clientID: 'b'});
    await settle();
    expect(a.of('mutation')).toEqual([]);
    expect(b.of('desiredQueriesResult')).toEqual([]);
    expect(a.received.at(-1)).toEqual(failed);
    const c = new Client(hub, 'c');
    await settle();
    expect(c.received).toEqual([failed]);
  });
});

test('a snapshot update that cannot be stored is refused, and the hub goes on', async () => {
  const store = new TestStore(newStoreName());
  const hub = newHub(store);
  const a = new Client(hub, 'a');
  await settle();
  store.failCommits = true;
  const part = {rowsPatch: [put('issue', issue('i1'))]};
  expect((await a.update(null, '01', [part])).failure).toEqual({
    kind: 'storage',
    message: 'Error: disk full',
  });
  expect(a.of('snapshot')).toEqual([]);
  store.failCommits = false;
  // It is still at the snapshot it was at.
  expect((await a.update(null, '01', [part])).failure).toBeUndefined();
  expect(a.snapshot).toEqual({issue: [issue('i1')]});
});

describe('a client that starts while changes commit', () => {
  // Rows that go, rows that change, rows that come, in every part of the
  // key range, while the new client is sent the pages one by one.
  test.each([1, 2, 3, 4])('has one consistent history, seed %i', async seed => {
    const rand = random(seed);
    const int = (n: number) => Math.floor(rand() * n);
    const hub = newHub(undefined, {pageBytes: 300});
    const a = new Client(hub, 'a');
    await settle();

    let version = 0;
    const cookie = (v: number) => (v === 0 ? null : String(v).padStart(4, '0'));
    const id = () => `i${String(int(400)).padStart(3, '0')}`;
    const step = (ops: number, clear = false) => {
      const rowsPatch: NonNullable<SnapshotUpdatePart['rowsPatch']>[number][] =
        clear ? [{op: 'clear'}] : [];
      for (let i = 0; i < ops; i++) {
        const r = rand();
        if (r < 0.5) {
          rowsPatch.push(put('issue', issue(id(), version * 1000 + i)));
        } else if (r < 0.7) {
          const merged = id();
          rowsPatch.push({
            op: 'update',
            tableName: 'issue',
            id: {id: merged},
            merge: {...issue(merged), title: `merged ${version} ${i}`},
            constrain: ['title', 'open', 'rank', 'ownerID', 'id'],
          });
        } else if (r < 0.9) {
          rowsPatch.push({op: 'del', tableName: 'issue', id: {id: id()}});
        } else {
          rowsPatch.push(
            put('member', {issueID: id(), userID: 'u', role: 'r'}),
          );
        }
      }
      const base = cookie(version);
      return a.update(base, cookie(++version) ?? '', [{rowsPatch}]);
    };
    await step(300);

    // The order in which things happened, for all clients.
    const timeline: string[] = [];
    a.onMessage = message => {
      if (message.type === 'snapshot') {
        timeline.push(`a snapshot ${message.cookie}`);
      }
    };
    const b = new Client(hub, 'b', false);
    b.onMessage = message => timeline.push(`b ${message.type}`);
    b.post({type: 'hello', clientID: 'b'});
    // An update of its own, sent before it has anything.
    const own = b.update(null, '0001', []);
    // Meanwhile the snapshot moves on, from the other client and by
    // itself, also by a clear.
    const updates: Promise<unknown>[] = [];
    for (let i = 0; i < 8; i++) {
      updates.push(step(1 + int(30), seed % 2 === 0 && i === 3));
      a.mutate(i + 1);
      for (let k = int(40); k > 0; k--) {
        await Promise.resolve();
      }
    }
    await Promise.all(updates);
    await own;
    await settle(30);

    // The hub did not stop for it: updates were applied, and the other
    // client told, while it was being sent rows.
    const init = timeline.indexOf('b init');
    const firstRows = timeline.indexOf('b rows');
    expect(firstRows).toBeGreaterThanOrEqual(0);
    expect(
      timeline.slice(firstRows, init).filter(e => e.startsWith('a snapshot'))
        .length,
    ).toBeGreaterThan(2);
    expect(timeline.lastIndexOf('b rows')).toBeLessThan(init);
    expect(b.of('rows').length).toBeGreaterThan(5);
    // What committed meanwhile came with `init`, the rest after it.
    expect(b.init.catchUp.length).toBeGreaterThan(0);
    // Its own update was answered once it had everything.
    expect(timeline.indexOf('b snapshotUpdateResult')).toBeGreaterThan(init);
    expect((await own).failure).toBeUndefined();

    // The rows it has are the rows the client that saw every update has,
    // and those of a client that starts when all is quiet.
    const c = new Client(hub, 'c');
    await settle(30);
    expect(c.init.catchUp).toEqual([]);
    expect(b.snapshot).toEqual(c.snapshot);
    // (`a` was there before the first update.)
    expect(a.snapshot).toEqual(c.snapshot);
    expect(c.snapshot.issue.length).toBeGreaterThan(5);

    // Pending and cookie as of `init`, and every change after it.
    const snapshotsAfterInit = b.of('snapshot').map(m => m.cookie);
    const cookies = [b.init.cookie, ...snapshotsAfterInit];
    expect(cookies.at(-1)).toBe(cookie(version));
    expect(cookies).toEqual(
      cookies.toSorted((a, b) => ((a ?? '') < (b ?? '') ? -1 : 1)),
    );
    expect(new Set(cookies).size).toBe(cookies.length);
    const pending = [
      ...b.init.pending,
      ...b.of('mutation').map(m => m.mutation),
    ];
    expect(pending.map(m => m.id)).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
  });

  test('a client that leaves while it is sent rows is sent no more', async () => {
    const hub = newHub(undefined, {pageBytes: 200});
    const a = new Client(hub, 'a');
    await a.update(null, '01', [
      {
        rowsPatch: Array.from({length: 100}, (_, i) =>
          put('issue', issue(`i${i}`)),
        ),
      },
    ]);
    const b = new Client(hub, 'b');
    b.onMessage = () => b.post({type: 'bye'});
    await settle(30);
    expect(b.of('init')).toEqual([]);
    expect(b.of('rows').length).toBeLessThan(5);
    expect(hub.clientIDs).toEqual(['a']);
    // The hub goes on.
    expect((await a.update('01', '02', [])).failure).toBeUndefined();
  });
});

test('the hub knows which clients are connected', async () => {
  const hub = newHub();
  expect(hub.clientIDs).toEqual([]);
  const a = new Client(hub, 'a');
  const b = new Client(hub, 'b', false);
  await settle();
  // Not before it said who it is.
  expect(hub.clientIDs).toEqual(['a']);
  b.post({type: 'hello', clientID: 'b'});
  await settle();
  expect(hub.clientIDs).toEqual(['a', 'b']);
  a.post({type: 'bye'});
  await settle();
  expect(hub.clientIDs).toEqual(['b']);
  // A client that is gone is told nothing.
  const before = a.received.length;
  b.mutate(1);
  await settle();
  expect(b.of('mutation')).toHaveLength(1);
  expect(a.received).toHaveLength(before);
});

test('messages out of protocol are logged and ignored', async () => {
  const {lc, log} = testLogContext();
  const hub = newHub(undefined, {lc});
  const a = new Client(hub, 'a', false);
  a.mutate(1);
  a.post({type: 'hello', clientID: 'a'});
  a.post({type: 'hello', clientID: 'a2'});
  await settle();
  expect(a.received.map(m => m.type)).toEqual(['init']);
  expect(a.init.pending).toEqual([]);
  expect(hub.clientIDs).toEqual(['a']);
  expect(log.filter(([level]) => level === 'error')).toEqual([
    ['error', 'A port sent', 'mutate', 'before hello'],
    ['error', 'Client', 'a', 'said hello twice'],
  ]);
});

test('desired queries are answered as of the updates before the question', async () => {
  const hub = newHub();
  const a = new Client(hub, 'a');
  await settle();
  const first = a.update(null, '01', [
    {
      desiredQueriesPatches: {
        a: [
          {op: 'put', hash: 'q2'},
          {op: 'put', hash: 'q1'},
          {op: 'put', hash: 'q3'},
          {op: 'del', hash: 'q3'},
        ],
        ['a-other']: [{op: 'put', hash: 'q9'}],
      },
    },
  ]);
  const asked = a.desiredQueries('a');
  const second = a.update('01', '02', [
    {desiredQueriesPatches: {a: [{op: 'del', hash: 'q1'}]}},
  ]);
  await Promise.all([first, second]);
  expect(await asked).toEqual(['q1', 'q2']);
  expect(await a.desiredQueries('a')).toEqual(['q2']);
  expect(await a.desiredQueries('a-other')).toEqual(['q9']);
  expect(await a.desiredQueries('nobody')).toEqual([]);
});

test('a hub that starts on the storage of another has what that one had', async () => {
  const name = newStoreName();
  const first = newHub(name, {pageBytes: 200});
  const a = new Client(first, 'a');
  await settle();
  const rows = Array.from({length: 30}, (_, i) => issue(`i${i}`));
  const count = {['issue_id']: 'i1', ['_0_value']: 4};
  await a.update(
    null,
    '01',
    [
      {
        desiredQueriesPatches: {
          a: [{op: 'put', hash: 'q1'}],
          z: [{op: 'put', hash: 'q2'}],
        },
        gotQueriesPatch: [{op: 'put', hash: 'q1'}],
        rowsPatch: [
          ...rows.map(row => put('issue', row)),
          put(aggregateTables.commentCount, count),
        ],
      },
    ],
    {},
  );
  const a1 = a.mutate(1);
  const a2 = a.mutate(2);
  await settle();
  await a.update('01', '02', [], {a: 1});
  const a3 = a.mutate(3);
  await settle();
  // Closing waits for what is being stored.
  await first.close();
  expect(first.closed).toBe(true);
  expect(a1.id).toBe(1);

  for (let restart = 0; restart < 2; restart++) {
    const hub = newHub(name, {pageBytes: 200});
    await hub.ready;
    const b = new Client(hub, `b${restart}`);
    await settle(20);
    expect(b.init).toEqual({
      type: 'init',
      clientGroupID: a.init.clientGroupID,
      cookie: '02',
      catchUp: [],
      pending: [a2, a3],
      gotQueries: ['q1'],
    });
    expect(b.snapshot).toEqual(a.snapshot);
    expect(b.snapshot.issue).toHaveLength(30);
    expect(await b.desiredQueries('a')).toEqual(['q1']);
    expect(await b.desiredQueries('z')).toEqual(['q2']);
    // And it goes on from there: the next update, the next place in the log.
    expect((await b.update('01', '02', [])).failure).toBeUndefined();
    expect((await b.update('00', '03', [])).failure?.kind).toBe(
      'unexpectedBaseCookie',
    );
    if (restart === 1) {
      const b1 = b.mutate(1);
      await settle();
      const c = new Client(hub, 'c');
      await settle(20);
      expect(c.init.pending).toEqual([a2, a3, b1]);
    }
    // The second time without closing, as when the hub's context is gone.
  }
});

test('a closed hub does nothing and closes its ports and its store', async () => {
  const store = new TestStore(newStoreName());
  const hub = newHub(store);
  const a = new Client(hub, 'a');
  await settle();
  let open = () => {};
  store.gate = new Promise(resolve => {
    open = resolve;
  });
  a.mutate(1);
  await settle();
  const closing = hub.close();
  a.mutate(2);
  await settle();
  expect(store.closed).toBe(false);
  open();
  await closing;
  await hub.close();
  expect(store.closed).toBe(true);
  // What it was storing when it was closed is stored.
  expect(store.events.at(-1)).toBe('commit l/1 log');
  expect(a.of('mutation').map(m => m.mutation.id)).toEqual([1]);
  const before = a.received.length;
  a.mutate(3);
  await settle();
  expect(a.received).toHaveLength(before);
  expect(hub.clientIDs).toEqual([]);
});
