import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {LogContext} from '@rocicorp/logger';
import fc from 'fast-check';
import {
  afterEach,
  beforeAll,
  describe,
  expect,
  onTestFinished,
  test,
  vi,
} from 'vitest';
import {testLogConfig} from '../../otel/src/test-log-config.ts';
import {assert} from '../../shared/src/asserts.ts';
import {
  createSilentLogContext,
  TestLogSink,
} from '../../shared/src/logging-test-utils.ts';
import type {
  Condition,
  OrderOps,
  OrderPart,
  Ordering,
  SimpleCondition,
  SimpleOperator,
} from '../../zero-protocol/src/ast.ts';
import type {Row} from '../../zero-protocol/src/data.ts';
import type {SchemaValue} from '../../zero-schema/src/table-schema.ts';
import {Debug} from '../../zql/src/builder/debug-delegate.ts';
import {MemorySource} from '../../zql/src/ivm/memory-source.ts';
import {MemoryStorage} from '../../zql/src/ivm/memory-storage.ts';
import type {FetchRequest, Input, Start} from '../../zql/src/ivm/operator.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeRemove,
} from '../../zql/src/ivm/source.ts';
import {consume} from '../../zql/src/ivm/stream.ts';
import {Take} from '../../zql/src/ivm/take.ts';
import {Database, type SQLiteValue} from './db.ts';
import {takeIndexUsage} from './index-usage.ts';
import {
  FewestRows,
  walkRows,
  walksToTry,
  type LimitedWalk,
} from './limited-fetch.ts';
import {ROWS_PER_BEAT} from './query-builder.ts';
import {TableSource, UnsupportedValueError} from './table-source.ts';

/** How many rows each walk may pass, if a test says so instead of the rule. */
let walked: {readonly byRows: number; readonly byIndexes: number} | undefined;
afterEach(() => {
  walked = undefined;
  vi.restoreAllMocks();
});

vi.mock(import('./limited-fetch.ts'), async importOriginal => {
  const original = await importOriginal();
  return {
    ...original,
    *walksToTry(...args) {
      if (walked === undefined) {
        return yield* original.walksToTry(...args);
      }
      const {byRows, byIndexes} = walked;
      yield {query: 'walkByRows', rowsLeft: passed => byRows - passed};
      yield {query: 'walkByIndexes', rowsLeft: passed => byIndexes - passed};
      return 'sort';
    },
  };
});

const columns = {
  id: {type: 'string'},
  owner: {type: 'string', optional: true},
  gone: {type: 'boolean'},
  day: {type: 'number', optional: true},
  note: {type: 'string', optional: true},
} as const satisfies Record<string, SchemaValue>;

type Event = {
  readonly id: string;
  readonly owner: string | null;
  readonly gone: boolean;
  readonly day: number | null;
  readonly note: string | null;
};

const byDay: Ordering = [
  ['day', 'asc'],
  ['id', 'asc'],
];

type Indexes = {
  /** Finds the rows of an owner. */
  readonly events_owner?: string;
  /** Gives the order. */
  readonly events_day?: string;
  readonly events_both?: string;
  readonly events_note?: string;
};

const ownerAndDay: Indexes = {events_owner: '(owner)', events_day: '(day)'};

/**
 * @param rowsPerOwner What SQLite is told of `events_owner`, by which it
 * decides whether to walk the order or to sort. If it is `sampled`, SQLite has
 * samples of the owners and decides by each.
 */
function createEvents(
  events: readonly Event[],
  indexes: Indexes,
  rowsPerOwner?: number | 'sampled',
  otherColumns = '',
  lc = createSilentLogContext(),
): Database {
  const db = new Database(lc, ':memory:');
  db.exec(
    `CREATE TABLE events (id TEXT, owner TEXT, gone INTEGER, day INTEGER, note TEXT${otherColumns}, PRIMARY KEY (id))`,
  );
  const insert = db.prepare(
    'INSERT INTO events (id, owner, gone, day, note) VALUES (?, ?, ?, ?, ?)',
  );
  for (const {id, owner, gone, day, note} of events) {
    insert.run(id, owner, gone ? 1 : 0, day, note);
  }
  for (const [name, on] of Object.entries(indexes)) {
    db.exec(`CREATE INDEX ${name} ON events ${on}`);
  }
  // With a limit SQLite samples no values, as in a replica of zero-cache.
  const limit = rowsPerOwner === 'sampled' ? 0 : 1000;
  db.exec(`PRAGMA analysis_limit = ${limit}; ANALYZE`);
  if (typeof rowsPerOwner === 'number') {
    const isLedByFlag = indexes.events_owner?.startsWith('(gone');
    db.prepare('UPDATE sqlite_stat1 SET stat = ? WHERE idx = ?').run(
      `${events.length} ${isLedByFlag ? `${events.length} ` : ''}${rowsPerOwner}`,
      'events_owner',
    );
    db.exec('ANALYZE sqlite_schema');
  }
  return db;
}

function sourceOf(db: Database, deferWrites = false): TableSource {
  return new TableSource(
    createSilentLogContext(),
    testLogConfig,
    db,
    'events',
    columns,
    ['id'],
    undefined,
    {deferWrites},
  );
}

type Reading = {
  readonly rows: readonly Row[];
  /** What SQLite ran, each with its plan. */
  readonly plans: Readonly<Record<string, readonly string[]>>;
  /** How many rows and index entries SQLite passed. */
  readonly visits: number;
  /** How many of them a walk by rows passed. */
  readonly walked: number;
  /** How many rows the debug delegate was told of. */
  readonly vended: number;
};

/** Makes a function that reads the first `count` rows of a fetch. */
function reader(
  db: Database,
  order: Ordering | undefined,
  filters?: Condition,
): (req: FetchRequest, count?: number) => Reading {
  const debug = new Debug(false);
  const input = sourceOf(db).connect(order, filters, undefined, debug);
  const total = (counts: Readonly<Record<string, number>> = {}) =>
    Object.values(counts).reduce((sum, n) => sum + n, 0);
  return (req, count = Infinity) => {
    debug.reset();
    const rows: Row[] = [];
    for (const node of input.fetch(req)) {
      if (node !== 'yield' && rows.push(node.row) === count) {
        break;
      }
    }
    return {
      rows,
      plans: debug.getSQLitePlans(),
      visits: total(debug.getNVisitCounts().events),
      walked: total(
        Object.fromEntries(
          Object.entries(debug.getNVisitCounts().events ?? {}).filter(
            ([text]) => isWalk(text) && !isByIndexes(text),
          ),
        ),
      ),
      vended: total(debug.getVendedRowCounts().events),
    };
  };
}

const rowsOf = (
  input: Pick<Input, 'fetch'>,
  req: FetchRequest,
): readonly Row[] =>
  [...input.fetch(req)].flatMap(node => (node === 'yield' ? [] : [node.row]));

const isWalk = (text: string) => text.includes(`% ${ROWS_PER_BEAT} = 0`);
const isByIndexes = (text: string) => text.includes(' IN (SELECT ');

const isSorted = ({plans}: Pick<Reading, 'plans'>) =>
  Object.values(plans).flat().includes('USE TEMP B-TREE FOR ORDER BY');

function compare(
  name: keyof Event,
  op: SimpleOperator,
  value: string | number | boolean | null | readonly string[],
): SimpleCondition {
  return {
    type: 'simple',
    left: {type: 'column', name},
    op,
    right: {type: 'literal', value},
  };
}

function and(...conditions: readonly Condition[]): Condition {
  return {type: 'and', conditions};
}

function or(...conditions: readonly Condition[]): Condition {
  return {type: 'or', conditions};
}

const ROWS = 10_000;

/**
 * In the order of `day`, every second row is of `common` and the last 60 are of
 * `late`. Of the 100 of `split` 30 come first and 70 right before `late`.
 */
const events = Array.from({length: ROWS}, (_, i): Event => {
  const isSplit = i < 30 || (i >= ROWS - 130 && i < ROWS - 60);
  return {
    id: String((i * 7919) % ROWS).padStart(5, '0'),
    owner: isSplit
      ? 'split'
      : i >= ROWS - 60
        ? 'late'
        : i % 2 === 0
          ? 'common'
          : 'other',
    gone: false,
    day: i,
    note: 'a note',
  };
});

const ofOwner = (owner: string) => events.filter(e => e.owner === owner);

// With so many rows for each owner, SQLite walks the order for any of them, and
// with so few it sorts the rows of any of them.
const MANY_PER_OWNER = ROWS;
const FEW_PER_OWNER = 2;

type Ask = {
  readonly filters?: Condition;
  readonly req: FetchRequest;
};

const asks: Readonly<Record<string, (owner: string) => Ask>> = {
  '=': owner => ({filters: compare('owner', '=', owner), req: {}}),
  'IN': owner => ({
    filters: compare('owner', 'IN', [owner, 'nobody']),
    req: {},
  }),
  'a join key': owner => ({req: {constraint: {owner}}}),
  'join keys': owner => ({
    req: {multiConstraints: [[{owner}, {owner: 'nobody'}]]},
  }),
  'a filter of the fetch': owner => ({
    req: {filter: compare('owner', '=', owner)},
  }),
};

const layouts: Readonly<Record<string, Indexes>> = {
  'of a column each': ownerAndDay,
  'led by a flag': {events_owner: '(gone, owner)', events_day: '(gone, day)'},
  'of which a flag leads the one of the order': {
    events_owner: '(owner)',
    events_day: '(gone, day)',
  },
  'of the rows with a flag': {
    events_owner: '(owner) WHERE "gone" = 0',
    events_day: '(day) WHERE "gone" = 0',
  },
  'of the rows with a note': {
    events_owner: '(owner) WHERE "note" IS NOT NULL',
    events_day: '(day) WHERE "note" IS NOT NULL',
  },
};

describe.each(Object.entries(layouts))('with indexes %s', (_, indexes) => {
  let manyPerOwner: Database;
  let fewPerOwner: Database;
  beforeAll(() => {
    manyPerOwner = createEvents(events, indexes, MANY_PER_OWNER);
    fewPerOwner = createEvents(events, indexes, FEW_PER_OWNER);
  });

  describe.each(Object.entries(asks))(
    'the first rows of an owner asked for by %s',
    (_, ask) => {
      const readerFor = (db: Database, owner: string) => {
        const {filters, req} = ask(owner);
        const read = reader(
          db,
          byDay,
          and(
            compare('gone', '=', false),
            compare('note', '=', 'a note'),
            ...(filters ? [filters] : []),
          ),
        );
        return (limit?: number) => read({...req, limit}, limit ?? 10);
      };

      test('do not take a walk past the whole table', () => {
        const read = readerFor(manyPerOwner, 'late');
        expect(read().visits).toBeGreaterThan(ROWS - 60);

        const {rows, visits} = read(10);
        expect(rows).toEqual(ofOwner('late').slice(0, 10));
        expect(visits).toBeLessThan(ROWS / 4);
      });

      test('do not take a sort of every row of the owner', () => {
        const read = readerFor(fewPerOwner, 'common');
        const all = read();
        expect(isSorted(all)).toBe(true);
        expect(all.visits).toBeGreaterThan(ofOwner('common').length);

        for (const limit of [2, 10]) {
          const reading = read(limit);
          expect(reading.rows).toEqual(ofOwner('common').slice(0, limit));
          expect(isSorted(reading)).toBe(false);
          expect(reading.visits).toBeLessThan(ROWS / 4);
        }
      });
    },
  );
});

test.each([
  ['split', MANY_PER_OWNER],
  ['split', FEW_PER_OWNER],
  ['common', MANY_PER_OWNER],
  ['common', FEW_PER_OWNER],
] as const)(
  'a reader gets the rows of %s wherever a walk ends, and past the limit, where SQLite expects %i of each owner',
  (owner, rowsPerOwner) => {
    const db = createEvents(events, ownerAndDay, rowsPerOwner);
    const read = reader(db, byDay, compare('owner', '=', owner));
    const expected = ofOwner(owner);
    for (const limit of [1, 5, 30, 1000]) {
      for (const count of [1, 31, 100, Infinity]) {
        const {rows, vended} = read({limit}, count);
        expect(rows, `${count} with a limit of ${limit}`).toEqual(
          expected.slice(0, count),
        );
        expect(vended).toBe(rows.length);
      }
    }
  },
);

test('what a fetch runs does not depend on the fetches before it', () => {
  for (const rowsPerOwner of [MANY_PER_OWNER, FEW_PER_OWNER]) {
    const db = createEvents(events, ownerAndDay, rowsPerOwner);
    const ofFirst = (owner: string) =>
      reader(db, byDay)({constraint: {owner}, limit: 20}, 50);
    const owners = ['late', 'common', 'nobody', 'split', 'late'];
    const read = reader(db, byDay);
    expect(
      owners.map(owner => read({constraint: {owner}, limit: 20}, 50)),
    ).toEqual(owners.map(ofFirst));
  }
});

test('a take tells the source its limit whenever it reads', () => {
  const db = createEvents(events, ownerAndDay, FEW_PER_OWNER);
  const source = sourceOf(db);
  const debug = new Debug(false);
  const take = new Take(
    source.connect(byDay, compare('owner', '=', 'common'), undefined, debug),
    new MemoryStorage(),
    5,
  );
  const output = {push: vi.fn(() => [])};
  take.setOutput(output);
  const expectNoSort = () => {
    const plans = debug.getSQLitePlans();
    expect(plans).not.toEqual({});
    expect(isSorted({plans})).toBe(false);
    debug.reset();
  };

  const common = ofOwner('common');
  expect(rowsOf(take, {})).toEqual(common.slice(0, 5));
  expectNoSort();

  const first = {...common[0], id: 'first', day: -1};
  consume(source.push(makeSourceChangeAdd(first)));
  expect(output.push).toHaveBeenCalledTimes(2);
  expectNoSort();

  expect(rowsOf(take, {})).toEqual([first, ...common.slice(0, 4)]);
  expectNoSort();
});

describe('a fetch runs the one SELECT that it runs without a limit', () => {
  const ofCommon = compare('owner', '=', 'common');
  const byID = compare('id', '=', '00000');
  type Shape = {
    readonly indexes: Indexes;
    readonly order?: Ordering;
    readonly filters?: Condition;
    readonly req?: FetchRequest;
  };
  const shapes: Readonly<Record<string, Shape>> = {
    'if no condition finds its rows': {indexes: ownerAndDay, order: byDay},
    'if it has no order': {indexes: ownerAndDay, filters: ofCommon},
    'if no index finds its rows': {
      indexes: {events_day: '(day)'},
      order: byDay,
      filters: ofCommon,
    },
    'if no index gives its order': {
      indexes: {events_owner: '(owner)'},
      order: byDay,
      filters: ofCommon,
    },
    'if one index does both': {
      indexes: {...ownerAndDay, events_both: '(owner, day)'},
      order: byDay,
      filters: ofCommon,
    },
    'if it finds one row by a unique key': {
      indexes: ownerAndDay,
      order: byDay,
      filters: byID,
    },
    'if it finds its rows by a list of unique keys': {
      indexes: ownerAndDay,
      order: byDay,
      filters: compare(
        'id',
        'IN',
        events.slice(0, 20).map(({id}) => id),
      ),
    },
    'if its conditions hold every column of its order': {
      indexes: ownerAndDay,
      order: [
        ['owner', 'asc'],
        ['id', 'asc'],
      ],
      filters: and(ofCommon, byID),
    },
    'if a partial index may not have all of its rows': {
      indexes: {...ownerAndDay, events_day: '(day) WHERE "gone" = 1'},
      order: byDay,
      filters: and(ofCommon, compare('gone', '=', false)),
    },
    'if several indexes find its rows': {
      indexes: ownerAndDay,
      order: byDay,
      filters: or(ofCommon, byID),
    },
    'if an index has the column of a condition only behind others': {
      indexes: {events_owner: '(gone, id, owner)', events_day: '(gone, day)'},
      order: byDay,
      filters: and(compare('gone', '=', false), ofCommon),
    },
    'if an index has a part of a join key alone': {
      indexes: ownerAndDay,
      order: byDay,
      req: {multiConstraints: [[{owner: 'common', note: 'a note'}]]},
    },
    'if SQLite walks a list whose first values are ahead of the start row': {
      indexes: {events_owner: '(owner, id)', events_day: '(day)'},
      order: [
        ['owner', 'asc'],
        ['id', 'asc'],
      ],
      filters: and(
        compare('owner', 'IN', ['common', 'other']),
        compare('day', '>=', 0),
      ),
      req: {start: {row: {...events[0], owner: 'common'}, basis: 'after'}},
    },
  };

  test.each(Object.entries(shapes))(
    '%s',
    (_, {indexes, order, filters, req = {}}) => {
      const db = createEvents(events.slice(0, 1000), indexes);
      const read = reader(db, order, filters);
      const limited = read({...req, limit: 10});
      expect(Object.keys(limited.plans)).toHaveLength(1);
      expect(limited).toEqual(read(req));
    },
  );

  // The protocol takes any number for the limit of a query.
  test.each([0, 1.5, -1, Infinity, NaN])('if its limit is %d', limit => {
    for (const rowsPerOwner of [MANY_PER_OWNER, FEW_PER_OWNER]) {
      const db = createEvents(events, ownerAndDay, rowsPerOwner);
      const read = reader(db, byDay, ofCommon);
      expect(read({limit})).toEqual(read({}));
    }
  });
});

test.each([
  // SQLite's own choice is asked first.
  ['sorts them by itself', FEW_PER_OWNER, ['events_owner (owner=?)']],
  [
    'walks the order by itself',
    900,
    ['events_day (gone=?)', 'events_note (note=?)', 'events_owner (owner=?)'],
  ],
] as const)(
  'rows are found by the index that has the fewest of them where SQLite %s',
  (_, rowsPerOwner, counted) => {
    const read = reader(
      createEvents(
        events,
        {
          events_owner: '(owner)',
          events_day: '(gone, day)',
          events_note: '(note)',
        },
        rowsPerOwner,
      ),
      byDay,
      and(
        compare('gone', '=', false),
        compare('note', '=', 'a note'),
        compare('owner', '=', 'nobody'),
      ),
    );
    expect(isSorted(read({}))).toBe(rowsPerOwner === FEW_PER_OWNER);
    expect(Object.values(read({limit: 10}).plans)).toEqual([
      ...counted.map(index => [`SEARCH events USING COVERING INDEX ${index}`]),
      [
        'SEARCH events USING INDEX events_owner (owner=?)',
        'USE TEMP B-TREE FOR ORDER BY',
      ],
    ]);
  },
);

describe.each([
  ['finds the rows by the one', FEW_PER_OWNER],
  ['finds the rows by the other', MANY_PER_OWNER],
])(
  'of two conditions with an index each, where SQLite %s,',
  (_, rowsPerOwner) => {
    // `common` has half of the rows, and one in 500 has the rare note.
    const noted = events.map((event, i) => ({
      ...event,
      note: i % 500 === 100 ? 'rare' : 'a note',
    }));
    const db = createEvents(
      noted,
      {...ownerAndDay, events_note: '(note)'},
      rowsPerOwner,
    );

    test.each([
      ['common', 'rare'],
      ['late', 'a note'],
    ])('the rarer value finds the rows of %s with %s', (owner, note) => {
      const read = reader(
        db,
        byDay,
        and(compare('owner', '=', owner), compare('note', '=', note)),
      );
      const {rows, visits} = read({limit: 10}, 10);
      expect(rows).toEqual(
        noted.filter(e => e.owner === owner && e.note === note).slice(0, 10),
      );
      expect(visits).toBeLessThan(ROWS / 4);
    });
  },
);

describe.each(['sampled', MANY_PER_OWNER] as const)(
  'few rows are found beside a value that many have, where SQLite expects %s rows of an owner,',
  rowsPerOwner => {
    // `common` has half of the rows, and five of the ten that are rare, which are
    // near the end.
    const noted = events.map((event, i) => ({
      ...event,
      owner: i % 2 === 0 ? 'common' : `owner ${i}`,
      note: i >= ROWS - 20 && i < ROWS - 10 ? 'rare' : `note ${i}`,
    }));
    const isRare = compare('note', '=', 'rare');
    const {id} = noted[ROWS - 16];
    const conditions: Readonly<Record<string, Condition>> = {
      'a list': compare('note', 'IN', ['rare', 'nothing']),
      'an or of two values': or(isRare, compare('note', '=', 'nothing')),
      'an or of two columns': or(isRare, compare('id', '=', id)),
      'the beginning of a pattern': compare('note', 'LIKE', 'rar%'),
      'the beginnings of two patterns': or(
        compare('note', 'LIKE', 'rar%'),
        compare('id', 'LIKE', `${id}%`),
      ),
    };

    test.each(Object.entries(conditions))('by %s', (_, condition) => {
      const read = reader(
        createEvents(
          noted,
          {...ownerAndDay, events_note: '(note)'},
          rowsPerOwner,
        ),
        byDay,
        and(compare('owner', '=', 'common'), condition),
      );
      const {rows, visits} = read({limit: 10});
      expect(rows).toEqual(
        noted.filter(e => e.owner === 'common' && e.note === 'rare'),
      );
      expect(visits).toBeLessThan(ROWS / 4);
    });
  },
);

test('a pattern that every row begins as does not keep a page from being found at once', () => {
  const read = reader(
    createEvents(
      events,
      {...ownerAndDay, events_note: '(note)'},
      FEW_PER_OWNER,
    ),
    byDay,
    and(compare('owner', '=', 'common'), compare('note', 'LIKE', 'a n%')),
  );
  const reading = read({limit: 10}, 10);
  expect(reading.rows).toEqual(ofOwner('common').slice(0, 10));
  expect(isSorted(reading)).toBe(false);
  expect(reading.visits).toBeLessThan(ROWS / 4);
});

test.each(['sampled', undefined] as const)(
  'the few rows that are not NULL find them, where statistics are %s',
  statistics => {
    const few = events.map((event, i) => ({
      ...event,
      note: i < ROWS - 20 ? null : 'a note',
    }));
    const read = reader(
      createEvents(few, {...ownerAndDay, events_note: '(note)'}, statistics),
      byDay,
      and(compare('owner', '=', 'common'), compare('note', 'IS NOT', null)),
    );
    const {rows, visits} = read({limit: 10}, 10);
    expect(rows).toEqual(
      few.filter(e => e.owner === 'common' && e.note !== null).slice(0, 10),
    );
    expect(visits).toBeLessThan(ROWS / 4);
  },
);

describe.each([
  // Half of the table is ahead of the values.
  ['asc', ['other', 'split']],
  ['desc', ['common', 'late']],
] as const)(
  'of an order that is %s, only the values that are asked of its first column are passed',
  (direction, owners) => {
    // The last rows of `other` in the one order, and of `common` in the other,
    // have the rare note.
    const noted = events.map(event => {
      const {id, owner} = event;
      const isLast =
        (owner === 'other' && Number(id) >= ROWS - 40) ||
        (owner === 'common' && Number(id) < 40);
      return {...event, note: isLast ? 'rare' : 'a note'};
    });
    const db = createEvents(noted, {
      events_owner: '(owner, id)',
      events_note: '(note)',
    });
    const isOneOf = or(...owners.map(owner => compare('owner', '=', owner)));

    test.each([
      ['a list', 'a note', compare('owner', 'IN', owners)],
      ['a list', 'rare', compare('owner', 'IN', owners)],
      ['an or', 'a note', isOneOf],
      ['an or', 'rare', isOneOf],
    ] as const)('by %s, beside %s', (_, note, ofOwners) => {
      const read = reader(
        db,
        [
          ['owner', direction],
          ['id', direction],
        ],
        and(ofOwners, compare('note', '=', note)),
      );
      const {rows, visits} = read({limit: 10}, 10);
      expect(rows).toHaveLength(10);
      expect(rows).toEqual(read({}).rows.slice(0, 10));
      expect(visits).toBeLessThan(ROWS / 5);
    });
  },
);

test.each<[string, Condition | undefined, Omit<FetchRequest, 'limit'>]>([
  [
    'a start row',
    undefined,
    {start: {row: events[ROWS - 300], basis: 'after'}},
  ],
  ['a range', compare('day', '>', ROWS - 300), {}],
])(
  '%s bounds the rows that an index finds for each of two owners',
  (_, range, req) => {
    const read = reader(
      createEvents(
        events,
        {events_owner: '(owner, day)', events_day: '(day)'},
        MANY_PER_OWNER,
      ),
      byDay,
      and(
        compare('owner', 'IN', ['common', 'other']),
        ...(range ? [range] : []),
      ),
    );
    expect(isSorted(read(req))).toBe(false);
    // They are fewer than a page, so they are sorted at once.
    const reading = read({...req, limit: 1000});
    expect(reading.rows).toEqual(
      events
        .slice(ROWS - 299)
        .filter(({owner}) => owner === 'common' || owner === 'other'),
    );
    expect(isSorted(reading)).toBe(true);
    expect(reading.visits).toBeLessThan(ROWS / 10);
  },
);

describe('a walk of the order', () => {
  const noted = events.map((event, i) => ({
    ...event,
    note: i % 2 === 0 ? 'a note' : `note ${i}`,
  }));
  const isNoted = compare('note', '=', 'a note');

  test('ends before the closer of two bounds on one side of its first column', () => {
    const read = reader(
      createEvents(noted, {events_day: '(day, id)', events_note: '(note)'}),
      byDay,
      and(isNoted, compare('day', '>=', 0), compare('day', '>=', ROWS - 100)),
    );
    walked = {byRows: 3 * ROWS_PER_BEAT, byIndexes: 0};
    const {rows, walked: passed} = read({limit: 10});
    expect(rows).toEqual(
      noted.slice(ROWS - 100).filter(({note}) => note === 'a note'),
    );
    expect(passed).toBeGreaterThan(0);
    expect(passed).toBeLessThan(ROWS / 10);
  });

  test.each<[string, Ordering, Condition, Omit<FetchRequest, 'limit'>]>([
    [
      'at the start row and not at the first value of a list',
      [
        ['owner', 'desc'],
        ['id', 'desc'],
      ],
      compare('owner', 'IN', ['common', 'other']),
      {
        start: {
          row: {...events[0], owner: 'common', id: '09900'},
          basis: 'after',
        },
      },
    ],
    [
      'at a range and not at the first value that is not NULL',
      byDay,
      and(compare('day', 'IS NOT', null), compare('day', '>=', ROWS / 2)),
      {},
    ],
  ])('starts %s', (_, order, condition, req) => {
    const read = reader(
      createEvents(noted, {
        events_owner: '(owner, id)',
        events_day: '(day, id)',
        events_note: '(note)',
      }),
      order,
      and(isNoted, condition),
    );
    const all = read(req);
    expect(isSorted(all)).toBe(true);
    walked = {byRows: 3 * ROWS_PER_BEAT, byIndexes: 0};
    const reading = read({...req, limit: 10}, 10);
    expect(reading.rows).toHaveLength(10);
    expect(reading.rows).toEqual(all.rows.slice(0, 10));
    expect(isSorted(reading)).toBe(false);
  });

  test('is not sorted for a value for which SQLite, which has samples, would', () => {
    const halves = events.map((event, i) => ({
      ...event,
      owner: i % 3 === 0 ? `owner ${i % 400}` : 'common',
      note: i < ROWS / 2 && i % 3 > 0 ? 'early' : 'late',
    }));
    const read = reader(
      createEvents(
        halves,
        {
          events_both: '(owner, note)',
          events_day: '(day)',
          events_note: '(note, id)',
        },
        'sampled',
      ),
      [
        ['note', 'asc'],
        ['id', 'asc'],
      ],
      and(compare('note', '>=', 'late'), compare('day', '>=', 0)),
    );
    const all = read({});
    expect(isSorted(all)).toBe(true);
    walked = {byRows: 3 * ROWS_PER_BEAT, byIndexes: 0};
    const reading = read({limit: 10}, 10);
    expect(reading.rows).toEqual(all.rows.slice(0, 10));
    expect(isSorted(reading)).toBe(false);
  });
});

describe('a column that two conditions compare', () => {
  const isOneOf = (...owners: readonly string[]) =>
    compare('owner', 'IN', owners);
  const ofCommon = compare('owner', '=', 'common');
  const flagged = {events_owner: '(gone, owner)', events_day: '(gone, day)'};
  const readerOf = (
    rowsPerOwner: number | 'sampled',
    ...filters: readonly Condition[]
  ) =>
    reader(
      createEvents(events, flagged, rowsPerOwner),
      byDay,
      and(compare('gone', '=', false), ...filters),
    );

  test.each<[string, readonly Condition[], FetchRequest]>([
    ['the filter', [ofCommon, isOneOf('late', 'split')], {}],
    [
      'the key of a join',
      [isOneOf('late', 'split')],
      {constraint: {owner: 'common'}},
    ],
    [
      'the filter, and the keys of a join have not,',
      [ofCommon],
      {multiConstraints: [[{owner: 'late'}, {owner: 'split'}]]},
    ],
  ])(
    'is not looked for if a value of %s is not in the other list',
    (_, filters, req) => {
      for (const rowsPerOwner of [MANY_PER_OWNER, FEW_PER_OWNER]) {
        const read = readerOf(rowsPerOwner, ...filters);
        const limited = read({...req, limit: 10});
        expect(limited).toEqual(read(req));
        expect(limited).toMatchObject({rows: [], visits: 0});
      }
    },
  );

  test('is not looked for if a condition of no column is not met', () => {
    for (const rowsPerOwner of [MANY_PER_OWNER, FEW_PER_OWNER]) {
      const readAs = (role: string) =>
        readerOf(rowsPerOwner, ofCommon, {
          type: 'simple',
          left: {type: 'literal', value: role},
          op: '=',
          right: {type: 'literal', value: 'admin'},
        });
      const limited = readAs('guest')({limit: 10});
      expect(limited).toEqual(readAs('guest')({}));
      expect(limited).toMatchObject({rows: [], visits: 0});

      const reading = readAs('admin')({limit: 10}, 10);
      expect(reading.rows).toEqual(ofOwner('common').slice(0, 10));
      expect(reading.visits).toBeLessThan(ROWS / 4);
    }
  });

  test('is read in several ways if its one value is in the list', () => {
    const read = readerOf(FEW_PER_OWNER, ofCommon, isOneOf('common', 'late'));
    const reading = read({limit: 10}, 10);
    expect(reading.rows).toEqual(ofOwner('common').slice(0, 10));
    expect(isSorted(reading)).toBe(false);
    expect(reading.visits).toBeLessThan(ROWS / 4);
  });

  test('is read in several ways if the start row gives the closer of two bounds', () => {
    const read = readerOf('sampled', ofCommon, compare('day', '>', 100));
    const start: Start = {row: events[ROWS / 2], basis: 'after'};
    const reading = read({start, limit: 10}, 10);
    expect(reading.rows).toEqual(
      ofOwner('common')
        .filter(({day}) => Number(day) > ROWS / 2)
        .slice(0, 10),
    );
    // Each index counts the rows that it finds before the walk.
    expect(Object.keys(reading.plans)).toHaveLength(3);
  });

  test('is looked for by the shorter of two lists', () => {
    const read = readerOf(
      FEW_PER_OWNER,
      isOneOf('common', 'other', 'late'),
      isOneOf('split', 'late'),
    );
    const {rows, visits} = read({limit: 10}, 10);
    expect(rows).toEqual(ofOwner('late').slice(0, 10));
    expect(visits).toBeLessThan(ROWS / 10);
  });

  test.each<[string, readonly Condition[]]>([
    ['lists', [isOneOf('common', 'other'), isOneOf('split', 'late', 'other')]],
    [
      'bounds on one side',
      [ofCommon, compare('day', '>', 100), compare('day', '>', ROWS / 2)],
    ],
  ])(
    'is left to SQLite if its samples tell which of two %s has fewer rows',
    (_, filters) => {
      const read = readerOf('sampled', ...filters);
      expect(read({limit: 10})).toEqual(read({}));
    },
  );
});

test('a count passes no more entries than it counts', () => {
  const noted = events.map((event, i) => ({
    ...event,
    note: i < 100 ? `rare ${i}` : `note ${i}`,
  }));
  const read = reader(
    createEvents(noted, {...ownerAndDay, events_note: '(note)'}, FEW_PER_OWNER),
    byDay,
    and(
      compare('owner', '=', 'common'),
      compare('note', 'IS NOT', null),
      compare('note', 'ILIKE', '%RARE%'),
    ),
  );
  const {rows, visits} = read({limit: 10}, 10);
  expect(rows).toEqual(
    noted
      .filter(e => e.owner === 'common' && e.note.startsWith('rare'))
      .slice(0, 10),
  );
  expect(visits).toBeLessThan(ROWS / 4);
});

test('a page is found in an order whose first column has one value', () => {
  const read = reader(
    createEvents(events, ownerAndDay, FEW_PER_OWNER),
    [['owner', 'asc'], ...byDay],
    compare('owner', '=', 'common'),
  );
  expect(read({}).visits).toBeGreaterThan(ofOwner('common').length);
  const {rows, visits} = read({limit: 10}, 10);
  expect(rows).toEqual(ofOwner('common').slice(0, 10));
  expect(visits).toBeLessThan(ROWS / 4);
});

test('a walk goes on for a value that SQLite, which has samples, would walk for', () => {
  const noted = events.map((event, i) => ({
    ...event,
    owner: i % 20 === 0 ? 'other' : 'common',
    note: i > ROWS / 4 ? 'late' : 'early',
  }));
  const read = reader(
    createEvents(noted, ownerAndDay, 'sampled'),
    byDay,
    and(compare('owner', '=', 'common'), compare('note', '=', 'late')),
  );
  const all = read({}, 10);
  expect(isSorted(all)).toBe(false);
  const reading = read({limit: 10}, 10);
  expect(reading.rows).toEqual(all.rows);
  // The rows are counted as the walk goes on.
  expect(Object.keys(reading.plans)).toHaveLength(2);
  expect(reading.visits).toBeLessThan(3 * all.visits);
});

test('rows that SQLite, which has samples, finds in the order are left to it', () => {
  const noted = events.map((event, i) => ({
    ...event,
    note: i >= ROWS / 2 && i % 5 === 0 ? 'seldom' : 'a note',
  }));
  const read = reader(
    createEvents(
      noted,
      {
        events_owner: '(gone)',
        events_note: '(note, day)',
        events_both: '(owner, day)',
      },
      'sampled',
    ),
    byDay,
    and(
      compare('gone', '=', false),
      compare('owner', '=', 'common'),
      compare('note', '=', 'seldom'),
    ),
  );
  const all = read({}, 10);
  expect(isSorted(all)).toBe(false);
  const reading = read({limit: 10}, 10);
  expect(reading.rows).toEqual(all.rows);
  // Each index counts as many rows as the walk needs, and no more after it.
  expect(reading.visits).toBeLessThan(ROWS / 4);
});

test('the index of the order finds no rows by the start row alone', () => {
  const read = reader(
    createEvents(events, ownerAndDay, FEW_PER_OWNER),
    byDay,
    compare('owner', '=', 'common'),
  );
  const {plans} = read(
    {start: {row: events[ROWS / 2], basis: 'after'}, limit: 10},
    10,
  );
  const counted = Object.entries(plans).flatMap(([text, plan]) =>
    text.startsWith('SELECT 1 ') ? plan : [],
  );
  expect(counted).toEqual([
    'SEARCH events USING COVERING INDEX events_owner (owner=?)',
  ]);
});

test('of two indexes of one column, the one with fewer rows finds them', () => {
  // One in 100 of the rows of `common` is gone.
  const few = events.map((event, i) => ({...event, gone: i % 200 === 100}));
  const read = reader(
    createEvents(
      few,
      // SQLite lists the latest index first.
      {events_note: '(owner) WHERE "gone" = 1', ...ownerAndDay},
      MANY_PER_OWNER,
    ),
    byDay,
    and(compare('gone', '=', true), compare('owner', '=', 'common')),
  );
  const {rows, plans} = read({limit: 100});
  expect(rows).toEqual(few.filter(e => e.gone && e.owner === 'common'));
  expect(Object.values(plans).flat()).toContain(
    'SEARCH events USING INDEX events_note (owner=?)',
  );
});

test('rows are read in order by an index that gives it and has the fewest of them', () => {
  const noted = events.map((event, i) => ({
    ...event,
    note: i % 10 === 0 ? 'seldom' : 'a note',
  }));
  const read = reader(
    createEvents(
      noted,
      {
        events_owner: '(gone, owner)',
        events_day: '(gone, day)',
        events_note: '(note, day)',
      },
      FEW_PER_OWNER,
    ),
    byDay,
    and(
      compare('gone', '=', false),
      compare('owner', '=', 'late'),
      compare('note', '=', 'seldom'),
    ),
  );
  expect(isSorted(read({}))).toBe(true);
  const reading = read({limit: 100});
  expect(reading.rows).toEqual(
    noted.filter(e => e.owner === 'late' && e.note === 'seldom'),
  );
  expect(reading.visits).toBeLessThan(ROWS / 4);
});

test.each([
  ['sampled', {}],
  [undefined, {}],
  // By which SQLite counts them, since it is the smaller one.
  ['sampled', {events_owner: '(owner)'}],
  [undefined, {events_owner: '(owner)'}],
] as const)(
  'few rows are read in order to their end, although many have the other value, where statistics are %s, with %o too',
  (statistics, more) => {
    // One in 25 is of `few`, of which only the last has the note of half of the
    // rest. The others have a note each, so SQLite expects few rows of any.
    const noted = events.map((event, i) => {
      const isFew = i % 25 === 0;
      return {
        ...event,
        owner: isFew ? 'few' : 'common',
        note: (isFew ? i >= ROWS - 25 : i % 2 === 0) ? 'the note' : `note ${i}`,
      };
    });
    const read = reader(
      createEvents(
        noted,
        {events_both: '(owner, day)', events_note: '(note)', ...more},
        statistics,
      ),
      byDay,
      and(compare('owner', '=', 'few'), compare('note', '=', 'the note')),
    );
    const {rows, visits} = read({limit: 10});
    expect(rows).toEqual([noted[ROWS - 25]]);
    expect(visits).toBeLessThan(ROWS / 4);
  },
);

test('a walk by the indexes ends if the rows that it reads do not match', () => {
  // The first half of the order is of `common`, whose rare note is at its end.
  const halves = events.map((event, i) => ({
    ...event,
    owner: i < ROWS / 2 ? 'common' : 'other',
    note: i > ROWS / 2 - 30 ? 'rare' : 'a note',
  }));
  const read = reader(
    createEvents(halves, ownerAndDay, FEW_PER_OWNER),
    byDay,
    and(compare('owner', '=', 'common'), compare('note', '=', 'rare')),
  );
  const all = read({});
  const {rows, visits} = read({limit: 10}, 10);
  expect(rows).toEqual(all.rows.slice(0, 10));
  // The walk finds all rows of the owner before it reads the first.
  expect(visits).toBeLessThan(3 * all.visits);
});

test('rows that SQLite sorts because it has samples of them are not walked to', () => {
  // Each note has one owner, but for the first, of which another has the last.
  const noted = events.map((event, i) => ({
    ...event,
    owner: i >= 940 && i < 1000 ? 'late' : 'common',
    note: `note ${Math.floor(i / 1000)}`,
  }));
  const read = reader(
    createEvents(
      noted,
      {events_owner: '(note, owner)', events_day: '(note, day)'},
      'sampled',
    ),
    byDay,
    compare('note', '=', 'note 0'),
  );
  const ofOwner = (owner: string, limit?: number) =>
    read({constraint: {owner}, limit}, limit);
  expect(isSorted(ofOwner('common'))).toBe(false);
  expect(isSorted(ofOwner('common', 10))).toBe(false);

  const all = ofOwner('late');
  expect(isSorted(all)).toBe(true);
  const {rows, visits} = ofOwner('late', 10);
  expect(rows).toEqual(all.rows.slice(0, 10));
  // They are counted first.
  expect(visits).toBeLessThan(2 * all.visits);
});

test('the sort goes on after a walk that started among rows that tie', () => {
  const tied = events.map((event, i) => ({...event, day: Math.floor(i / 10)}));
  const read = reader(
    createEvents(tied, ownerAndDay, MANY_PER_OWNER),
    byDay,
    compare('owner', '=', 'split'),
  );
  const split = tied
    .filter(({owner}) => owner === 'split')
    .toSorted((a, b) => a.day - b.day || (a.id < b.id ? -1 : 1));
  for (const reverse of [false, true]) {
    const rows = reverse ? split.toReversed() : split;
    for (const [basis, first] of [
      ['at', 15],
      ['after', 16],
    ] as const) {
      const start = {row: rows[15], basis};
      const reading = read({start, reverse, limit: 30});
      expect(reading.rows).toEqual(rows.slice(first));
      expect(isSorted(reading)).toBe(true);
      // The count, both walks and the sort, and a count and a sort for the days
      // that are NULL.
      expect(Object.keys(reading.plans)).toHaveLength(reverse ? 6 : 4);
    }
  }
});

test('each SELECT of a fetch is one use of the indexes it reads, and so is the count', () => {
  const read = reader(createEvents(events, ownerAndDay, MANY_PER_OWNER), byDay);
  takeIndexUsage();
  const {plans} = read({constraint: {owner: 'late'}, limit: 50});
  // The count, both walks and the sort.
  expect(Object.keys(plans)).toHaveLength(4);
  expect(Object.fromEntries(takeIndexUsage())).toEqual({
    events_owner: 3,
    events_day: 2,
  });
});

test('SQLite plans a SELECT once, whatever values it is fetched with', () => {
  const db = createEvents(events, ownerAndDay, FEW_PER_OWNER);
  const source = sourceOf(db);
  const prepare = vi.spyOn(db, 'prepare');
  const prepared = (owner: string) => {
    prepare.mockClear();
    const input = source.connect(byDay);
    expect(rowsOf(input, {constraint: {owner}, limit: 10})).toEqual(
      ofOwner(owner),
    );
    input.destroy();
    return prepare.mock.calls.length;
  };
  expect(prepared('late')).toBeGreaterThan(2);
  // Its rows are looked for by two walks, which those of `late` were not.
  expect(prepared('common')).toBe(2);
  for (const owner of ['common', 'late', 'nobody']) {
    expect(prepared(owner)).toBe(0);
  }
});

test('SQLite plans no SELECT by an index that seeks by less than another one', () => {
  const planned = (events_day: string) => {
    const db = createEvents(
      events,
      {events_owner: '(gone, owner)', events_day},
      FEW_PER_OWNER,
    );
    const read = reader(
      db,
      byDay,
      and(compare('gone', '=', false), compare('owner', '=', 'late')),
    );
    const prepare = vi.spyOn(db, 'prepare');
    expect(read({limit: 10}, 10).rows).toEqual(ofOwner('late').slice(0, 10));
    return prepare.mock.calls.length;
  };
  expect(planned('(gone, day)')).toBe(planned('(day)'));
});

test('the SELECTs of a fetch without a limit', () => {
  const db = createEvents(events.slice(0, 1000), ownerAndDay);
  const filters = and(compare('gone', '=', false), compare('note', 'IS', null));
  const {plans} = reader(
    db,
    [
      ['day', 'desc'],
      ['id', 'desc'],
    ],
    filters,
  )({
    constraint: {owner: 'common'},
    start: {row: events[500], basis: 'after'},
  });
  expect(Object.keys(plans)).toEqual([
    `SELECT "id","owner","gone","day","note" FROM "events" WHERE "owner" = ? AND ("day" <= ? AND (("day" < ?) OR ("day" IS ? AND "id" < ?))) AND ("gone" = ? AND "note" IS NULL) ORDER BY "day" desc, "id" desc`,
    `SELECT "id","owner","gone","day","note" FROM "events" WHERE "owner" = ? AND "day" IS NULL AND ("gone" = ? AND "note" IS NULL) ORDER BY "day" desc, "id" desc`,
  ]);
});

describe('the rowid, by which a walk skips rows,', () => {
  const firstOfCommon = (db: Database) => {
    const read = reader(db, byDay, compare('owner', '=', 'common'));
    const reading = read({limit: 10}, 10);
    expect(reading.rows).toEqual(ofOwner('common').slice(0, 10));
    return reading;
  };

  test('may have one of its names taken by a column', () => {
    const db = createEvents(events, ownerAndDay, FEW_PER_OWNER, ', RowID TEXT');
    expect(isSorted(firstOfCommon(db))).toBe(false);
  });

  test('may have all of its names taken by columns', () => {
    const db = createEvents(
      events,
      ownerAndDay,
      FEW_PER_OWNER,
      ', rowid TEXT, _rowid_ TEXT, oid TEXT',
    );
    expect(isSorted(firstOfCommon(db))).toBe(true);
  });

  test('may not be there', () => {
    const db = new Database(createSilentLogContext(), ':memory:');
    db.exec(`
      CREATE TABLE events (id TEXT, owner TEXT, gone INTEGER, day INTEGER, note TEXT, PRIMARY KEY (id)) WITHOUT ROWID;
      CREATE INDEX events_owner ON events (owner);
      CREATE INDEX events_day ON events (day);
    `);
    const insert = db.prepare('INSERT INTO events VALUES (?, ?, 0, ?, ?)');
    for (const {id, owner, day, note} of events) {
      insert.run(id, owner, day, note);
    }
    expect(Object.keys(firstOfCommon(db).plans)).toHaveLength(1);
  });
});

test('a row that a walk passes cannot fail the fetch', () => {
  const db = createEvents(events, ownerAndDay, MANY_PER_OWNER);
  db.exec(
    `UPDATE events SET day = -9007199254740993 - rowid WHERE owner = 'other'`,
  );
  const read = reader(db, byDay);
  expect(() => read({constraint: {owner: 'other'}, limit: 100})).toThrow(
    UnsupportedValueError,
  );
  expect(read({constraint: {owner: 'late'}, limit: 100}).rows).toEqual(
    ofOwner('late'),
  );
});

test('no statement stays open wherever the reader stops', () => {
  for (const rowsPerOwner of [MANY_PER_OWNER, FEW_PER_OWNER]) {
    const db = createEvents(events, ownerAndDay, rowsPerOwner);
    // SQLite drops no table while a statement is open.
    const drop = () => db.exec('CREATE TABLE t (a); DROP TABLE t');
    const nodes = sourceOf(db)
      .connect(byDay, compare('owner', '=', 'split'))
      .fetch({limit: 50})
      [Symbol.iterator]();
    nodes.next();
    expect(drop).toThrow();
    nodes.return?.();

    const read = reader(db, byDay);
    for (const owner of ['split', 'late', 'common', 'nobody']) {
      for (const count of [1, 30, 31, 60, Infinity]) {
        read({constraint: {owner}, limit: 50}, count);
        expect(drop).not.toThrow();
      }
    }
  }
});

test('a fetch reads one snapshot, in a transaction or not', () => {
  // So many rows tie that a walk reads to the end of the table and keeps the
  // first of them only.
  const tied = events
    .slice(0, 3_000)
    .map(event => ({...event, owner: 'common', day: 0}))
    .toSorted((a, b) => (a.id < b.id ? -1 : 1));
  walked = {byRows: Infinity, byIndexes: 0};
  const folder = mkdtempSync(join(tmpdir(), 'limited-fetch-'));
  onTestFinished(() => rmSync(folder, {recursive: true}));
  for (const isInTransaction of [false, true]) {
    const path = join(folder, `${isInTransaction}.db`);
    createEvents(tied, ownerAndDay, MANY_PER_OWNER).exec(
      `VACUUM INTO '${path}'`,
    );
    using db = new Database(createSilentLogContext(), path);
    db.pragma('journal_mode = WAL');
    using other = new Database(createSilentLogContext(), path);
    if (isInTransaction) {
      db.exec('BEGIN');
    }
    const input = sourceOf(db).connect(byDay);
    const rows: Row[] = [];
    for (const node of input.fetch({
      constraint: {owner: 'common'},
      limit: 1,
    })) {
      if (node !== 'yield' && rows.push(node.row) === 500) {
        other.exec(`DELETE FROM events WHERE id < '01000'`);
      }
    }
    expect(rows).toEqual(tied);
  }
});

test('a walk that is given up is not logged with the time of what follows it', () => {
  const sink = new TestLogSink();
  const db = createEvents(
    events,
    ownerAndDay,
    MANY_PER_OWNER,
    '',
    new LogContext('warn', undefined, sink),
  );
  const input = sourceOf(db).connect(byDay);
  sink.messages.length = 0;
  // Of such lines only so many are logged in a minute.
  let now = performance.now() + 60_000;
  vi.spyOn(performance, 'now').mockImplementation(() => now);
  for (const _ of input.fetch({constraint: {owner: 'late'}, limit: 50})) {
    now += 1_000;
  }
  expect(sink.messages.map(([, context]) => context?.sql)).toEqual([
    expect.not.stringContaining(`% ${ROWS_PER_BEAT} = 0`),
  ]);
});

test('two fetches of one shape that are read in turns each get their rows', () => {
  const db = createEvents(events, ownerAndDay, MANY_PER_OWNER);
  const input = sourceOf(db).connect(byDay, undefined);
  const owners = ['split', 'late'] as const;
  const fetches = owners.map(owner => ({
    nodes: input.fetch({constraint: {owner}, limit: 50})[Symbol.iterator](),
    rows: [] as Row[],
  }));
  for (let i = 0; i < 2 * ROWS; i++) {
    const {nodes, rows} = fetches[i % 2];
    const {done, value} = nodes.next();
    if (!done && value !== 'yield') {
      rows.push(value.row);
    }
  }
  expect(fetches.map(({rows}) => rows)).toEqual(owners.map(ofOwner));
});

test('a limited fetch gives the rows that a memory source gives', () => {
  const orNull = <T>(arbitrary: fc.Arbitrary<T>) =>
    fc.option(arbitrary, {nil: null});
  const orNone = <T>(arbitrary: fc.Arbitrary<T>) =>
    fc.option(arbitrary, {nil: undefined});

  const owner = fc.constantFrom('a', 'b', 'nobody');
  // So few that many rows tie.
  const day = fc.integer({min: 0, max: 6});
  const event = fc.record({
    owner: orNull(owner),
    gone: fc.boolean(),
    day: orNull(day),
    note: orNull(fc.constantFrom('x', 'y')),
  });
  const withIDs = (drawn: readonly Omit<Event, 'id'>[], prefix: string) =>
    drawn.map((row, i): Event => ({
      ...row,
      id: `${prefix}${(i * 7) % 11}-${i}`,
    }));

  const indexes: fc.Arbitrary<Indexes> = fc.record(
    {
      events_owner: fc.constantFrom(
        '(owner)',
        '(owner, note)',
        '(gone, owner)',
        '(owner) WHERE "gone" = 0',
      ),
      events_day: fc.constantFrom(
        '(day)',
        '(day DESC)',
        '(day, id)',
        '(gone, day)',
        '(owner, day)',
        '(day) WHERE "gone" = 0',
      ),
      events_note: fc.constantFrom('(note)', '(note, day)', '(note, owner)'),
    },
    {requiredKeys: ['events_owner', 'events_day']},
  );
  const direction = fc.constantFrom<OrderPart[1]>('asc', 'desc');
  const order = fc
    .tuple(
      fc.constantFrom<readonly (keyof Event)[]>(
        ['day'],
        ['day', 'gone'],
        ['gone', 'day'],
        ['owner'],
        [],
      ),
      fc.tuple(direction, direction, direction),
    )
    .map(([fields, directions]) =>
      [...fields, 'id'].map((field, i): OrderPart => [field, directions[i]]),
    );
  const owners = fc.uniqueArray(owner, {minLength: 1, maxLength: 2});
  const ask: fc.Arbitrary<Ask> = fc.oneof(
    owner.map(owner => ({req: {constraint: {owner}}})),
    owners.map(list => ({
      req: {multiConstraints: [list.map(owner => ({owner}))]},
    })),
    owners.map(list => ({req: {filter: compare('owner', 'IN', list)}})),
    owner.map(owner => ({filters: compare('owner', '=', owner), req: {}})),
  );
  const condition = fc.oneof(
    fc.boolean().map(value => compare('gone', '=', value)),
    fc.constant(compare('note', 'IS', null)),
    fc.constant(compare('note', '=', 'x')),
    fc.constant(compare('note', 'ILIKE', 'X')),
    fc.constant(compare('note', 'LIKE', 'x%')),
    fc.constant(compare('note', 'IS NOT', null)),
    fc.constant(compare('owner', 'IN', ['b', 'a'])),
    fc.constant(or(compare('note', '=', 'x'), compare('note', '=', 'y'))),
    fc
      .tuple(fc.constantFrom<OrderOps>('<', '<=', '>', '>='), day)
      .map(([op, value]) => compare('day', op, value)),
    fc.constant(or(compare('note', '=', 'x'), compare('owner', '=', 'b'))),
  );
  const step = fc.record({
    ask,
    conditions: fc.array(condition, {maxLength: 2}),
    order,
    reverse: fc.boolean(),
    startAt: fc.nat(),
    basis: fc.constantFrom<Start['basis']>('at', 'after'),
    limit: fc.integer({min: 1, max: 60}),
    walked: orNone(
      fc.record({byRows: fc.nat({max: 60}), byIndexes: fc.nat({max: 60})}),
    ),
    added: orNone(event),
    removedAt: orNone(fc.nat()),
  });

  // How many fetches were read by each way, and sorted after a walk.
  const ways = {byRows: 0, byIndexes: 0, sorted: 0};
  const countWays = (plans: Reading['plans']) => {
    const walks = Object.keys(plans).filter(isWalk);
    const byIndexes = walks.filter(isByIndexes);
    ways.byRows += Number(walks.length > byIndexes.length);
    ways.byIndexes += Number(byIndexes.length > 0);
    ways.sorted += Number(walks.length > 0 && isSorted({plans}));
  };

  fc.assert(
    fc.property(
      fc.array(event, {minLength: 1, maxLength: 400, size: 'max'}),
      indexes,
      fc.constantFrom<number | 'sampled'>(1, 300, 'sampled'),
      fc.boolean(),
      fc.array(step, {minLength: 1, maxLength: 6}),
      (drawn, indexes, rowsPerOwner, deferWrites, steps) => {
        const rows = withIDs(drawn, '');
        const db = createEvents(rows, indexes, rowsPerOwner);
        const source = sourceOf(db, deferWrites);
        const memory = new MemorySource('events', columns, ['id']);
        for (const row of rows) {
          consume(memory.push(makeSourceChangeAdd(row)));
        }
        for (const [i, step] of steps.entries()) {
          const {ask, conditions, order, reverse, limit} = step;
          walked = step.walked;
          const filters = and(
            ...(ask.filters ? [ask.filters] : []),
            ...conditions,
          );
          const debug = new Debug(false);
          const limited = source.connect(order, filters, undefined, debug);
          const expected = memory.connect(order, filters);
          const req = {...ask.req, reverse};
          const all = rowsOf(expected, req);
          expect(rowsOf(limited, {...req, limit})).toEqual(all);
          countWays(debug.getSQLitePlans());
          if (all.length > 0) {
            const start = {
              row: all[step.startAt % all.length],
              basis: step.basis,
            };
            expect(rowsOf(limited, {...req, start, limit})).toEqual(
              rowsOf(expected, {...req, start}),
            );
          }
          limited.destroy();
          expected.destroy();

          const {added, removedAt} = step;
          const changes = [
            ...withIDs(added ? [added] : [], `new-${i}-`).map(
              makeSourceChangeAdd,
            ),
            ...rows
              .splice(removedAt ?? rows.length, 1)
              .map(makeSourceChangeRemove),
          ];
          for (const change of changes) {
            consume(source.push(change));
            consume(memory.push(change));
          }
        }
      },
    ),
    // A failure is not made smaller, which would take minutes.
    {seed: 247, numRuns: 60, endOnFailure: true},
  );
  expect(Object.values(ways)).not.toContain(0);
}, 20_000);

describe('FewestRows', () => {
  /** Indexes that find so many rows each, and what was asked of them. */
  function indexes(found: Readonly<Record<string, number>>) {
    const asked: (readonly [index: string, rows: number])[] = [];
    const fewestRows = new FewestRows(
      Object.keys(found).map(name => ({name, isOwn: false, givesOrder: false})),
      (index, rows) => {
        asked.push([index, rows]);
        return found[index] >= rows;
      },
    );
    return {asked, fewestRows};
  }

  test('asks nothing of the only index', () => {
    const {asked, fewestRows} = indexes({owner: 5});
    expect(fewestRows.index().name).toBe('owner');
    expect(asked).toEqual([]);
  });

  test('holds as many rows as each of the indexes finds, and asks that once', () => {
    const {asked, fewestRows} = indexes({owner: 9000, note: 3000});
    expect(fewestRows.holds(2000)).toBe(true);
    expect(fewestRows.holds(2000)).toBe(true);
    expect(fewestRows.holds(1000)).toBe(true);
    expect(asked).toEqual([
      ['owner', 2000],
      ['note', 2000],
    ]);
    expect(fewestRows.holds(3001)).toBe(false);
    expect(fewestRows.holds(3000)).toBe(true);
  });

  test.each<Readonly<Record<string, number>>>([
    {owner: 1_000_000, note: 80},
    {owner: 80, note: 1_000_000},
    {owner: 40_000, note: 9_000, day: 30_000},
    {owner: 700, note: 20_000, day: 900_000},
  ])('tells which of %o finds the fewest', found => {
    const least = Math.min(...Object.values(found));
    for (const rows of [undefined, 500, 5000, 50_000]) {
      const {asked, fewestRows} = indexes(found);
      if (rows !== undefined) {
        expect(fewestRows.holds(rows)).toBe(least >= rows);
      }
      expect(found[fewestRows.index().name]).toBe(least);
      const counted = asked.reduce(
        (sum, [index, rows]) => sum + Math.min(found[index], rows),
        0,
      );
      expect(counted).toBeLessThan(
        Object.keys(found).length * (4 * least + 2000 + (rows ?? 0)),
      );
    }
  });
});

describe('walksToTry', () => {
  /** A value of `held` rows, and what was asked of it. */
  function value(held: number, {isOwn = false, givesOrder = false} = {}) {
    const asked: number[] = [];
    const fewestRows = new FewestRows(
      [{name: 'events_owner', isOwn, givesOrder}],
      (_, rows) => {
        asked.push(rows);
        return held >= rows;
      },
    );
    return {asked, fewestRows};
  }

  const neverAsked = () => {
    throw new Error('SQLite was asked what it does for the values');
  };

  /** The walks that are tried, and then what the rest is read by. */
  function queries(walks: ReturnType<typeof walksToTry>): readonly string[] {
    const tried: string[] = [];
    let walk = walks.next();
    for (; !walk.done; walk = walks.next()) {
      tried.push(walk.value.query);
    }
    return [...tried, walk.value];
  }

  /** How many rows a walk passes that finds none. */
  function passedInVain({rowsLeft}: LimitedWalk): number {
    let passed = 0;
    for (let left = Infinity; left > 0;) {
      left = rowsLeft(passed, 0, 0);
      passed += left;
    }
    return passed;
  }

  // Of ten columns, a walk by the indexes passes an entry for each row held.
  const sorts = {ownWay: 'sort', rows: 20_000, width: 10} as const;
  const walks = {...sorts, ownWay: 'walk'} as const;

  test.each([
    // Of 2,000 rows that stand evenly, 100 are within the first 1,000.
    {width: 10, enough: 2000},
    {width: 40, enough: 2000},
    {width: 5, enough: 2829},
  ])(
    'where SQLite would sort rows of $width columns, only a value of $enough is walked',
    ({width, enough}) => {
      const read = (rows: number) =>
        queries(
          walksToTry(
            {...sorts, width},
            100,
            value(rows).fewestRows,
            neverAsked,
          ),
        );
      expect(read(enough - 1)).toEqual(['sort']);
      expect(read(enough)).toEqual(['walkByRows', 'walkByIndexes', 'sort']);
    },
  );

  test('where SQLite would sort, few rows are not worth the shortest walk', () => {
    const short = {...sorts, rows: 100};
    const least = 4 * ROWS_PER_BEAT;
    expect(
      queries(walksToTry(short, 1, value(least - 1).fewestRows, neverAsked)),
    ).toEqual(['sort']);
    expect(
      queries(walksToTry(short, 1, value(least).fewestRows, neverAsked)),
    ).toEqual(['walkByRows', 'walkByIndexes', 'sort']);
  });

  test('where SQLite would sort, a walk by rows ends at once if it finds nothing', () => {
    const {asked, fewestRows} = value(5000);
    const [byRows] = walksToTry(sorts, 100, fewestRows, neverAsked);
    expect(byRows.rowsLeft(0, 0, 0)).toBeGreaterThan(0);
    expect(byRows.rowsLeft(ROWS_PER_BEAT, 0, 0)).toBe(0);
    expect(asked).toEqual([2000]);
  });

  test('where SQLite would sort, each row that a walk by rows finds lets it pass a few more', () => {
    const {asked, fewestRows} = value(5000);
    const [byRows] = walksToTry(sorts, 100, fewestRows, neverAsked);
    // An eighth of 2,000 rows, for a page of 100.
    expect(byRows.rowsLeft(1, 1, 0)).toBe(4);
    expect(byRows.rowsLeft(9, 3, 0)).toBe(1);
    // Nothing is asked for what it is known to have rows for.
    expect(asked).toEqual([2000]);
    expect(byRows.rowsLeft(10, 3, 0)).toBe(10);
    expect(asked).toEqual([2000, 4000]);
    expect(byRows.rowsLeft(20, 3, 0)).toBe(0);
    expect(asked).toEqual([2000, 4000, 8000]);
  });

  test('where SQLite would sort, a reader that reads on past the limit earns a walk by rows no more', () => {
    const [byRows] = walksToTry(sorts, 100, value(5000).fewestRows, neverAsked);
    expect(byRows.rowsLeft(200, 99, 0)).toBe(50);
    expect(byRows.rowsLeft(200, 200, 0)).toBe(50);
    expect(byRows.rowsLeft(250, 250, 0)).toBe(250);
    expect(byRows.rowsLeft(500, 500, 0)).toBe(0);
  });

  test('where SQLite would sort, a walk by rows passes few for each that it finds, however many rows the value has', () => {
    const {asked, fewestRows} = value(1_000_000);
    const [byRows] = walksToTry(sorts, 100, fewestRows, neverAsked);
    const most = ROWS_PER_BEAT + 16 * 50;
    expect(byRows.rowsLeft(most - 1, 49, 0)).toBe(1);
    expect(asked).toEqual([2000, 32 * (most - 1)]);
    expect(byRows.rowsLeft(most, 49, 0)).toBe(0);
    // Those past the limit let it pass no more.
    expect(byRows.rowsLeft(ROWS_PER_BEAT + 16 * 100, 500, 0)).toBe(0);
    expect(asked).toHaveLength(2);
  });

  test.each([
    {width: 10, passes: 4000, asks: [2000, 4000, 8000]},
    {width: 40, passes: 4000, asks: [2000, 4000, 8000]},
    {width: 5, passes: 1414.5, asks: [2829, 5658]},
  ])(
    'where SQLite would sort rows of $width columns, a walk by the indexes is as long as the value has rows for',
    ({width, passes, asks}) => {
      const {asked, fewestRows} = value(5000);
      const [, byIndexes] = walksToTry(
        {...sorts, width},
        100,
        fewestRows,
        neverAsked,
      );
      expect(passedInVain(byIndexes)).toBe(passes);
      expect(asked).toEqual(asks);
    },
  );

  test('where SQLite would sort, a walk by the indexes reads few rows in vain', () => {
    const [, byIndexes] = walksToTry(
      sorts,
      100,
      value(1_000_000).fewestRows,
      neverAsked,
    );
    const most = ROWS_PER_BEAT + 16 * 50;
    expect(byIndexes.rowsLeft(most, 49, most - 1)).toBe(1);
    expect(byIndexes.rowsLeft(most, 49, most)).toBe(0);

    // An eighth of those that the value is known to have, whatever it finds.
    const [, ofFewer] = walksToTry(
      sorts,
      100,
      value(5000).fewestRows,
      neverAsked,
    );
    expect(ofFewer.rowsLeft(900, 99, 249)).toBe(1);
    expect(ofFewer.rowsLeft(900, 99, 250)).toBe(250);
    expect(ofFewer.rowsLeft(900, 99, 500)).toBe(0);
  });

  test.each([sorts, walks])(
    'no walk by the indexes follows if the rows are found in the order: %o',
    ways => {
      const {fewestRows} = value(5000, {givesOrder: true});
      expect(queries(walksToTry(ways, 100, fewestRows, neverAsked))).toEqual([
        'walkByRows',
        'sort',
      ]);
    },
  );

  test('where SQLite would sort by the index that finds the fewest rows, it does', () => {
    for (const rows of [10, 5000]) {
      const read = (isOwn: boolean) =>
        queries(
          walksToTry(sorts, 100, value(rows, {isOwn}).fewestRows, neverAsked),
        ).at(-1);
      expect(read(true)).toBe('own');
      expect(read(false)).toBe('sort');
    }
  });

  describe('where SQLite decides by the values', () => {
    const decides = {...sorts, ownWay: undefined};

    test('few rows are left to it', () => {
      const {fewestRows} = value(1999);
      const walks = walksToTry(decides, 100, fewestRows, neverAsked);
      expect(queries(walks)).toEqual(['own']);
    });

    test('it is not asked as long as a page is found at once', () => {
      const {asked, fewestRows} = value(5000);
      const [byRows] = walksToTry(decides, 100, fewestRows, neverAsked);
      expect(byRows.rowsLeft(0, 0, 0)).toBeGreaterThan(0);
      expect(byRows.rowsLeft(100, 50, 0)).toBeGreaterThan(0);
      expect(asked).toEqual([2000]);
    });

    test.each([
      ['walk', walks, 'sort'],
      ['sort', sorts, 'own'],
    ] as const)(
      'the walks go as far as where it would always %s',
      (way, always, rest) => {
        const askOwnWay = vi.fn(() => way);
        const tried = (ways: typeof decides | typeof always) => {
          const walks = walksToTry(
            ways,
            100,
            value(5000).fewestRows,
            askOwnWay,
          );
          const passed: number[] = [];
          let walk = walks.next();
          for (; !walk.done; walk = walks.next()) {
            passed.push(passedInVain(walk.value));
          }
          return {passed, rest: walk.value};
        };
        const {passed} = tried(always);
        expect(askOwnWay).not.toHaveBeenCalled();
        const decided = tried(decides);
        expect(decided.passed).toHaveLength(2);
        expect(decided.rest).toBe(rest);
        expect(askOwnWay).toHaveBeenCalledTimes(1);
        for (const [i, rows] of decided.passed.entries()) {
          // What is known to be held when it is asked is not the same.
          expect(rows / passed[i]).toBeGreaterThan(0.5);
          expect(rows / passed[i]).toBeLessThan(2);
        }
      },
    );

    test('no more is tried if it finds the rows by another condition', () => {
      const walks = walksToTry(
        decides,
        100,
        value(5000).fewestRows,
        () => 'other',
      );
      const byRows = walks.next();
      assert(!byRows.done, 'a walk by rows is tried first');
      expect(passedInVain(byRows.value)).toBeLessThan(ROWS_PER_BEAT);
      expect(walks.next()).toEqual({done: true, value: 'own'});
    });
  });

  test('where SQLite would walk, a value with less than a page is sorted', () => {
    expect(
      queries(walksToTry(walks, 100, value(99).fewestRows, neverAsked)),
    ).toEqual(['sort']);
    expect(
      queries(walksToTry(walks, 100, value(100).fewestRows, neverAsked)),
    ).toEqual(['walkByRows', 'walkByIndexes', 'sort']);
  });

  test('where SQLite would walk an order that it expects to end within a page, nothing is asked first', () => {
    const {asked, fewestRows} = value(0);
    const [byRows] = walksToTry(
      {...walks, rows: 100},
      100,
      fewestRows,
      neverAsked,
    );
    expect(byRows.query).toBe('walkByRows');
    expect(byRows.rowsLeft(0, 0, 0)).toBe(ROWS_PER_BEAT);
    expect(byRows.rowsLeft(ROWS_PER_BEAT, 0, 0)).toBe(200 - ROWS_PER_BEAT);
    expect(asked).toEqual([]);
    expect(byRows.rowsLeft(200, 0, 0)).toBe(0);
  });

  test('where SQLite would walk, a walk by rows goes on while it finds a row in each beat, and nothing is asked', () => {
    const {asked, fewestRows} = value(100);
    const [byRows] = walksToTry(walks, 100, fewestRows, neverAsked);
    expect(byRows.rowsLeft(50, 50, 0)).toBe(51 * ROWS_PER_BEAT - 50);
    expect(byRows.rowsLeft(50 * ROWS_PER_BEAT, 50, 0)).toBe(ROWS_PER_BEAT);
    expect(asked).toEqual([100]);
    expect(byRows.rowsLeft(51 * ROWS_PER_BEAT, 50, 0)).toBe(0);
    expect(asked).toEqual([100, 51 * ROWS_PER_BEAT]);
  });

  test('where SQLite would walk, both walks are as long as the value has rows for', () => {
    const {asked, fewestRows} = value(1000);
    const [byRows, byIndexes] = walksToTry(walks, 100, fewestRows, neverAsked);
    expect(passedInVain(byRows)).toBe(1600);
    expect(asked).toEqual([100, 200, 400, 800, 1600]);
    expect(passedInVain(byIndexes)).toBe(12_800);
  });
});

describe('walkRows', () => {
  type Passed = readonly [
    day: number | null,
    id: string,
    matches: boolean | 'read in vain',
  ];

  function walk(
    passed: readonly Passed[],
    limit: number,
    rowsLeft: LimitedWalk['rowsLeft'] = () => Infinity,
    ways = {walkOrder: [byDay[0]], tieOrder: [byDay[1]]},
  ) {
    const capacities: number[] = [];
    let position = 0;
    const next = (capacity: number): readonly SQLiteValue[] => {
      capacities.push(capacity);
      const batch = passed.slice(position, position + capacity);
      position += batch.length;
      return batch.flatMap(([day, id, matches]) => [
        id,
        day,
        matches === 'read in vain' ? 2n : matches ? 1n : 0n,
      ]);
    };
    const walked = walkRows(next, ['id', 'day'], ways, limit, rowsLeft);
    const ids: SQLiteValue[] = [];
    return {
      capacities,
      ids,
      /** Reads on, up to `count` rows. */
      read(count = Infinity) {
        while (ids.length < count) {
          const {done, value} = walked.next();
          if (done) {
            return value;
          }
          ids.push(value.values[value.offset]);
        }
        return undefined;
      },
    };
  }

  test('sorts rows that tie, and gives them once another row tells they are all', () => {
    const passed: Passed[] = [
      [null, 'b', true],
      [null, 'a', true],
      [1, 'd', true],
      [1, 'c', true],
      [2, 'x', false],
      [3, 'e', true],
    ];
    const {ids, read, capacities} = walk(passed, 100, () => 1);
    expect(read(2)).toBeUndefined();
    expect(ids).toEqual(['a', 'b']);
    expect(capacities).toEqual([1, 1, 1]);
    expect(read()).toBe(true);
    expect(ids).toEqual(['a', 'b', 'c', 'd', 'e']);
  });

  test('gives each row at once if the index gives the whole order', () => {
    const passed: Passed[] = [
      [1, 'a', true],
      [1, 'b', true],
      [2, 'c', true],
    ];
    const {read, capacities} = walk(passed, 2, () => 1, {
      walkOrder: [...byDay],
      tieOrder: [],
    });
    expect(read(1)).toBeUndefined();
    expect(capacities).toEqual([1]);
    expect(read()).toBe(true);
  });

  test('reads no more rows at once than it may pass, nor than the reader wants', () => {
    const passed = Array.from({length: 200}, (_, i): Passed => [
      i,
      String(i),
      true,
    ]);
    // Each row of a batch may stand for a beat.
    const lefts = [1, ROWS_PER_BEAT, ROWS_PER_BEAT + 1];
    const {read, capacities} = walk(
      passed,
      40,
      () => lefts.shift() ?? Infinity,
    );
    expect(read(40)).toBeUndefined();
    // The last one tells that no row ties with the fortieth.
    expect(capacities).toEqual([1, 1, 2, 16, 16, 5]);
  });

  test('ends where rowsLeft says, and keeps back rows that may not be all that tie', () => {
    const passed: Passed[] = [
      [1, 'a', true],
      [2, 'c', true],
      [2, 'x', false],
      [2, 'b', true],
      [2, 'y', 'read in vain'],
      [3, 'd', true],
    ];
    const asked: Parameters<LimitedWalk['rowsLeft']>[] = [];
    const {ids, read} = walk(passed, 100, (...args) => {
      asked.push(args);
      return asked.length < 6 ? 1 : 0;
    });
    expect(read()).toBe(false);
    expect(ids).toEqual(['a']);
    expect(asked).toEqual([
      [0, 0, 0],
      [1, 1, 0],
      [2, 2, 0],
      [ROWS_PER_BEAT + 2, 2, 0],
      [ROWS_PER_BEAT + 3, 3, 0],
      [2 * ROWS_PER_BEAT + 3, 3, ROWS_PER_BEAT],
    ]);
  });

  test('keeps the first of very many rows that tie, and ends after them', () => {
    const tied = Array.from({length: 5000}, (_, i): Passed => [
      1,
      String((i * 7919) % 5000).padStart(4, '0'),
      true,
    ]);
    const other: Passed = [2, 'other', true];
    for (const passed of [tied, [...tied, other]]) {
      const {ids, read} = walk(passed, 10);
      expect(read()).toBe(false);
      expect(ids).toEqual(
        Array.from({length: 1000}, (_, i) => String(i).padStart(4, '0')),
      );
    }
  });
});
