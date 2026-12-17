import fc from 'fast-check';
import {describe, expect, test} from 'vitest';
import {h128} from '../../../shared/src/hash.ts';
import type {
  PrimaryKey,
  PrimaryKeyValueRecord,
} from '../../../zero-protocol/src/primary-key.ts';
import {compareValues} from '../../../zql/src/ivm/data.ts';
import {
  aggregateRowKey,
  aggregateRowKeyColumns,
  toPrimaryKeyString,
  toMutationResponseKey,
} from './keys.ts';
import {STORAGE_VERSION} from './storage-version.ts';

// Which row key form this build stores; keys.ts compares a constant, so one
// run covers one form. The zero-client/storage-54 vitest project runs this
// file at 54.
const ordered = STORAGE_VERSION >= 54;

test.skipIf(ordered)('toPrimaryKeyString before 54', () => {
  expect(
    toPrimaryKeyString('issue', ['id'], {id: 'issue1'}),
  ).toMatchInlineSnapshot(`"e/issue/issue1"`);

  expect(
    toPrimaryKeyString('issue_label', ['issueID', 'labelID'], {
      issueID: 'issue1',
      labelID: 'label1',
    }),
  ).toMatchInlineSnapshot(
    `"e/issue_label/15328927053344014787296837153592575662"`,
  );
  expect(
    toPrimaryKeyString('issue_label', ['issueID', 'labelID'], {
      labelID: 'label1',
      issueID: 'issue1',
    }),
  ).toMatchInlineSnapshot(
    `"e/issue_label/15328927053344014787296837153592575662"`,
  );

  // Order of the primary key fields matter.
  expect(
    toPrimaryKeyString('issue_label', ['labelID', 'issueID'], {
      issueID: 'issue1',
      labelID: 'label1',
    }),
  ).toMatchInlineSnapshot(
    `"e/issue_label/178908081844397207787976631973495261027"`,
  );

  // Extra columns are ignored
  expect(
    toPrimaryKeyString('issue_label', ['issueID', 'labelID'], {
      labelID: 'label1',
      issueID: 'issue1',
      more: 'data',
      ignore: 'bananas',
      me: true,
    }),
  ).toMatchInlineSnapshot(
    `"e/issue_label/15328927053344014787296837153592575662"`,
  );

  // Numeric value in the primary key.
  expect(
    toPrimaryKeyString('issue_label', ['id'], {
      id: Math.PI,
    }),
  ).toMatchInlineSnapshot(`"e/issue_label/3.141592653589793"`);

  // 1 is same as '1' but that's okay because the schema should not allow
  // incorrect types at a higher level.
  expect(
    toPrimaryKeyString('issue_label', ['id'], {
      id: 1,
    }),
  ).toMatchInlineSnapshot(`"e/issue_label/1"`);
  expect(
    toPrimaryKeyString('issue_label', ['id'], {
      id: '1',
    }),
  ).toMatchInlineSnapshot(`"e/issue_label/1"`);

  // Boolean value in the primary key.
  expect(
    toPrimaryKeyString('issue_label', ['id'], {
      id: true,
    }),
  ).toMatchInlineSnapshot(`"e/issue_label/true"`);
  expect(
    toPrimaryKeyString('issue_label', ['id'], {
      id: false,
    }),
  ).toMatchInlineSnapshot(`"e/issue_label/false"`);

  // true is same as 'true' but that's okay because the schema should not allow
  // incorrect types at a higher level.
  expect(
    toPrimaryKeyString('issue_label', ['id'], {
      id: 'true',
    }),
  ).toMatchInlineSnapshot(`"e/issue_label/true"`);
});

test('no clashes - single pk', () => {
  fc.assert(
    fc.property(
      fc.oneof(
        fc.tuple(fc.string(), fc.string()),
        fc.tuple(fc.double(), fc.double()),
        fc.tuple(fc.boolean(), fc.boolean()),
      ),
      ([a, b]) => {
        const keyA = toPrimaryKeyString('issue', ['id'], {id: a});
        const keyB = toPrimaryKeyString('issue', ['id'], {id: b});
        if (a === b) {
          expect(keyA).toBe(keyB);
        } else {
          expect(keyA).not.toBe(keyB);
        }
      },
    ),
  );
});

test('no clashes - multiple pk', () => {
  const primaryKey = ['id', 'name'] as const;
  // A column has one type, so both rows draw a column's values from the same
  // type: as for a single-column key, `true` and 'true' would share a key.
  const column = fc.oneof(
    fc.tuple(fc.string(), fc.string()),
    fc.tuple(fc.double(), fc.double()),
    fc.tuple(fc.boolean(), fc.boolean()),
  );
  fc.assert(
    fc.property(column, column, ([a1, b1], [a2, b2]) => {
      const keyA = toPrimaryKeyString('issue', primaryKey, {
        id: a1,
        name: a2,
      });
      const keyB = toPrimaryKeyString('issue', primaryKey, {
        id: b1,
        name: b2,
      });
      if (a1 === b1 && a2 === b2) {
        expect(keyA).toBe(keyB);
      } else {
        expect(keyA).not.toBe(keyB);
      }
    }),
  );
});

test.skipIf(ordered)('compound keys are a hash before 54', () => {
  fc.assert(
    fc.property(fc.string(), fc.string(), (a, b) => {
      expect(toPrimaryKeyString('t', ['a', 'b'], {a, b})).toBe(
        'e/t/' + String(h128(JSON.stringify([a, b]))),
      );
    }),
  );
});

test('aggregate row key columns follow the table, not the row', () => {
  // A top-level aggregate's and a grouped query's rows are keyed by `_0_key`.
  expect(
    aggregateRowKeyColumns('aggregate:q1', {_0_key: 0, _0_value: 3}),
  ).toEqual(['_0_key']);
  expect(
    aggregateRowKeyColumns('aggregate:q1:#group', {
      owner: 'u1',
      _0_key: 's' + 'u1',
      _0_value: 2,
    }),
  ).toEqual(['_0_key']);
  // A relationship aggregate's by its correlation columns, sorted, even one
  // named like the synthetic key.
  expect(
    aggregateRowKeyColumns('aggregate:q1:comments', {
      issueId: 'i1',
      _0_key: 'k',
      _0_value: 3,
      _0_version: '01',
    }),
  ).toEqual(['_0_key', 'issueId']);
});

test('toMutationResponseKey', () => {
  expect(
    toMutationResponseKey({
      clientID: 'cid',
      id: 1,
    }),
  ).toBe('m/cid/1');
  expect(
    toMutationResponseKey({
      clientID: 'cid',
      id: 2,
    }),
  ).toBe('m/cid/2');
  expect(
    toMutationResponseKey({
      clientID: 'cid2',
      id: 1,
    }),
  ).toBe('m/cid2/1');
});

describe.skipIf(!ordered)('ordered row keys, storage version 54', () => {
  // Replicache orders keys by their UTF-8 bytes, as compareValues does strings.
  const compareKeys = (a: string, b: string) => compareValues(a, b);
  const key = (
    primaryKey: PrimaryKey,
    row: PrimaryKeyValueRecord,
    tableName = 't',
  ) => toPrimaryKeyString(tableName, primaryKey, row);

  test('a single string or boolean key is unchanged', () => {
    expect(key(['id'], {id: 'issue1'})).toBe('e/t/issue1');
    expect(key(['id'], {id: 'a\0b'})).toBe('e/t/a\0b');
    expect(key(['id'], {id: true})).toBe('e/t/true');
  });

  test('a numeric key sorts numerically', () => {
    expect(key(['id'], {id: 9})).toMatchInlineSnapshot(`"e/t/2x6nr3uha7aps"`);
    expect(key(['id'], {id: 10})).toMatchInlineSnapshot(`"e/t/2x6tanm49j6dc"`);
    expect(key(['id'], {id: -1})).toMatchInlineSnapshot(`"e/t/0z2kunendu5fj"`);
    expect(key(['id'], {id: 0})).toBe(key(['id'], {id: -0}));
    const sorted = [-1e300, -2, -1, -0.5, 0, 0.5, 1, 2, 9, 10, 1e300];
    const keys = sorted.map(id => key(['id'], {id}));
    expect(keys.toSorted(compareKeys)).toEqual(keys);
  });

  test('a compound key is the values joined by \\0', () => {
    expect(
      key(['issueID', 'labelID'], {issueID: 'issue1', labelID: 'label1'}),
    ).toMatchInlineSnapshot(`"e/t/issue1\u0000label1"`);
    // Column order, not row order.
    expect(
      key(['labelID', 'issueID'], {issueID: 'issue1', labelID: 'label1'}),
    ).toMatchInlineSnapshot(`"e/t/label1\u0000issue1"`);
    expect(
      key(['a', 'n', 'b'], {a: 'x', n: 1, b: false}),
    ).toMatchInlineSnapshot(`"e/t/x\u00002x2t6dniqybcw\u00000"`);
    // \0 and \1 in a value are escaped so a value cannot look like a separator.
    expect(key(['a', 'b'], {a: 'x\0y\x01z', b: ''})).toMatchInlineSnapshot(
      `"e/t/x\u0001\u0001y\u0001\u0002z\u0000"`,
    );
  });

  test('a compound key longer than 128 characters is cut and hashed', () => {
    const long = 'a'.repeat(130);
    const k = key(['a', 'b'], {a: long, b: 'x'});
    expect(k.length).toBe('e/t/'.length + 128 + 1 + 39);
    expect(k.startsWith('e/t/' + 'a'.repeat(128) + '\0')).toBe(true);
    // Unique, and after a shorter key with the same prefix.
    expect(k).not.toBe(key(['a', 'b'], {a: long, b: 'y'}));
    expect(compareKeys(key(['a', 'b'], {a: 'a'.repeat(100), b: 'z'}), k)).toBe(
      -1,
    );
    // A surrogate pair is not cut in two: the pair at 127-128 goes.
    const emoji = '\u{1f600}'.repeat(63) + 'a\u{1f600}x';
    expect(key(['a', 'b'], {a: emoji, b: 'x'})).toMatch(
      /^e\/t\/(\u{1f600}){63}a\0\d+$/u,
    );
  });

  test('aggregate rows too', () => {
    expect(
      aggregateRowKey('aggregate:q1:comments', {
        issueId: 'i1',
        _0_key: 'k',
        _0_value: 3,
      }),
    ).toMatchInlineSnapshot(`"a/q1:comments/k\u0000i1"`);
  });

  const value = fc.oneof(
    fc.string({
      unit: fc.constantFrom(
        'a',
        'b',
        '\0',
        '\x01',
        '\x02',
        '\u{1f600}',
        '\uff5e',
      ),
    }),
    fc.string(),
    fc.string({minLength: 120, maxLength: 140}),
  );
  const num = fc.double({noNaN: true});

  test('keys sort as the primary key does and do not clash', () => {
    const pk = ['a', 'n', 'c', 'b'] as const;
    fc.assert(
      fc.property(
        fc.tuple(value, num, fc.boolean(), value),
        fc.tuple(value, num, fc.boolean(), value),
        (x, y) => {
          const rx = {a: x[0], n: x[1], c: x[2], b: x[3]};
          const ry = {a: y[0], n: y[1], c: y[2], b: y[3]};
          let c = 0;
          for (const col of pk) {
            c = compareValues(rx[col], ry[col]);
            if (c !== 0) {
              break;
            }
          }
          const kx = key(pk, rx);
          const ky = key(pk, ry);
          if (c === 0) {
            expect(kx).toBe(ky);
          } else {
            expect(kx).not.toBe(ky);
            // The cut keys only keep order up to the cut.
            if (
              kx.length <= 'e/t/'.length + 128 &&
              ky.length <= 'e/t/'.length + 128
            ) {
              expect(Math.sign(compareKeys(kx, ky))).toBe(Math.sign(c));
            }
          }
        },
      ),
      {numRuns: 5000},
    );
  });

  test('numeric keys sort as numbers do', () => {
    fc.assert(
      fc.property(num, num, (x, y) => {
        const kx = key(['id'], {id: x});
        const ky = key(['id'], {id: y});
        expect(Math.sign(compareKeys(kx, ky))).toBe(
          Math.sign(compareValues(x, y)),
        );
      }),
      {numRuns: 5000},
    );
  });
});
