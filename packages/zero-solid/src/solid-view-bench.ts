import {bench, describe, use} from '../../shared/src/bench.ts';
import {Join} from '../../zql/src/ivm/join.ts';
import {MemorySource} from '../../zql/src/ivm/memory-source.ts';
import {
  makeSourceChangeAdd,
  makeSourceChangeEdit,
  makeSourceChangeRemove,
} from '../../zql/src/ivm/source.ts';
import {consume} from '../../zql/src/ivm/stream.ts';
import {SolidView, type State, type ViewStore} from './solid-view.ts';

/** What a version of Solid has to supply to run {@link benchSolidView}. */
export type BenchHarness = {
  /** A new, empty store and the state readers see. */
  createState(): {state: State; store: ViewStore; dispose(): void};

  /**
   * Runs `write` and makes what it wrote visible to readers, the way the
   * binding does for a transaction commit.
   */
  publish(write: () => void): void;

  /** Runs `read` now and again whenever something it read changes. */
  observe(read: () => void): void;
};

type Issue = {
  readonly id: number;
  readonly title: string;
  readonly comments: readonly {readonly id: number; readonly text: string}[];
};

const ISSUES = 3000;
const COMMENTS_PER_ISSUE = 2;

const format = {
  singular: false,
  relationships: {comments: {singular: false, relationships: {}}},
};

function setup({createState, publish, observe}: BenchHarness) {
  const issues = new MemorySource(
    'issue',
    {id: {type: 'number'}, title: {type: 'string'}},
    ['id'],
  );
  const comments = new MemorySource(
    'comment',
    {id: {type: 'number'}, issueID: {type: 'number'}, text: {type: 'string'}},
    ['id'],
  );
  for (let id = 0; id < ISSUES; id++) {
    consume(issues.push(makeSourceChangeAdd({id, title: `issue ${id}`})));
    for (let i = 0; i < COMMENTS_PER_ISSUE; i++) {
      consume(
        comments.push(
          makeSourceChangeAdd({
            id: id * COMMENTS_PER_ISSUE + i,
            issueID: id,
            text: `comment ${i}`,
          }),
        ),
      );
    }
  }

  const {state, store, dispose} = createState();
  const rows = () => state[0][''] as unknown as readonly Issue[];

  let commit = () => {};
  const materialize = () => {
    const input = new Join({
      parent: issues.connect([['id', 'asc']]),
      child: comments.connect([['id', 'asc']]),
      parentKey: ['id'],
      childKey: ['issueID'],
      relationshipName: 'comments',
      hidden: false,
      system: 'client',
    });
    let view: SolidView | undefined;
    publish(() => {
      view = new SolidView(
        input,
        cb => {
          commit = cb;
        },
        format,
        () => input.destroy(),
        true,
        () => {},
        store,
        () => {},
      );
    });
    return view!;
  };

  return {
    issues,
    rows,
    materialize,
    dispose,
    commit: () => publish(() => commit()),
    /** One reader per row, as a rendered list has. */
    observeRows() {
      for (let i = 0; i < ISSUES; i++) {
        observe(() => use(rows()[i]?.title));
      }
    },
  };
}

function readAll(rows: readonly Issue[]) {
  let length = 0;
  for (const row of rows) {
    length += row.title.length;
    for (const comment of row.comments) {
      length += comment.text.length;
    }
  }
  return length;
}

const title = (id: number, revision: number) => `issue ${id} r${revision}`;

// A benchmark of work that did not happen is worse than none.
function expectEqual<T>(actual: T, expected: T) {
  if (actual !== expected) {
    throw new Error(`Expected ${String(expected)}, got ${String(actual)}`);
  }
}

/**
 * Benchmarks a `SolidView` publishing to the store of one version of Solid.
 * Every case goes through the same zql pipeline, so differences between the
 * versions come from the store and its reactivity.
 */
export function benchSolidView(name: string, harness: BenchHarness) {
  describe(`SolidView on ${name}, ${ISSUES} rows with ${COMMENTS_PER_ISSUE} children each`, () => {
    bench('materialize into an empty store and read every row', () => {
      const {materialize, rows, dispose} = setup(harness);
      const view = materialize();
      expectEqual(rows().length, ISSUES);
      use(readAll(rows()));
      view.destroy();
      dispose();
    });

    {
      // The view of a query whose rows did not change, as after a refetch.
      const {materialize, rows} = setup(harness);
      let view = materialize();
      bench('materialize the same rows again', () => {
        view.destroy();
        view = materialize();
        expectEqual(rows().length, ISSUES);
      });
    }

    for (const observed of [false, true]) {
      const {issues, rows, materialize, commit, observeRows} = setup(harness);
      materialize();
      let seen = '';
      if (observed) {
        observeRows();
        harness.observe(() => {
          seen = rows()[ISSUES >> 1].title;
        });
      }
      const suffix = observed ? ', one reader per row' : '';
      let revision = 0;
      const titles = Array.from({length: ISSUES}, (_, id) => `issue ${id}`);
      const edit = (id: number) => {
        const next = title(id, ++revision);
        consume(
          issues.push(
            makeSourceChangeEdit({id, title: next}, {id, title: titles[id]}),
          ),
        );
        titles[id] = next;
      };

      bench(`edit 1 row${suffix}`, () => {
        edit(ISSUES >> 1);
        commit();
        expectEqual(rows()[ISSUES >> 1].title, titles[ISSUES >> 1]);
        if (observed) {
          expectEqual(seen, titles[ISSUES >> 1]);
        }
      });

      bench(`edit 100 rows in one transaction${suffix}`, () => {
        for (let id = 0; id < ISSUES; id += ISSUES / 100) {
          edit(id);
        }
        commit();
        expectEqual(rows()[0].title, titles[0]);
      });

      bench(`add and remove 1 row${suffix}`, () => {
        // In the middle, so that half of the rows move.
        const row = {id: ISSUES / 2 + 0.5, title: 'new'};
        consume(issues.push(makeSourceChangeAdd(row)));
        commit();
        expectEqual(rows().length, ISSUES + 1);
        consume(issues.push(makeSourceChangeRemove(row)));
        commit();
        expectEqual(rows().length, ISSUES);
      });
    }
  });
}
