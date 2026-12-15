import assert from 'node:assert/strict';
import {test} from 'node:test';
import {MemStore} from '../../replicache/src/kv/mem-store.ts';
import {withRead} from '../../replicache/src/with-transactions.ts';
import {getSizeOfValue} from '../../shared/src/size-of-value.ts';
import {Storage, type JSONValue, type PatchOp} from '../src/mod.ts';

function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

const meta = {clientGroupID: 'g', cookie: 1};

for (const seed of [1, 2, 3, 4, 5]) {
  test(`paged storage matches a plain map, seed ${seed}`, async () => {
    const rand = random(seed);
    const int = (n: number) => Math.floor(rand() * n);
    // Short keys from a small alphabet: many shared prefixes, and keys that
    // are prefixes of other keys.
    const key = () =>
      Array.from({length: 1 + int(4)}, () => 'abc/'[int(4)]).join('');
    const store = new MemStore(`storage${seed}${Math.random()}`);
    // Tiny pages, so that they split all the time.
    const pageBytes = 100;
    let storage = new Storage(store, pageBytes);
    await storage.load();
    const model = new Map<string, JSONValue>();
    let mostPages = 0;
    let highestID = 0;

    for (let round = 0; round < 300; round++) {
      const patch: PatchOp[] = [];
      for (let i = int(rand() < 0.1 ? 60 : 8); i > 0; i--) {
        const r = rand();
        if (r < 0.65) {
          const big = rand() < 0.05 ? 'x'.repeat(300) : '';
          patch.push({op: 'put', key: key(), value: big + (round * 100 + i)});
        } else if (r < 0.98) {
          patch.push({op: 'del', key: key()});
        } else {
          patch.push({op: 'clear'});
        }
      }
      for (const op of patch) {
        if (op.op === 'put') {
          model.set(op.key, op.value);
        } else if (op.op === 'del') {
          model.delete(op.key);
        } else {
          model.clear();
        }
      }
      await storage.applyPull(patch, meta, []);

      if (rand() < 0.1) {
        // A new worker: only what was written is left.
        storage = new Storage(store, pageBytes);
        await storage.load();
      }
      // The directory names every page there is, and no page is empty or,
      // unless it is a single row, over the size limit.
      const pageIDs = await withRead(store, async read => {
        const directory = (await read.get('dir')) as {id: number}[];
        for (const {id} of directory) {
          const page = (await read.get(`p/${id}`)) as unknown[] | undefined;
          assert.ok(page === undefined ? id === 0 : page.length > 0);
          const size = (page ?? []).reduce((sum: number, entry) => sum + getSizeOfValue(entry), 0);
          assert.ok(!page || page.length === 1 || size <= pageBytes);
        }
        return new Set(directory.map(({id}) => id));
      });
      mostPages = Math.max(mostPages, pageIDs.size);
      // No page is left behind: ids up to the highest ever used are either
      // in the directory or gone from the store.
      highestID = Math.max(highestID, ...pageIDs);
      await withRead(store, async read => {
        for (let id = 0; id <= highestID; id++) {
          assert.ok(pageIDs.has(id) || !(await read.has(`p/${id}`)), `page ${id}`);
        }
      });
      const sorted = [...model].sort(([a], [b]) => (a < b ? -1 : 1));
      for (const prefix of ['', key(), key(), key()]) {
        assert.deepEqual(
          await storage.scan(prefix),
          sorted.filter(([k]) => k.startsWith(prefix)),
          `scan ${prefix}`,
        );
      }
      for (const k of [key(), key(), key()]) {
        assert.equal(await storage.get(k), model.get(k), `get ${k}`);
      }
    }
    // Otherwise this never tested a split.
    assert.ok(mostPages > 10, `at most ${mostPages} pages`);
  });
}
