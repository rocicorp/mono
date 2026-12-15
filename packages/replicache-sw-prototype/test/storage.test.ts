import assert from 'node:assert/strict';
import {test} from 'node:test';
import {MemKV, Storage, type JSONValue, type PatchOp} from '../src/mod.ts';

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
    const kv = new MemKV();
    // Tiny pages, so that they split all the time.
    let storage = new Storage(kv, 4);
    await storage.load();
    const model = new Map<string, JSONValue>();
    let mostPages = 0;

    for (let round = 0; round < 300; round++) {
      const patch: PatchOp[] = [];
      for (let i = int(rand() < 0.1 ? 60 : 8); i > 0; i--) {
        const r = rand();
        if (r < 0.65) {
          patch.push({op: 'put', key: key(), value: round * 100 + i});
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
        storage = new Storage(kv, 4);
        await storage.load();
      }
      const pages = (await kv.values('pages')) as unknown[][];
      mostPages = Math.max(mostPages, pages.length);
      for (const page of pages) {
        assert.ok(page.length >= 1 && page.length <= 4);
      }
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
