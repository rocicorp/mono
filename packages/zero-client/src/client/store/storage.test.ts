import {describe, expect, test} from 'vitest';
import {deepFreeze} from '../../../../replicache/src/frozen-json.ts';
import {TestMemStore} from '../../../../replicache/src/kv/test-mem-store.ts';
import type {ReadonlyJSONValue} from '../../../../shared/src/json.ts';
import {getSizeOfValue} from '../../../../shared/src/size-of-value.ts';
import type {PendingMutation} from './hub-protocol.ts';
import {Storage, StorageFormatError, type StorageEntry} from './storage.ts';

function random(seed: number) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}

type StoredDirectory = {first: string; id: number}[];

/**
 * What the store has to look like whatever was written: the directory names
 * every page there is and nothing else, its pages are in key order and hold
 * the keys of their range, and no page is empty or, unless it is a single
 * entry, over the page size.
 */
function checkPages(store: TestMemStore, pageBytes: number) {
  const map = store.map();
  const directory = (map.get('dir') ?? [{first: '', id: 0}]) as StoredDirectory;
  expect(directory[0].first).toBe('');
  const named = new Set<string>();
  const sizes: number[] = [];
  for (let i = 0; i < directory.length; i++) {
    const {first, id} = directory[i];
    const next = directory[i + 1]?.first;
    if (next !== undefined) {
      expect(first < next, `page ${id} starts before the next`).toBe(true);
    }
    expect(named.has(`p/${id}`), `page ${id} is named once`).toBe(false);
    named.add(`p/${id}`);
    const page = map.get(`p/${id}`) as StorageEntry[] | undefined;
    if (page === undefined) {
      // Only the page every directory has can be empty, and then it is not
      // stored.
      expect(i, `page ${id} is stored`).toBe(0);
      continue;
    }
    expect(page.length, `page ${id} is not empty`).toBeGreaterThan(0);
    let size = 0;
    for (let e = 0; e < page.length; e++) {
      const [key] = page[e];
      size += getSizeOfValue(page[e]);
      expect(key >= first, `${key} is in page ${id}`).toBe(true);
      if (next !== undefined) {
        expect(key < next, `${key} is in page ${id}`).toBe(true);
      }
      if (e > 0) {
        expect(page[e - 1][0] < key, `page ${id} is in order`).toBe(true);
      }
    }
    expect(page.length === 1 || size <= pageBytes, `size of page ${id}`).toBe(
      true,
    );
    sizes.push(size);
  }
  const stored = [...map.keys()].filter(key => key.startsWith('p/'));
  expect(new Set(stored)).toEqual(
    new Set([...named].filter(key => map.has(key))),
  );
  return {pages: directory.length, sizes};
}

describe('the snapshot', () => {
  test.each([1, 2, 3, 4, 5, 6])(
    'is a plain map under random puts, deletes, clears and reloads, seed %i',
    async seed => {
      const rand = random(seed);
      const int = (n: number) => Math.floor(rand() * n);
      // Short keys of a small alphabet: many shared prefixes, and keys that
      // are prefixes of other keys.
      const key = () =>
        Array.from({length: 1 + int(4)}, () => 'abc/'[int(4)]).join('');
      const store = new TestMemStore();
      // Tiny pages, so that they split and are taken in all the time.
      const pageBytes = 100;
      let storage = new Storage(store, pageBytes);
      await storage.open();
      const model = new Map<string, ReadonlyJSONValue>();
      let mostPages = 0;
      let tookIn = false;
      let pagesBefore = 1;

      for (let round = 0; round < 300; round++) {
        const deleteMostly = rand() < 0.15;
        await storage.write(async tx => {
          for (let i = int(rand() < 0.1 ? 60 : 8); i > 0; i--) {
            const r = rand();
            const k = key();
            if (r < (deleteMostly ? 0.1 : 0.65)) {
              const big = rand() < 0.05 ? 'x'.repeat(300) : '';
              const value = big + (round * 100 + i);
              tx.put(k, value);
              model.set(k, value);
            } else if (r < 0.98) {
              tx.del(k);
              model.delete(k);
            } else {
              tx.clear();
              model.clear();
            }
            if (rand() < 0.2) {
              // A transaction reads what it wrote.
              const read = key();
              expect(await tx.get(read)).toEqual(model.get(read));
            }
          }
        });

        if (rand() < 0.1) {
          // A new hub: only what was written is left.
          storage = new Storage(store, pageBytes);
          await storage.open();
        }
        const {pages} = checkPages(store, pageBytes);
        mostPages = Math.max(mostPages, pages);
        tookIn ||= pages < pagesBefore && model.size > 0;
        pagesBefore = pages;

        const sorted = [...model].toSorted(([a], [b]) => (a < b ? -1 : 1));
        for (const prefix of ['', key(), key(), key()]) {
          expect(await storage.scan(prefix), `scan ${prefix}`).toEqual(
            sorted.filter(([k]) => k.startsWith(prefix)),
          );
        }
        for (const k of [key(), key(), key()]) {
          expect(await storage.get(k), `get ${k}`).toEqual(model.get(k));
        }
        // Chunk by chunk, over a range.
        const [from, end] = [key(), key()].sort();
        const chunks: StorageEntry[] = [];
        for (let next: string | undefined = from; next !== undefined;) {
          const chunk = await storage.readChunk(next, end);
          chunks.push(...chunk.entries);
          next = chunk.next;
        }
        expect(chunks, `chunks ${from}..${end}`).toEqual(
          sorted.filter(([k]) => k >= from && k < end),
        );
      }
      // Otherwise this never tested a split, or a page taking in another.
      expect(mostPages).toBeGreaterThan(10);
      expect(tookIn).toBe(true);
    },
  );

  test('pages stay filled when keys are deleted all over', async () => {
    const store = new TestMemStore();
    const pageBytes = 400;
    const storage = new Storage(store, pageBytes);
    await storage.open();
    const keys = Array.from({length: 600}, (_, i) =>
      String(i).padStart(4, '0'),
    );
    await storage.write(tx => {
      for (const key of keys) {
        tx.put(key, key);
      }
    });
    const full = checkPages(store, pageBytes);
    expect(full.pages).toBeGreaterThan(20);

    // Nine of ten keys go, a few at a time.
    const rand = random(1);
    const doomed = keys.filter((_, i) => i % 10 !== 0);
    doomed.sort(() => rand() - 0.5);
    for (let i = 0; i < doomed.length; i += 7) {
      await storage.write(tx => {
        for (const key of doomed.slice(i, i + 7)) {
          tx.del(key);
        }
      });
      checkPages(store, pageBytes);
    }
    const sparse = checkPages(store, pageBytes);
    expect(await storage.scan('')).toEqual(
      keys.filter((_, i) => i % 10 === 0).map(key => [key, key]),
    );
    // A tenth of the keys is in far fewer pages, none of them small unless
    // it is the last one, which has no page after it to take in.
    expect(sparse.pages).toBeLessThan(full.pages / 4);
    for (const size of sparse.sizes.slice(0, -1)) {
      expect(size).toBeGreaterThanOrEqual(pageBytes / 4);
    }
  });

  test('a write that changes nothing writes no page', async () => {
    const store = new TestMemStore();
    const storage = new Storage(store, 100);
    await storage.open();
    await storage.write(tx => {
      for (let i = 0; i < 30; i++) {
        tx.put(`k${i}`, i);
      }
    });
    const before = new Map(store.map());
    await storage.write(tx => {
      tx.del('nothing');
      tx.del('k999');
    });
    expect(new Map(store.map())).toEqual(before);
    for (const [key, value] of store.map()) {
      // The very same values: nothing was put.
      expect(before.get(key)).toBe(value);
    }
  });

  test('a write that throws stores nothing, and the storage goes on', async () => {
    const store = new TestMemStore();
    const storage = new Storage(store, 100);
    await storage.open();
    await storage.write(tx => tx.put('a', 1));
    const before = new Map(store.map());
    await expect(
      storage.write(tx => {
        tx.put('b', 2);
        tx.clear();
        tx.setMeta({clientGroupID: 'g', cookie: '1'});
        tx.appendMutation(mutation('c', 1));
        throw new Error('no');
      }),
    ).rejects.toThrow('no');
    expect(new Map(store.map())).toEqual(before);
    await storage.write(tx => tx.put('c', 3));
    expect(await storage.scan('')).toEqual([
      ['a', 1],
      ['c', 3],
    ]);
  });

  test('clear leaves the meta and the log', async () => {
    const store = new TestMemStore();
    let storage = new Storage(store, 100);
    await storage.open();
    await storage.write(tx => {
      for (let i = 0; i < 30; i++) {
        tx.put(`k${i}`, i);
      }
      tx.setMeta({clientGroupID: 'g', cookie: '7'});
      tx.appendMutation(mutation('c', 1));
    });
    await storage.write(async tx => {
      tx.clear();
      expect(await tx.get('k1')).toBeUndefined();
      tx.put('z', 1);
      expect(await tx.get('z')).toBe(1);
    });
    checkPages(store, 100);
    storage = new Storage(store, 100);
    expect(await storage.open()).toEqual({
      meta: {clientGroupID: 'g', cookie: '7'},
      log: [{seq: 1, mutation: mutation('c', 1)}],
    });
    expect(await storage.scan('')).toEqual([['z', 1]]);
  });
});

function mutation(clientID: string, id: number): PendingMutation {
  return {clientID, id, name: 'm', args: {id}, timestamp: 1000 + id};
}

describe('the meta and the log', () => {
  test('nothing is stored at first', async () => {
    const storage = new Storage(new TestMemStore());
    expect(await storage.open()).toEqual({meta: undefined, log: []});
    expect(await storage.scan('')).toEqual([]);
    expect(await storage.get('a')).toBeUndefined();
  });

  test('append, confirm and reload', async () => {
    const store = new TestMemStore();
    let storage = new Storage(store);
    await storage.open();
    const reload = async () => {
      storage = new Storage(store);
      return (await storage.open()).log;
    };

    const first = await storage.write(tx =>
      tx.appendMutation(mutation('a', 1)),
    );
    expect(first).toEqual({seq: 1, mutation: mutation('a', 1)});
    await storage.write(tx => {
      tx.appendMutation(mutation('b', 1));
      tx.appendMutation(mutation('a', 2));
    });
    expect(await reload()).toEqual([
      {seq: 1, mutation: mutation('a', 1)},
      {seq: 2, mutation: mutation('b', 1)},
      {seq: 3, mutation: mutation('a', 2)},
    ]);

    // One from the middle, with the cookie of the snapshot that confirms it.
    await storage.write(tx => {
      tx.removeMutations([2]);
      tx.setMeta({clientGroupID: 'g', cookie: '5'});
    });
    expect(store.map().has('l/2')).toBe(false);
    expect(await reload()).toEqual([
      {seq: 1, mutation: mutation('a', 1)},
      {seq: 3, mutation: mutation('a', 2)},
    ]);

    // Later ones never get the `seq` of one that is gone.
    const next = await storage.write(tx => tx.appendMutation(mutation('b', 2)));
    expect(next.seq).toBe(4);
    await storage.write(tx => tx.removeMutations([1, 3, 4]));
    expect(await reload()).toEqual([]);
    expect([...store.map().keys()].filter(k => k.startsWith('l/'))).toEqual([]);
    const last = await storage.write(tx => tx.appendMutation(mutation('b', 3)));
    expect(last.seq).toBe(5);
    expect(await reload()).toEqual([{seq: 5, mutation: mutation('b', 3)}]);
  });

  test('appended and removed in one write', async () => {
    const store = new TestMemStore();
    const storage = new Storage(store);
    await storage.open();
    await storage.write(tx => {
      const {seq} = tx.appendMutation(mutation('a', 1));
      tx.appendMutation(mutation('a', 2));
      tx.removeMutations([seq]);
    });
    expect((await new Storage(store).open()).log).toEqual([
      {seq: 2, mutation: mutation('a', 2)},
    ]);
  });

  test('storage of another format is not read', async () => {
    const store = new TestMemStore();
    const storage = new Storage(store);
    await storage.open();
    await storage.write(tx => tx.setMeta({clientGroupID: 'g', cookie: null}));
    store
      .map()
      .set('meta', deepFreeze({format: 2, clientGroupID: 'g', cookie: null}));
    await expect(new Storage(store).open()).rejects.toBeInstanceOf(
      StorageFormatError,
    );
  });

  test('operations run in the order they were started', async () => {
    const store = new TestMemStore();
    const storage = new Storage(store, 100);
    await storage.open();
    const results = await Promise.all([
      storage.write(tx => tx.put('a', 1)),
      storage.get('a'),
      storage.write(async tx => {
        await Promise.resolve();
        tx.put('a', 2);
      }),
      storage.get('a'),
      storage.scan('a'),
    ]);
    expect(results).toEqual([undefined, 1, undefined, 2, [['a', 2]]]);
  });
});
