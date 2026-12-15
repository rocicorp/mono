import type {JSONValue, Mutators} from '../src/mod.ts';

/** Shared by the tabs and the demo backend. */
export const mutators = {
  async increment(tx, {key, delta}: {key: string; delta: number}) {
    const value = (((await tx.get(key)) as number | undefined) ?? 0) + delta;
    await tx.set(key, value);
    return value;
  },

  // Not commutative: tabs only agree if they agree on the order.
  async append(tx, {key, item}: {key: string; item: JSONValue}) {
    const list = ((await tx.get(key)) as JSONValue[] | undefined) ?? [];
    await tx.set(key, [...list, item]);
  },

  async put(tx, {key, value}: {key: string; value: JSONValue}) {
    await tx.set(key, value);
  },

  async putAll(tx, entries: Record<string, JSONValue>) {
    for (const [key, value] of Object.entries(entries)) {
      await tx.set(key, value);
    }
  },

  async del(tx, {key}: {key: string}) {
    await tx.del(key);
  },

  // Uses the per-tab client ID, like presence in real apps.
  async touch(tx, {at}: {at: number}) {
    await tx.set(`seen/${tx.clientID}`, at);
  },
} satisfies Mutators;
