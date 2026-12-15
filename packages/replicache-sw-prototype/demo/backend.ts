import type {
  Entry,
  JSONValue,
  Mutation,
  Mutators,
  PatchOp,
  WriteTx,
} from '../src/mod.ts';
import {mutators} from './mutators.ts';

type Row = {value: JSONValue | undefined; version: number};
type Client = {clientGroupID: string; lastMutationID: number; version: number};

/**
 * A minimal Replicache backend (push/pull protocol version 1) in memory. The
 * cookie is a global version number.
 */
export class Backend {
  version = 0;
  pushes = 0;
  pulls = 0;
  readonly rows = new Map<string, Row>();
  readonly clients = new Map<string, Client>();

  entries(): Entry[] {
    return [...this.rows]
      .filter(([, row]) => row.value !== undefined)
      .map(([key, row]): Entry => [key, row.value as JSONValue])
      .sort(([a], [b]) => (a < b ? -1 : 1));
  }

  async push(body: {clientGroupID: string; mutations: Mutation[]}) {
    this.pushes++;
    const {clientGroupID} = body;
    for (const mutation of body.mutations) {
      const {clientID, id, name, args} = mutation;
      const last = this.clients.get(clientID)?.lastMutationID ?? 0;
      if (id <= last) {
        continue;
      }
      if (id !== last + 1) {
        throw new Error(`${clientID}: got mutation ${id}, want ${last + 1}`);
      }
      const version = ++this.version;
      try {
        await (mutators as Mutators)[name](this.#tx(clientID, version), args);
      } catch (e) {
        console.error('mutation failed, skipping', mutation, e);
      }
      this.clients.set(clientID, {clientGroupID, lastMutationID: id, version});
    }
  }

  pull(body: {clientGroupID: string; cookie: number | null}) {
    this.pulls++;
    const since = body.cookie ?? 0;
    const patch: PatchOp[] = [];
    for (const [key, {value, version}] of this.rows) {
      if (version > since) {
        patch.push(
          value === undefined ? {op: 'del', key} : {op: 'put', key, value},
        );
      }
    }
    const lastMutationIDChanges: Record<string, number> = {};
    for (const [clientID, client] of this.clients) {
      if (
        client.clientGroupID === body.clientGroupID &&
        client.version > since
      ) {
        lastMutationIDChanges[clientID] = client.lastMutationID;
      }
    }
    return {cookie: this.version, lastMutationIDChanges, patch};
  }

  #tx(clientID: string, version: number): WriteTx {
    const {rows} = this;
    const get = (key: string) => rows.get(key)?.value;
    return {
      clientID,
      get: key => Promise.resolve(get(key)),
      has: key => Promise.resolve(get(key) !== undefined),
      scan: ({prefix = ''} = {}) =>
        Promise.resolve(this.entries().filter(([k]) => k.startsWith(prefix))),
      set: (key, value) => {
        rows.set(key, {value, version});
        return Promise.resolve();
      },
      del: key => {
        const had = get(key) !== undefined;
        rows.set(key, {value: undefined, version});
        return Promise.resolve(had);
      },
    };
  }
}
