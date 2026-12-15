import {Lock} from '@rocicorp/lock';
import type {LogContext} from '@rocicorp/logger';
import {unreachable} from '../../../shared/src/asserts.ts';
import * as v from '../../../shared/src/valita.ts';
import {
  pokePartsSchema,
  type PokeEndBody,
  type PokePartBody,
  type PokeParts,
  type PokeStartBody,
} from '../../../zero-protocol/src/poke.ts';
import type {RowPatchOp} from '../../../zero-protocol/src/row-patch.ts';
import {
  serverToClient,
  type NameMapper,
} from '../../../zero-schema/src/name-mapper.ts';
import type {Schema} from '../../../zero-types/src/schema.ts';
import {isAggregateTableName} from '../../../zql/src/builder/builder.ts';
import type {
  ClientStore,
  SnapshotUpdate,
  SnapshotUpdatePart,
} from './client-store.ts';
import type {MutationTracker} from './mutation-tracker.ts';

type PokeAccumulator = {
  readonly pokeStart: PokeStartBody;
  readonly parts: PokePartBody[];
  readonly pokeEnd: PokeEndBody;
};

type ReceivingPoke = {
  readonly pokeStart: PokeStartBody;
  readonly parts: PokePartBody[];
  readonly chunks: Uint8Array[];
};

export type PokeEndResult = {
  readonly lastMutationIDChangeForSelf: number | undefined;
  readonly hasRows: boolean;
};

/**
 * Handles the multi-part format of zero pokes.
 * As an optimization it also debounces pokes, only poking Replicache with a
 * merged poke at most once per scheduled callback (using setTimeout).
 * This debouncing avoids wastefully computing separate diffs and IVM updates
 * for intermediate states. setTimeout is used instead of requestAnimationFrame
 * to ensure pokes are delivered even when the tab is in the background,
 * enabling notifications (sounds, favicon badges) to work correctly.
 */
export class PokeHandler {
  readonly #store: Pick<ClientStore, 'applySnapshotUpdate'>;
  readonly #onPokeError: (error: unknown) => void;
  readonly #clientID: string;
  readonly #lc: LogContext;
  #receivingPoke: ReceivingPoke | undefined = undefined;
  readonly #pokeBuffer: PokeAccumulator[] = [];
  #pokePlaybackLoopRunning = false;
  #lastScheduledTimestamp = 0;
  // Serializes calls to this.#store.applySnapshotUpdate otherwise we can cause out of
  // order poke errors.
  readonly #pokeLock = new Lock();
  readonly #serverToClient: NameMapper;
  readonly #mutationTracker: MutationTracker;

  constructor(
    store: Pick<ClientStore, 'applySnapshotUpdate'>,
    onPokeError: (error: unknown) => void,
    clientID: string,
    schema: Schema,
    lc: LogContext,
    mutationTracker: MutationTracker,
  ) {
    this.#store = store;
    this.#onPokeError = onPokeError;
    this.#clientID = clientID;
    this.#serverToClient = serverToClient(schema.tables);
    this.#lc = lc.withContext('PokeHandler');
    this.#mutationTracker = mutationTracker;
  }

  handlePokeStart(pokeStart: PokeStartBody) {
    if (this.#receivingPoke) {
      this.#handlePokeError(
        `pokeStart ${JSON.stringify(
          pokeStart,
        )} while still receiving  ${JSON.stringify(
          this.#receivingPoke.pokeStart,
        )} `,
      );
      return;
    }
    this.#receivingPoke = {
      pokeStart,
      parts: [],
      chunks: [],
    };
  }

  handlePokePart(pokePart: PokePartBody): number | undefined {
    if (pokePart.pokeID !== this.#receivingPoke?.pokeStart.pokeID) {
      this.#handlePokeError(
        `pokePart for ${pokePart.pokeID}, when receiving ${
          this.#receivingPoke?.pokeStart.pokeID
        }`,
      );
      return;
    }
    if (this.#receivingPoke.chunks.length > 0) {
      this.#handlePokeError('received both pokePart and binary poke chunks');
      return;
    }
    this.#receivingPoke.parts.push(pokePart);
    return pokePart.lastMutationIDChanges?.[this.#clientID];
  }

  handlePokeChunk(chunk: Uint8Array): void {
    if (!this.#receivingPoke) {
      this.#handlePokeError('received a binary poke chunk without pokeStart');
      return;
    }
    if (this.#receivingPoke.parts.length > 0) {
      this.#handlePokeError('received both pokePart and binary poke chunks');
      return;
    }
    this.#receivingPoke.chunks.push(chunk);
  }

  handlePokeEnd(pokeEnd: PokeEndBody): PokeEndResult | undefined {
    if (pokeEnd.pokeID !== this.#receivingPoke?.pokeStart.pokeID) {
      this.#handlePokeError(
        `pokeEnd for ${pokeEnd.pokeID}, when receiving ${
          this.#receivingPoke?.pokeStart.pokeID
        }`,
      );
      return;
    }
    if (pokeEnd.cancel) {
      this.#receivingPoke = undefined;
      return;
    }
    const receivingPoke = this.#receivingPoke;
    let parts = receivingPoke.parts;
    if (receivingPoke.chunks.length > 0) {
      try {
        parts = decodePokeChunks(receivingPoke.chunks);
      } catch (e) {
        this.#handlePokeError(e);
        return;
      }
    }

    const result = summarizePoke(parts, this.#clientID);
    this.#pokeBuffer.push({
      pokeStart: receivingPoke.pokeStart,
      parts,
      pokeEnd,
    });
    this.#receivingPoke = undefined;
    if (!this.#pokePlaybackLoopRunning) {
      this.#startPlaybackLoop();
    }
    return result;
  }

  handleDisconnect(): void {
    this.#lc.debug?.('clearing due to disconnect');
    this.#clear();
  }

  #startPlaybackLoop() {
    this.#lc.debug?.('starting playback loop');
    this.#pokePlaybackLoopRunning = true;
    setTimeout(this.#scheduledCallback, 0);
  }

  #scheduledCallback = async () => {
    const lc = this.#lc.withContext(
      'scheduledAt',
      Math.floor(performance.now()),
    );
    if (this.#pokeBuffer.length === 0) {
      lc.debug?.('stopping playback loop');
      this.#pokePlaybackLoopRunning = false;
      return;
    }
    setTimeout(this.#scheduledCallback, 0);
    const start = performance.now();
    lc.debug?.(
      'scheduled callback fired, processing pokes. Since last callback',
      start - this.#lastScheduledTimestamp,
    );
    this.#lastScheduledTimestamp = start;
    await this.#processPokesForFrame(lc);
    lc.debug?.('processing pokes took', performance.now() - start);
  };

  #processPokesForFrame(lc: LogContext): Promise<void> {
    return this.#pokeLock.withLock(async () => {
      const now = Date.now();
      lc.debug?.('got poke lock at', now);
      lc.debug?.('merging', this.#pokeBuffer.length);
      try {
        const merged = mergePokes(this.#pokeBuffer, this.#serverToClient);
        this.#pokeBuffer.length = 0;
        if (merged === undefined) {
          lc.debug?.('frame is empty');
          return;
        }
        const start = performance.now();
        lc.debug?.('poking replicache');
        await this.#store.applySnapshotUpdate(merged);
        lc.debug?.('poking replicache took', performance.now() - start);

        const lmid = merged.lastMutationIDChanges[this.#clientID];
        if (lmid !== undefined) {
          this.#mutationTracker.lmidAdvanced(lmid);
        }
      } catch (e) {
        this.#handlePokeError(e);
      }
    });
  }

  #handlePokeError(e: unknown) {
    if (String(e).includes('unexpected base cookie for poke')) {
      // This can happen if cookie changes due to refresh from idb due
      // to an update arriving to different tabs in the same
      // client group at very different times.  Unusual but possible.
      this.#lc.debug?.('clearing due to', e);
    } else {
      this.#lc.error?.('clearing due to unexpected poke error', e);
    }
    this.#clear();
    this.#onPokeError(e);
  }

  #clear() {
    this.#receivingPoke = undefined;
    this.#pokeBuffer.length = 0;
  }
}

function decodePokeChunks(chunks: Uint8Array[]): PokeParts {
  const decoder = new TextDecoder('utf-8', {fatal: true});
  const decoded = new Array<string>(chunks.length + 1);
  for (let i = 0; i < chunks.length; i++) {
    decoded[i] = decoder.decode(chunks[i], {stream: true});
  }
  decoded[chunks.length] = decoder.decode();
  chunks.length = 0;
  return v.parse(JSON.parse(decoded.join('')), pokePartsSchema, 'passthrough');
}

function summarizePoke(parts: PokePartBody[], clientID: string): PokeEndResult {
  let lastMutationIDChangeForSelf: number | undefined;
  let hasRows = false;
  for (const part of parts) {
    const lmid = part.lastMutationIDChanges?.[clientID];
    if (lmid !== undefined) {
      lastMutationIDChangeForSelf = lmid;
    }
    hasRows ||= Boolean(part.rowsPatch?.length);
  }
  return {lastMutationIDChangeForSelf, hasRows};
}

export function mergePokes(
  pokeBuffer: PokeAccumulator[],
  serverToClient: NameMapper,
): SnapshotUpdate | undefined {
  if (pokeBuffer.length === 0) {
    return undefined;
  }
  const {baseCookie} = pokeBuffer[0].pokeStart;
  // oxlint-disable-next-line typescript/no-non-null-assertion
  const lastPoke = pokeBuffer.at(-1)!;
  const {cookie} = lastPoke.pokeEnd;
  const mergedParts: SnapshotUpdatePart[] = [];
  const mergedLastMutationIDChanges: Record<string, number> = {};

  let prevPokeEnd = undefined;
  for (const pokeAccumulator of pokeBuffer) {
    if (
      prevPokeEnd &&
      pokeAccumulator.pokeStart.baseCookie &&
      pokeAccumulator.pokeStart.baseCookie > prevPokeEnd.cookie
    ) {
      throw Error(
        `unexpected cookie gap ${JSON.stringify(prevPokeEnd)} ${JSON.stringify(
          pokeAccumulator.pokeStart,
        )}`,
      );
    }
    prevPokeEnd = pokeAccumulator.pokeEnd;
    for (const pokePart of pokeAccumulator.parts) {
      if (pokePart.lastMutationIDChanges) {
        for (const [clientID, lastMutationID] of Object.entries(
          pokePart.lastMutationIDChanges,
        )) {
          mergedLastMutationIDChanges[clientID] = lastMutationID;
        }
      }
      let rowsPatch: RowPatchOp[] | undefined;
      if (pokePart.rowsPatch) {
        rowsPatch = [];
        for (const p of pokePart.rowsPatch) {
          const rowChange = rowsPatchOpToClientNames(p, serverToClient);
          if (rowChange) {
            rowsPatch.push(rowChange);
          }
        }
      }
      mergedParts.push({
        desiredQueriesPatches: pokePart.desiredQueriesPatches,
        gotQueriesPatch: pokePart.gotQueriesPatch,
        rowsPatch,
        mutationsPatch: pokePart.mutationsPatch,
      });
    }
  }
  return {
    baseCookie,
    cookie,
    lastMutationIDChanges: mergedLastMutationIDChanges,
    parts: mergedParts,
  };
}

/**
 * The row change with the names of the client schema, or `undefined` for a
 * row of a table the client schema does not have.
 */
function rowsPatchOpToClientNames(
  op: RowPatchOp,
  serverToClient: NameMapper,
): RowPatchOp | undefined {
  if (op.op === 'clear') {
    return op;
  }
  // A synced aggregate row belongs to a synthetic table
  // (`aggregate:<queryID>[:<alias>]`). Such tables are not in the client
  // schema, so the normal path would drop them. There is no server↔client name
  // mapping for the synthetic columns, so the row passes through as-is.
  if (isAggregateTableName(op.tableName)) {
    return op;
  }
  // Skip rows for tables not in the client schema. This can happen when
  // the server-side query AST references tables (e.g. issueNotifications)
  // that are not yet part of the client schema definition.
  const tableName = serverToClient.tableNameIfKnown(op.tableName);
  if (!tableName) {
    return undefined;
  }
  switch (op.op) {
    case 'del':
      return {
        op: 'del',
        tableName,
        id: serverToClient.row(op.tableName, op.id),
      };
    case 'put':
      return {
        op: 'put',
        tableName,
        value: serverToClient.row(op.tableName, op.value),
      };
    case 'update':
      return {
        op: 'update',
        tableName,
        id: serverToClient.row(op.tableName, op.id),
        merge: op.merge
          ? serverToClient.row(op.tableName, op.merge)
          : undefined,
        constrain: serverToClient.columns(op.tableName, op.constrain),
      };
    default:
      unreachable(op);
  }
}
