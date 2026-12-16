import type {LogContext} from '@rocicorp/logger';
import type {Store} from '../../../replicache/src/dag/store.ts';
import {
  confirmDeletedClients,
  getDeletedClients,
  type DeletedClients,
} from '../../../replicache/src/deleted-clients.ts';
import type {ClientGroupID} from '../../../replicache/src/sync/ids.ts';
import {
  withRead,
  withWrite,
} from '../../../replicache/src/with-transactions.ts';
import {assert} from '../../../shared/src/asserts.ts';
import {promiseVoid} from '../../../shared/src/resolved-promises.ts';
import type {
  DeleteClientsBody,
  DeleteClientsMessage,
} from '../../../zero-protocol/src/delete-clients.ts';
import {ErrorKind} from '../../../zero-protocol/src/error-kind.ts';
import {ErrorOrigin} from '../../../zero-protocol/src/error-origin.ts';
import {ProtocolError} from '../../../zero-protocol/src/error.ts';

function filterAndAssert(
  deletedClients: DeletedClients,
  clientGroupID: ClientGroupID,
  clientID: string,
  caller: string,
): string[] {
  const clientIDs = deletedClients
    .filter(dc => dc.clientGroupID === clientGroupID)
    .map(dc => dc.clientID);
  for (const cid of clientIDs) {
    assert(cid !== clientID, `cannot delete self in ${caller}`);
  }
  return clientIDs;
}

/**
 * Replicache will tell us when it deletes clients from the persistent storage
 * due to GC. When this happens we tell the server about the deleted clients.
 * Replicache also store the deleted clients in IDB in case the server is
 * currently offline.
 *
 * The server will reply with the client it actually deleted. When we get that
 * we remove those IDs from our local storage.
 */
export class DeleteClientsManager {
  readonly #send: (msg: DeleteClientsMessage) => void;
  readonly #lc: LogContext;
  readonly #dagStore: Store;
  readonly #clientGroupID: Promise<ClientGroupID>;
  readonly #clientID: string;

  constructor(
    send: (msg: DeleteClientsMessage) => void,
    dagStore: Store,
    lc: LogContext,
    clientGroupID: Promise<ClientGroupID>,
    clientID: string,
  ) {
    this.#send = send;
    this.#dagStore = dagStore;
    this.#lc = lc;
    this.#clientGroupID = clientGroupID;
    this.#clientID = clientID;
  }

  /**
   * This gets called by Replicache when it deletes clients from the persistent
   * storage.
   */
  async onClientsDeleted(deletedClients: DeletedClients): Promise<void> {
    this.#lc.debug?.('DeletedClientsManager, send:', deletedClients);
    const clientGroupID = await this.#clientGroupID;
    const clientIDs = filterAndAssert(
      deletedClients,
      clientGroupID,
      this.#clientID,
      'onClientsDeleted',
    );
    this.#send([
      'deleteClients',
      {
        clientIDs,
      },
    ]);
  }

  /**
   * Zero calls this after it connects to ensure that the server knows about all
   * the clients that might have been deleted locally since the last connection.
   */
  async sendDeletedClientsToServer(): Promise<void> {
    const clientGroupID = await this.#clientGroupID;
    const deleted = await withRead(this.#dagStore, dagRead =>
      getDeletedClients(dagRead),
    );

    const clientIDs = filterAndAssert(
      deleted,
      clientGroupID,
      this.#clientID,
      'sendDeletedClientsToServer',
    );

    if (clientIDs.length > 0) {
      this.#send(['deleteClients', {clientIDs}]);
      this.#lc.debug?.('DeletedClientsManager, send:', deleted);
    }
  }

  /**
   * This is called as a response to the server telling us which clients it
   * actually deleted.
   */
  clientsDeletedOnServer(deletedClients: DeleteClientsBody): Promise<void> {
    const {clientIDs = [], clientGroupIDs = []} = deletedClients;
    if (clientIDs.length > 0 || clientGroupIDs.length > 0) {
      // Get the deleted clients from the dag and remove the ones from the server.
      // then write them back to the dag.
      return withWrite(this.#dagStore, async dagWrite => {
        this.#lc.debug?.('clientsDeletedOnServer:', clientIDs, clientGroupIDs);
        await confirmDeletedClients(dagWrite, clientIDs, clientGroupIDs);
      });
    }
    return promiseVoid;
  }

  /**
   * Returns the deleted clients of this client group, to send as the client
   * connects. Throws a `ClientNotFound` {@link ProtocolError} if this client
   * is one of them: another tab's client GC collected it while this tab was
   * asleep, so its persisted state is gone.
   */
  async getDeletedClients(): Promise<DeletedClients> {
    const deletedClients = await withRead(this.#dagStore, read =>
      getDeletedClients(read),
    );
    const clientGroupID = await this.#clientGroupID;
    const inGroup = deletedClients.filter(
      d => d.clientGroupID === clientGroupID,
    );
    if (inGroup.some(d => d.clientID === this.#clientID)) {
      // A ClientNotFound error must carry a server origin to be handled as
      // one: the connection goes to error with this kind, and the connect
      // failure is logged at warn, as when zero-cache reports it.
      throw new ProtocolError({
        kind: ErrorKind.ClientNotFound,
        message: `Client ${this.#clientID} was garbage collected by another client`,
        origin: ErrorOrigin.ZeroCache,
      });
    }
    return inGroup;
  }
}
