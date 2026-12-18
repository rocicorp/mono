import type {LogLevel} from '@rocicorp/logger';
import {getErrorMessage} from '../../../shared/src/error.ts';
import {ErrorKind} from '../../../zero-protocol/src/error-kind.ts';
import {ErrorOrigin} from '../../../zero-protocol/src/error-origin.ts';
import {
  isProtocolError,
  ProtocolError,
  type ErrorBody,
} from '../../../zero-protocol/src/error.ts';

export class ProtocolErrorWithLevel extends ProtocolError {
  readonly logLevel: LogLevel;

  constructor(
    errorBody: ErrorBody,
    logLevel: LogLevel,
    options?: ErrorOptions,
  ) {
    super(errorBody, options);
    this.logLevel = logLevel;
  }
}

export function getLogLevel(error: unknown): LogLevel {
  return error instanceof ProtocolErrorWithLevel
    ? error.logLevel
    : isProtocolError(error) || isConnectionClosed(error)
      ? 'warn'
      : 'error';
}

/**
 * postgres.js rejects with this (a plain Error, not a PostgresError) when the
 * server or a proxy closes a connection. It is transient: the client
 * reconnects and resumes from its CVR.
 */
function isConnectionClosed(error: unknown): boolean {
  return (
    error instanceof Error &&
    (error as {code?: unknown}).code === 'CONNECTION_CLOSED'
  );
}

export function wrapWithProtocolError(error: unknown): ProtocolError {
  if (isProtocolError(error)) {
    return error;
  }

  return new ProtocolError(
    {
      kind: ErrorKind.Internal,
      message: getErrorMessage(error),
      origin: ErrorOrigin.ZeroCache,
    },
    {cause: error},
  );
}
