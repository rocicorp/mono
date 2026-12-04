import {readFileSync} from 'node:fs';
import type {SecureContextOptions, SecureVersion} from 'node:tls';
import type {ClientOptions} from 'ws';
import type {ZeroConfig} from '../../config/zero-config.ts';
import type {TLSOptions} from '../http-service.ts';

/**
 * The oldest TLS version that either end of the change-streamer link accepts.
 * TLS 1.3 is the first version with the hybrid post-quantum key exchange
 * (X25519MLKEM768) that Node offers by default from v22.20, which keeps a
 * recorded replication stream confidential against a future quantum computer.
 */
const MIN_TLS_VERSION: SecureVersion = 'TLSv1.3';

/** How a `ChangeStreamerHttpClient` verifies the change-streamer over TLS. */
export type ClientTLS = {
  /** PEM certificates that are trusted instead of Node's default CAs. */
  readonly ca: string;

  /**
   * Trusts exactly the certificate in `ca`, whether or not it is self-signed,
   * and whatever host it names. This is how the workers of a
   * replication-manager verify their own change-streamer at `localhost`,
   * which its certificate is not issued for.
   */
  readonly pinned?: boolean | undefined;
};

type TLSConfig = Pick<
  ZeroConfig['changeStreamer'],
  'tlsCert' | 'tlsKey' | 'tlsCa'
>;

const PEM_PATTERN = /-----BEGIN [A-Z0-9 ]+-----/;
const IPV4_LOOPBACK_PATTERN = /^127\.\d+\.\d+\.\d+$/;
const CERTIFICATE_PATTERN =
  /-----BEGIN CERTIFICATE-----[\s\S]+?-----END CERTIFICATE-----/;

/** Returns the PEM that `value` holds, or that the file at `value` holds. */
function readPEM(flag: string, value: string): string {
  if (PEM_PATTERN.test(value)) {
    return value;
  }
  let pem;
  try {
    pem = readFileSync(value, 'utf8');
  } catch (e) {
    throw new Error(`cannot read the ${flag} file: ${String(e)}`, {cause: e});
  }
  if (!PEM_PATTERN.test(pem)) {
    throw new Error(`the ${flag} file ${value} does not contain PEM data`);
  }
  return pem;
}

/**
 * The TLS options with which a change-streamer serves its port, or
 * `undefined` if it is configured to serve plaintext.
 */
export function getServerTLS(config: TLSConfig): TLSOptions | undefined {
  const {tlsCert, tlsKey} = config;
  if (!tlsCert || !tlsKey) {
    return undefined;
  }
  return {
    cert: readPEM('--change-streamer-tls-cert', tlsCert),
    key: readPEM('--change-streamer-tls-key', tlsKey),
    minVersion: MIN_TLS_VERSION,
  };
}

/**
 * How to verify the change-streamer when connecting to it over TLS. `local`
 * is whether it is the change-streamer of this process tree.
 */
export function getClientTLS(
  config: TLSConfig,
  local: boolean,
): ClientTLS | undefined {
  const {tlsCert, tlsCa} = config;
  if (local) {
    if (!tlsCert) {
      return undefined;
    }
    // The file can hold a chain. Only the first certificate, the one that
    // identifies the change-streamer, is pinned.
    const pem = readPEM('--change-streamer-tls-cert', tlsCert);
    return {ca: CERTIFICATE_PATTERN.exec(pem)?.[0] ?? pem, pinned: true};
  }
  return tlsCa ? {ca: readPEM('--change-streamer-tls-ca', tlsCa)} : undefined;
}

/**
 * The options for an `https:` request to the change-streamer of another task,
 * which verify it as a `ChangeStreamerHttpClient` does.
 */
export function remoteRequestTLSOptions(
  config: TLSConfig,
): Pick<SecureContextOptions, 'minVersion' | 'ca'> {
  const tls = getClientTLS(config, false);
  return {minVersion: MIN_TLS_VERSION, ...(tls ? {ca: tls.ca} : {})};
}

// Node takes a returned Error as a mismatch and `undefined` as a match,
// whereas @types/ws declares the result to be a boolean.
const anyServerIdentity = (() => undefined) as unknown as NonNullable<
  ClientOptions['checkServerIdentity']
>;

/**
 * The connection options for a `wss:` connection to the change-streamer.
 * They have no effect on a `ws:` connection.
 */
export function clientTLSOptions(tls: ClientTLS | undefined): ClientOptions {
  return {
    minVersion: MIN_TLS_VERSION,
    ...(tls
      ? {
          ca: tls.ca,
          ...(tls.pinned
            ? {
                allowPartialTrustChain: true,
                checkServerIdentity: anyServerIdentity,
              }
            : {}),
        }
      : {}),
  };
}

/**
 * Whether a connection to `uri` crosses a network unencrypted, i.e. it is
 * plaintext and its host is not this one.
 */
export function isPlaintextOverNetwork(uri: URL): boolean {
  if (uri.protocol !== 'ws:' && uri.protocol !== 'http:') {
    return false;
  }
  const {hostname} = uri;
  return !(
    hostname === 'localhost' ||
    hostname === '[::1]' ||
    IPV4_LOOPBACK_PATTERN.test(hostname)
  );
}
