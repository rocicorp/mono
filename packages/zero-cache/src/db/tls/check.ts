import {isIP, Socket} from 'node:net';
import {connect as tlsConnect, type TLSSocket} from 'node:tls';
import type {LogContext} from '@rocicorp/logger';
import {
  endpointKey,
  getDbTlsState,
  resolvePgTlsForCheck,
  type DbRole,
  type DbTlsState,
  type ResolvedPgTls,
} from './settings.ts';

/** A database that this process connects to. */
export type DbTarget = {
  readonly role: DbRole;
  readonly url: string;
};

/**
 * What the check found when connecting to a database server:
 *
 * - `verified`: its certificate verifies (chain and hostname), whether or not
 *   connections currently require that.
 * - `unverified`: it offers TLS, but its certificate does not verify.
 * - `tls-declined`: it does not offer TLS.
 * - `plaintext`: TLS is disabled by the URL, so it was not contacted.
 * - `unreachable`: the check could not complete a TLS handshake.
 */
export type DbTlsOutcome =
  | 'verified'
  | 'unverified'
  | 'tls-declined'
  | 'plaintext'
  | 'unreachable';

export type DbTlsCheckResult = {
  readonly roles: readonly DbRole[];
  readonly host: string;
  readonly port: number;
  /** The hostname the certificate must match. */
  readonly servername: string;
  readonly provider: string | undefined;
  readonly sslmode: string | undefined;
  /** Whether connections verify the certificate, as configured. */
  readonly connectionsVerify: boolean;
  /** Why connections verify the certificate, if they do. */
  readonly verifiedBy?: ResolvedPgTls['verifiedBy'];
  readonly outcome: DbTlsOutcome;
  /** Why the certificate does not verify, or the check failed. */
  readonly error?: string | undefined;
  readonly tlsVersion?: string | undefined;
  readonly cipher?: string | undefined;
  /**
   * The key exchange group, e.g. `X25519`, or `X25519MLKEM768` for the hybrid
   * post-quantum one, which Node does not name: it reports no ephemeral key
   * info for it, so a TLS 1.3 handshake without one is taken to be hybrid.
   */
  readonly keyExchange?: string | undefined;
};

/**
 * A stable code for each kind of check result, logged with it, for tools
 * that act on these log lines. The messages may change; these do not.
 *
 * - `DB_TLS_VERIFIED`: the certificate verifies, and connections check it.
 * - `DB_TLS_VERIFIABLE`: the certificate verifies, but connections do not
 *   check it.
 * - `DB_TLS_UNVERIFIED`: the certificate does not verify, and connections do
 *   not check it. Setting the database's CA (and servername) would fix it.
 * - `DB_TLS_VERIFY_FAILED`: the certificate does not verify, but connections
 *   check it, so they fail.
 * - `DB_TLS_DECLINED`: the server does not offer TLS.
 * - `DB_TLS_PLAINTEXT`: the URL disables TLS.
 * - `DB_TLS_UNCHECKED`: the check could not complete.
 */
export type DbTlsCheckCode =
  | 'DB_TLS_VERIFIED'
  | 'DB_TLS_VERIFIABLE'
  | 'DB_TLS_UNVERIFIED'
  | 'DB_TLS_VERIFY_FAILED'
  | 'DB_TLS_DECLINED'
  | 'DB_TLS_PLAINTEXT'
  | 'DB_TLS_UNCHECKED';

export function dbTlsCheckCode(r: DbTlsCheckResult): DbTlsCheckCode {
  switch (r.outcome) {
    case 'verified':
      return r.connectionsVerify ? 'DB_TLS_VERIFIED' : 'DB_TLS_VERIFIABLE';
    case 'unverified':
      return r.connectionsVerify ? 'DB_TLS_VERIFY_FAILED' : 'DB_TLS_UNVERIFIED';
    case 'tls-declined':
      return 'DB_TLS_DECLINED';
    case 'plaintext':
      return 'DB_TLS_PLAINTEXT';
    case 'unreachable':
      return 'DB_TLS_UNCHECKED';
  }
}

const IPV6_BRACKETS = /^\[(.*)\]$/;
const IPV4_LOOPBACK = /^127\.\d+\.\d+\.\d+$/;

/** Whether connections to `host` stay on this machine. */
function isLoopback(host: string): boolean {
  return host === 'localhost' || host === '::1' || IPV4_LOOPBACK.test(host);
}

// https://www.postgresql.org/docs/current/protocol-message-formats.html#PROTOCOL-MESSAGE-FORMATS-SSLREQUEST
const SSL_REQUEST = Buffer.from([0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]);
const DEFAULT_TIMEOUT_MS = 10_000;

type Handshake =
  | {outcome: 'tls-declined' | 'unreachable'; error?: string}
  | {outcome: 'verified' | 'unverified'; socket: TLSSocket; error?: string};

/**
 * Sends Postgres's `SSLRequest` and completes a TLS handshake, without
 * starting a session or authenticating.
 */
function handshake(
  host: string,
  port: number,
  options: {ca?: string[] | undefined; servername: string},
  timeoutMs: number,
): Promise<Handshake> {
  return new Promise(resolve => {
    const raw = new Socket();
    let tlsSocket: TLSSocket | undefined;
    const done = (h: Handshake) => {
      clearTimeout(timer);
      if (h.outcome !== 'verified' && h.outcome !== 'unverified') {
        tlsSocket?.destroy();
        raw.destroy();
      }
      resolve(h);
    };
    const timer = setTimeout(done, timeoutMs, {
      outcome: 'unreachable',
      error: 'timeout',
    });
    const fail = (e: Error & {code?: string}) =>
      done({outcome: 'unreachable', error: e.code ?? e.message});

    raw.once('error', fail);
    raw.connect({host, port}, () => raw.write(SSL_REQUEST));
    raw.once('data', reply => {
      if (reply[0] !== 0x53 /* S */) {
        done({outcome: 'tls-declined'});
        return;
      }
      raw.removeAllListeners('error');
      const s = tlsConnect({
        socket: raw,
        // Node checks the certificate against the servername, or against
        // `localhost` when there is none, as postgres.js does for IPs.
        ...(isIP(options.servername) ? {} : {servername: options.servername}),
        ...(options.ca ? {ca: options.ca} : {}),
        rejectUnauthorized: false,
      });
      tlsSocket = s;
      s.once('error', fail);
      s.once('secureConnect', () =>
        done(
          s.authorized
            ? {outcome: 'verified', socket: s}
            : {
                outcome: 'unverified',
                socket: s,
                error: String(s.authorizationError),
              },
        ),
      );
    });
  });
}

function keyExchange(socket: TLSSocket): string | undefined {
  const info = socket.getEphemeralKeyInfo();
  if (info && 'name' in info && info.name) {
    return info.name;
  }
  return socket.getProtocol() === 'TLSv1.3' ? 'X25519MLKEM768' : undefined;
}

/**
 * Connects to each distinct database server in `targets` and logs whether its
 * certificate verifies, how connections to it are secured, and the key
 * exchange. Problems that the configuration can fix are logged as warnings,
 * and certificates that fail where connections require verification as
 * errors. Never throws.
 *
 * Databases on one server share its certificate, so each server is contacted
 * once. Each database's URL still decides how its own connections are
 * secured, so databases whose URLs differ there are logged separately.
 */
export function checkDbTls(
  lc: LogContext,
  targets: readonly DbTarget[],
  {
    tlsState = getDbTlsState(),
    timeoutMs = DEFAULT_TIMEOUT_MS,
  }: {tlsState?: DbTlsState; timeoutMs?: number} = {},
): Promise<DbTlsCheckResult[]> {
  if (tlsState.mode === 'off') {
    return Promise.resolve([]);
  }
  const byEndpoint = new Map<string, DbTarget[]>();
  for (const target of targets) {
    const key = endpointKey(target.url);
    if (key === undefined) {
      continue;
    }
    const entry = byEndpoint.get(key);
    if (entry) {
      entry.push(target);
    } else {
      byEndpoint.set(key, [target]);
    }
  }
  return Promise.all(
    Array.from(byEndpoint.values(), async endpointTargets => {
      let results: DbTlsCheckResult[];
      try {
        results = await checkEndpoint(endpointTargets, tlsState, timeoutMs);
      } catch (e) {
        const roles = endpointTargets.map(t => t.role).join(', ');
        lc.warn?.(`database TLS check failed for ${roles}`, e);
        return [];
      }
      for (const result of results) {
        logResult(lc, result);
      }
      return results;
    }),
  ).then(results => results.flat());
}

/**
 * Checks one server, returning a result for each distinct way that the
 * databases on it connect.
 */
async function checkEndpoint(
  targets: readonly DbTarget[],
  tlsState: DbTlsState,
  timeoutMs: number,
): Promise<DbTlsCheckResult[]> {
  const policies = new Map<
    string,
    {roles: DbRole[]; resolved: ReturnType<typeof resolvePgTlsForCheck>}
  >();
  for (const {role, url} of targets) {
    const resolved = resolvePgTlsForCheck(url, tlsState);
    const policy = [
      resolved.ssl === false,
      resolved.sslmode,
      resolved.verifiedBy,
    ].join('|');
    const entry = policies.get(policy);
    if (entry) {
      entry.roles.push(role);
    } else {
      policies.set(policy, {roles: [role], resolved});
    }
  }
  const all = [...policies.values()];
  // The servername and the CAs to verify with are per server, so any
  // database's will do.
  const {servername, verifying} = all[0].resolved;
  const {hostname, port: portString} = new URL(targets[0].url);
  const host = hostname.replace(IPV6_BRACKETS, '$1');
  const port = Number(portString || 5432);

  // Contact the server only if some database on it uses TLS.
  const h = all.some(({resolved}) => resolved.ssl !== false)
    ? await handshake(host, port, {ca: verifying.ca, servername}, timeoutMs)
    : undefined;
  const tls =
    h && 'socket' in h
      ? {
          tlsVersion: h.socket.getProtocol() ?? undefined,
          cipher: h.socket.getCipher()?.name,
          keyExchange: keyExchange(h.socket),
        }
      : {};
  if (h && 'socket' in h) {
    h.socket.destroy();
  }

  return all.map(({roles, resolved}): DbTlsCheckResult => {
    const base = {
      roles,
      host,
      port,
      servername,
      provider: resolved.knownHost?.provider,
      sslmode: resolved.sslmode,
      connectionsVerify: resolved.verified,
      verifiedBy: resolved.verifiedBy,
    };
    if (resolved.ssl === false || h === undefined) {
      return {...base, outcome: 'plaintext'};
    }
    return {...base, outcome: h.outcome, error: h.error, ...tls};
  });
}

/** Logs a check result. Exported for testing. */
export function logResult(baseLc: LogContext, r: DbTlsCheckResult) {
  // Unencrypted or unverified connections to this machine (e.g. a local
  // development database) cross no network, so they are not warned about.
  // (The logger's methods must be called on it, not copied.)
  const info = (...args: unknown[]) => baseLc.info?.(...args);
  const lc = {
    info,
    warn: isLoopback(r.host)
      ? info
      : (...args: unknown[]) => baseLc.warn?.(...args),
    error: (...args: unknown[]) => baseLc.error?.(...args),
  };
  const what = `${r.roles.join(', ')} database at ${r.host}:${r.port}`;
  const option = (name: string) =>
    r.roles.map(role => `--${role}-${name}`).join(' / ');
  // A certificate is issued to hostnames, so a database reached by IP
  // address verifies only with its hostname as the servername.
  const servernameHint = isIP(r.servername)
    ? `${option('tls-servername')} to the hostname in its certificate, ` +
      `since it is reached by IP address`
    : `${option('tls-servername')} if it is reached through a proxy`;
  const details = {
    code: dbTlsCheckCode(r),
    servername: r.servername,
    provider: r.provider ?? null,
    sslmode: r.sslmode ?? null,
    connectionsVerify: r.connectionsVerify,
    ...(r.verifiedBy ? {verifiedBy: r.verifiedBy} : {}),
    outcome: r.outcome,
    // Not `error`, which log processors may take as the line's text.
    ...(r.error ? {tlsError: r.error} : {}),
    ...(r.tlsVersion ? {tlsVersion: r.tlsVersion} : {}),
    ...(r.cipher ? {cipher: r.cipher} : {}),
    ...(r.keyExchange ? {keyExchange: r.keyExchange} : {}),
  };
  switch (r.outcome) {
    case 'plaintext':
      lc.warn?.(
        `database TLS: connections to the ${what} are unencrypted (sslmode=${r.sslmode})`,
        details,
      );
      return;
    case 'tls-declined':
      // Only prefer falls back to plaintext, and not when the connection
      // verifies (which needs TLS) in its place.
      if (
        !r.connectionsVerify &&
        (r.sslmode === undefined || r.sslmode === 'prefer')
      ) {
        lc.warn?.(
          `database TLS: the ${what} does not offer TLS, so connections to it ` +
            `are unencrypted`,
          details,
        );
      } else {
        lc.error?.(
          `database TLS: the ${what} does not offer TLS, which ` +
            (r.connectionsVerify
              ? `verified connections require`
              : `sslmode=${r.sslmode} requires`) +
            `, so connections to it will fail`,
          details,
        );
      }
      return;
    case 'unreachable':
      lc.warn?.(`database TLS: could not check the ${what}`, details);
      return;
    case 'verified':
      if (r.connectionsVerify) {
        lc.info?.(`database TLS: the ${what} is verified`, details);
      } else {
        lc.warn?.(
          `database TLS: the certificate of the ${what} is valid, but ` +
            `connections to it do not verify it. Set sslmode=verify-full` +
            (r.provider ? ` or ZERO_DB_TLS_VERIFY=enforce` : '') +
            ` to verify it.`,
          details,
        );
      }
      return;
    case 'unverified':
      if (r.connectionsVerify) {
        lc.error?.(
          `database TLS: the certificate of the ${what} does not verify ` +
            `(${r.error}), so connections to it will fail. ` +
            failureHint(r, option, servernameHint),
          details,
        );
      } else {
        lc.warn?.(
          `database TLS: connections to the ${what} do not verify its ` +
            `certificate, and it would not verify (${r.error}). ` +
            (r.provider
              ? `This is unexpected for ${r.provider}; please report it.`
              : `Set ${option('tls-ca')} to its root CA, and ${servernameHint}.`),
          details,
        );
      }
      return;
  }
}

/** What to do about a certificate that fails where connections verify. */
function failureHint(
  r: DbTlsCheckResult,
  option: (name: string) => string,
  servernameHint: string,
): string {
  const optOut =
    `To connect without verifying, set sslmode=no-verify in its URL, ` +
    `or ZERO_DB_TLS_VERIFY=log.`;
  switch (r.verifiedBy) {
    case 'enforce':
      return (
        `It is verified because ZERO_DB_TLS_VERIFY=enforce (the default) ` +
        `verifies ${r.provider} databases; this failure is unexpected, ` +
        `please report it. ${optOut}`
      );
    case 'options':
      return isIP(r.servername)
        ? `Check ${option('tls-ca')}, and set ${servernameHint}.`
        : `Check ${option('tls-ca')} and ${option('tls-servername')}.`;
    default:
      return (
        `Set ${option('tls-ca')} to its root CA, and ${servernameHint}, ` +
        `or change sslmode=${r.sslmode} in its URL.`
      );
  }
}

/**
 * The hybrid post-quantum key exchange (X25519MLKEM768) needs OpenSSL 3.5,
 * which Node bundles from 22.20.
 */
export function checkTlsRuntime(
  lc: LogContext,
  versions: {node: string; openssl: string} = process.versions,
) {
  const [major = 0, minor = 0] = versions.openssl.split('.').map(Number);
  if (major < 3 || (major === 3 && minor < 5)) {
    lc.warn?.(
      `Node ${versions.node} uses OpenSSL ${versions.openssl}, which does not ` +
        `offer post-quantum key exchange to databases and other TLS servers. ` +
        `Use Node 22.20 or later.`,
    );
  }
}
