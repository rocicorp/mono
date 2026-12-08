import {readFileSync} from 'node:fs';
import * as tls from 'node:tls';
import {matchKnownHost, type KnownHost} from './known-hosts.ts';

/**
 * How zero-cache verifies the certificates of the databases it connects to:
 *
 * - `off`: as the URL's `sslmode` says, with no verification unless it asks
 *   for `verify-ca` or `verify-full`.
 * - `log`: the same, and at startup zero-cache checks whether each database's
 *   certificate would verify, and logs the result.
 * - `enforce` (the default): the same check, and connections to known hosted
 *   providers (see `known-hosts.ts`) verify the certificate chain and
 *   hostname, even if the URL says `prefer`, `require` or `allow`, or nothing.
 */
type DbTlsVerifyMode = 'off' | 'log' | 'enforce';

const DEFAULT_DB_TLS_VERIFY_MODE: DbTlsVerifyMode = 'enforce';

/** The TLS settings of one database. */
type DbTlsOptions = {
  /** Extra CA certificates to trust, as the path to a PEM file or the PEM. */
  tlsCa?: string | undefined;
  /** The hostname to verify the certificate against, and to send as SNI. */
  tlsServername?: string | undefined;
};

export type DbRole = 'upstream' | 'cvr' | 'change';

/**
 * The subset of the zero config that determines database TLS. Tools that
 * connect to only some of the databases leave the others out.
 */
export type DbTlsConfig = {
  dbTlsVerify?: DbTlsVerifyMode | undefined;
  upstream?:
    | ({db?: string | undefined; type?: string | undefined} & DbTlsOptions)
    | undefined;
  cvr?: ({db?: string | undefined} & DbTlsOptions) | undefined;
  change?: ({db?: string | undefined} & DbTlsOptions) | undefined;
};

/** The TLS settings for one server, i.e. one host and port. */
type EndpointTls = {
  /** Extra CA certificates as PEM. */
  readonly ca?: string | undefined;
  readonly servername?: string | undefined;
};

export type DbTlsState = {
  readonly mode: DbTlsVerifyMode;
  /** Keyed by {@link endpointKey}. */
  readonly endpoints: ReadonlyMap<string, EndpointTls>;
};

const PEM_PATTERN = /-----BEGIN [A-Z0-9 ]+-----/;

/** Whether `value` holds PEM data, rather than naming a file. */
export function isPEM(value: string): boolean {
  return PEM_PATTERN.test(value);
}

/** Returns the PEM that `value` holds, or that the file at `value` holds. */
export function readPEM(flag: string, value: string): string {
  if (isPEM(value)) {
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
 * Identifies the server that a connection URI points to. TLS settings apply
 * per server, so connections that add parameters to a configured URI still
 * get its settings. Returns `undefined` for a URI that cannot be parsed.
 */
export function endpointKey(connectionURI: string): string | undefined {
  let url: URL;
  try {
    url = new URL(connectionURI);
  } catch {
    return undefined;
  }
  if (!url.hostname) {
    return undefined;
  }
  return `${url.hostname.toLowerCase()}:${url.port || '5432'}`;
}

/**
 * Resolves the TLS settings of the configured databases. A database whose URL
 * is the same server as an earlier one (e.g. a CVR database that defaults to
 * the upstream database) inherits the earlier one's settings; it is an error
 * for them to conflict.
 */
export function makeDbTlsState(config: DbTlsConfig): DbTlsState {
  const endpoints = new Map<string, EndpointTls & {role: DbRole}>();
  const {upstream = {}, cvr = {}, change = {}} = config;
  // The CVR and change databases default to the upstream database (see
  // normalizeZeroConfig()), which is resolved later than this.
  const upstreamDb = upstream.type === 'custom' ? undefined : upstream.db;
  const roles: [DbRole, string | undefined, DbTlsOptions][] = [
    ['upstream', upstreamDb, upstream],
    ['cvr', cvr.db ?? upstreamDb, cvr],
    ['change', change.db ?? upstreamDb, change],
  ];
  for (const [role, db, {tlsCa, tlsServername}] of roles) {
    const key = db === undefined ? undefined : endpointKey(db);
    if (key === undefined) {
      if (tlsCa !== undefined || tlsServername !== undefined) {
        throw new Error(
          `--${role}-tls-ca and --${role}-tls-servername require a Postgres ` +
            `--${role}-db URL`,
        );
      }
      continue;
    }
    const ca =
      tlsCa === undefined ? undefined : readPEM(`--${role}-tls-ca`, tlsCa);
    const existing = endpoints.get(key);
    if (!existing) {
      endpoints.set(key, {role, ca, servername: tlsServername});
      continue;
    }
    for (const [name, mine, theirs] of [
      ['tls-ca', ca, existing.ca],
      ['tls-servername', tlsServername, existing.servername],
    ] as const) {
      if (mine !== undefined && theirs !== undefined && mine !== theirs) {
        throw new Error(
          `--${role}-${name} differs from --${existing.role}-${name}, but ` +
            `both databases are on ${key}`,
        );
      }
    }
    endpoints.set(key, {
      role: existing.role,
      ca: existing.ca ?? ca,
      servername: existing.servername ?? tlsServername,
    });
  }
  return {
    mode: config.dbTlsVerify ?? DEFAULT_DB_TLS_VERIFY_MODE,
    endpoints: new Map(
      Array.from(endpoints, ([key, {ca, servername}]) => [
        key,
        {ca, servername},
      ]),
    ),
  };
}

let state: DbTlsState = {
  mode: DEFAULT_DB_TLS_VERIFY_MODE,
  endpoints: new Map(),
};

/**
 * Sets the database TLS settings of this process. Called whenever the zero
 * config is loaded, which every worker does before connecting to a database.
 */
export function configureDbTls(config: DbTlsConfig): DbTlsState {
  state = makeDbTlsState(config);
  return state;
}

export function getDbTlsState(): DbTlsState {
  return state;
}

/** The `ssl` option of postgres.js when the certificate is verified. */
export type PgTlsOptions = {
  rejectUnauthorized: boolean;
  /** Replaces Node's trusted CAs, so it includes them. */
  ca?: string[] | undefined;
  servername?: string | undefined;
};

/** The `ssl` option passed to postgres.js. */
type PgSsl = false | 'prefer' | 'require' | 'allow' | PgTlsOptions;

/** How zero-cache connects to one database server. */
export type ResolvedPgTls = {
  readonly ssl: PgSsl;
  /** Whether the certificate chain and hostname are verified. */
  readonly verified: boolean;
  /** The hostname that the certificate must match, and the SNI. */
  readonly servername: string;
  /** The provider that `servername` belongs to, if it is a known one. */
  readonly knownHost: KnownHost | undefined;
  /** The URL's `sslmode` (or `ssl`), if it has one. */
  readonly sslmode: string | undefined;
  /**
   * What makes the connection verify the certificate: the URL's `sslmode`, a
   * configured `tls-ca` or `tls-servername`, or `enforce` mode for a known
   * provider. `undefined` if it is not verified.
   */
  readonly verifiedBy: 'sslmode' | 'options' | 'enforce' | undefined;
};

const UNVERIFIED_MODES = new Set(['prefer', 'require', 'allow']);
const IPV6_BRACKETS = /^\[(.*)\]$/;

/** Node's default CAs, including any from `NODE_EXTRA_CA_CERTS`. */
function defaultCAs(): string[] {
  return tls.getCACertificates?.('default') ?? [...tls.rootCertificates];
}

/**
 * Resolves how to connect to the database at `connectionURI`:
 *
 * - `sslmode=disable` (or `ssl=false`): plaintext.
 * - `sslmode=no-verify`: TLS without verification, an explicit opt-out.
 * - `sslmode=verify-ca`, `verify-full`, or any other value: verified.
 * - `sslmode=prefer` (the default), `require` or `allow`: verified if the
 *   server has a `tls-ca` or `tls-servername` configured, or if it is a known
 *   provider and the mode is `enforce`; otherwise as postgres.js does, without
 *   verification.
 *
 * Verified connections trust Node's default CAs, the known provider's CAs and
 * any configured `tls-ca`. Note that postgres.js checks the hostname for
 * `verify-ca` too, unlike libpq.
 */
export function resolvePgTls(
  connectionURI: string,
  {mode, endpoints}: DbTlsState = state,
): ResolvedPgTls {
  const url = new URL(connectionURI);
  const sslmode =
    url.searchParams.get('ssl') ?? url.searchParams.get('sslmode') ?? undefined;
  const key = endpointKey(connectionURI);
  const endpoint = key === undefined ? undefined : endpoints.get(key);
  // A URL's IPv6 hostname is in brackets, which are not part of the address.
  const servername =
    endpoint?.servername ?? url.hostname.replace(IPV6_BRACKETS, '$1');
  const knownHost = matchKnownHost(servername);
  const result = (
    ssl: PgSsl,
    verifiedBy: ResolvedPgTls['verifiedBy'],
  ): ResolvedPgTls => ({
    ssl,
    verified: verifiedBy !== undefined,
    servername,
    knownHost,
    sslmode,
    verifiedBy,
  });

  if (sslmode === 'disable' || sslmode === 'false') {
    return result(false, undefined);
  }
  if (sslmode === 'no-verify') {
    // postgres.js spreads these over its own options, so an absent
    // servername must be left out rather than undefined, or it replaces the
    // SNI (which e.g. Neon routes on).
    return result(
      {
        rejectUnauthorized: false,
        ...(endpoint?.servername ? {servername: endpoint.servername} : {}),
      },
      undefined,
    );
  }
  const verifiedBy =
    sslmode !== undefined && !UNVERIFIED_MODES.has(sslmode)
      ? 'sslmode'
      : endpoint?.ca !== undefined || endpoint?.servername !== undefined
        ? 'options'
        : mode === 'enforce' && knownHost !== undefined
          ? 'enforce'
          : undefined;
  if (verifiedBy === undefined) {
    return result(
      (sslmode ?? 'prefer') as 'prefer' | 'require' | 'allow',
      undefined,
    );
  }
  return result(verifyingOptions(endpoint, knownHost), verifiedBy);
}

/** The postgres.js `ssl` option that verifies `endpoint`'s certificate. */
function verifyingOptions(
  endpoint: EndpointTls | undefined,
  knownHost: KnownHost | undefined,
): PgTlsOptions {
  const extraCAs = [knownHost?.ca, endpoint?.ca].filter(ca => ca !== undefined);
  return {
    rejectUnauthorized: true,
    ...(extraCAs.length ? {ca: [...defaultCAs(), ...extraCAs]} : {}),
    ...(endpoint?.servername ? {servername: endpoint.servername} : {}),
  };
}

/**
 * Like {@link resolvePgTls}, but also returns the `ssl` option with which the
 * connection's certificate would be verified, whether or not it is.
 */
export function resolvePgTlsForCheck(
  connectionURI: string,
  tlsState: DbTlsState = state,
): ResolvedPgTls & {readonly verifying: PgTlsOptions} {
  const resolved = resolvePgTls(connectionURI, tlsState);
  const key = endpointKey(connectionURI);
  const endpoint = key === undefined ? undefined : tlsState.endpoints.get(key);
  return {
    ...resolved,
    verifying: verifyingOptions(endpoint, resolved.knownHost),
  };
}
