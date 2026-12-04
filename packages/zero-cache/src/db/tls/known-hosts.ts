import {
  RDS_CHINA,
  RDS_COMMERCIAL,
  RDS_EUSC,
  RDS_GOVCLOUD,
  SUPABASE,
} from './known-cas.gen.ts';

/**
 * A hosted Postgres provider whose server certificates zero-cache can verify
 * without any configuration: either they chain to Node's built-in roots, or
 * zero-cache ships the provider's root CAs (`ca`).
 */
export type KnownHost = {
  readonly provider: string;
  /**
   * Hostname suffixes, matched against the end of the (lower-case) hostname.
   * Each starts with `.` or `-` so that it only matches whole labels or the
   * end of a label that the provider controls.
   */
  readonly suffixes: readonly string[];
  /** Root CAs to trust in addition to Node's, as PEM. */
  readonly ca?: string | undefined;
};

/**
 * The providers that zero-cache verifies by default. A suffix appears here
 * only when every database host under it presents a certificate that chains
 * to Node's roots or to `ca`, and matches the hostname: a host that matches
 * but fails verification would fail to connect once verification is enforced.
 *
 * Hosts that do not match (IP addresses, `localhost`, tunnels, proxies, custom
 * DNS names) are not verified unless their URL or options ask for it.
 */
export const KNOWN_HOSTS: readonly KnownHost[] = [
  {
    // RDS and Aurora instances, clusters and RDS Proxy (whose certificates
    // are publicly trusted). GovCloud shares the commercial suffix.
    provider: 'aws-rds',
    suffixes: ['.rds.amazonaws.com'],
    ca: RDS_COMMERCIAL + RDS_GOVCLOUD,
  },
  {
    provider: 'aws-rds-china',
    suffixes: ['.rds.amazonaws.com.cn'],
    ca: RDS_CHINA,
  },
  {provider: 'aws-rds-eusc', suffixes: ['.rds.amazonaws.eu'], ca: RDS_EUSC},
  {
    // Direct hosts (db.<ref>.supabase.co) and the shared pooler.
    provider: 'supabase',
    suffixes: ['.supabase.co', '.pooler.supabase.com'],
    ca: SUPABASE,
  },
  {provider: 'neon', suffixes: ['.neon.tech']},
  {provider: 'planetscale', suffixes: ['.psdb.cloud']},
  {provider: 'azure', suffixes: ['.postgres.database.azure.com']},
  // <id>.<region>-postgres.render.com
  {provider: 'render', suffixes: ['-postgres.render.com']},
];

const TRAILING_DOT = /\.$/;

/** The known provider that `hostname` belongs to, if any. */
export function matchKnownHost(
  hostname: string,
  knownHosts: readonly KnownHost[] = KNOWN_HOSTS,
): KnownHost | undefined {
  const host = hostname.toLowerCase().replace(TRAILING_DOT, '');
  return knownHosts.find(({suffixes}) =>
    suffixes.some(
      suffix => host.endsWith(suffix) && host.length > suffix.length,
    ),
  );
}
