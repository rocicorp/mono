import {X509Certificate} from 'node:crypto';
import {LogContext, type LogSink} from '@rocicorp/logger';
import Fastify, {type FastifyInstance} from 'fastify';
import {logOptions} from '../../../otel/src/log-options.ts';
import {getLogSink} from '../../../shared/src/logging.ts';
import {parseOptions, type Config} from '../../../shared/src/options.ts';
import * as v from '../../../shared/src/valita.ts';
import {ZERO_ENV_VAR_PREFIX} from '../config/zero-config.ts';
import {isPEM, readPEM} from '../db/tls/settings.ts';
import {orTimeoutWith} from '../types/timeout.ts';
import {
  checkDatabases,
  dbCheckOptions,
  dbUrls,
  hostPort,
  type DbCheckConfig,
  type DbCheckReport,
  type DbRoleReport,
} from './db-check.ts';

export const dbCheckServerOptions = {
  dbCheck: {
    port: {
      type: v.number().optional(() => 4850),
      desc: [`The port that {bold zero-db-check serve} listens on.`],
    },

    tlsCert: {
      type: v.string().optional(),
      desc: [
        `The TLS certificate chain to serve HTTPS with, as the path to a PEM`,
        `file or as the PEM itself. Set it with {bold --db-check-tls-key} to`,
        `serve TLS 1.3 instead of plain HTTP; requests hold database URLs. The`,
        `certificate is read at startup, so restart to rotate it.`,
      ],
    },

    tlsKey: {
      type: v.string().optional(),
      desc: [
        `The private key of {bold --db-check-tls-cert}, as the path to a PEM`,
        `file or as the PEM itself.`,
      ],
    },

    maxConcurrentChecks: {
      type: v.number().optional(() => 4),
      desc: [
        `The most checks to run at once. Requests beyond it are refused`,
        `with 429 Too Many Requests.`,
      ],
    },
  },

  log: {level: logOptions.level, format: logOptions.format},
};

export type DbCheckServerConfig = Config<typeof dbCheckServerOptions>;

const TIMED_OUT = Symbol('timed-out');

/**
 * The body of `POST /check`: the zero-cache environment to check, i.e. the
 * `ZERO_*` variables a zero-cache would run with. Others are ignored.
 */
const checkRequestSchema = v.object({env: v.record(v.string())});

/**
 * Serves {@link checkDatabases} over HTTP, for a control plane that checks
 * databases from the network that zero-cache runs in:
 *
 * - `GET /`: health check.
 * - `POST /check` with `{"env": {"ZERO_UPSTREAM_DB": ..., ...}}`: responds
 *   with the {@link DbCheckReport}, or 400 with `{"error": ...}` for an
 *   invalid config.
 *
 * With `--db-check-tls-cert` and `--db-check-tls-key` it serves HTTPS, TLS 1.3
 * only; otherwise plain HTTP.
 *
 * The server has no authentication of its own: it must only be reachable by
 * its intended caller. Each request names the databases to contact, so the
 * server's network access should be no wider than zero-cache's. A CA option
 * must be PEM, never a path, so that a request cannot read the server's files.
 * Each request is logged with the hosts and ports it checked and what it
 * found, never with the database URLs (which hold credentials) or TLS options.
 */
export function createDbCheckServer(
  cfg: DbCheckServerConfig,
  {
    sink = getLogSink(cfg.log),
    check = checkDatabases,
    checkTimeoutMs = 60_000,
  }: {
    sink?: LogSink;
    check?: (lc: LogContext, cfg: DbCheckConfig) => Promise<DbCheckReport>;
    checkTimeoutMs?: number;
  } = {},
): FastifyInstance {
  const lc = new LogContext(cfg.log.level, {component: 'db-check'}, sink);
  // What a check finds is in its report, for the caller to act on. Its log
  // lines (e.g. an unverified certificate is an error to a zero-cache) would
  // only be noise here, so they are logged at debug level.
  const checkLc = new LogContext(
    cfg.log.level,
    {component: 'db-check'},
    {
      log: (_level, context, ...args) =>
        cfg.log.level === 'debug' && sink.log('debug', context, ...args),
    },
  );
  const {maxConcurrentChecks} = cfg.dbCheck;
  let running = 0;

  const tls = serverTLS(cfg.dbCheck);
  const fastify = tls
    ? // An https.Server has the interface of the http.Server that the
      // default FastifyInstance is typed with (as in http-service.ts).
      (Fastify({https: tls}) as unknown as FastifyInstance)
    : Fastify();
  if (tls) {
    const {fingerprint256} = new X509Certificate(tls.cert);
    lc.info?.(
      `serving https with the certificate with sha256 ${fingerprint256}`,
    );
  }
  fastify.get('/', (_req, reply) => reply.send('OK'));
  fastify.post('/check', async (req, reply) => {
    const parsed = parseCheckRequest(req.body);
    if ('error' in parsed) {
      // The error can quote a value from the request, so only its kind.
      lc.info?.(`refused a check: ${parsed.reason}`);
      return reply.code(400).send({error: parsed.error});
    }
    const reqLc = withHosts(lc, parsed.config);
    if (running >= maxConcurrentChecks) {
      reqLc.warn?.(`refused a check: ${running} checks in progress`);
      return reply.code(429).send({error: 'too many checks in progress'});
    }
    // The slot is held until the check settles, not until the response: a
    // check that times out keeps its connections (and maybe a temporary slot)
    // until its own timeouts end it.
    running++;
    const checking = check(checkLc, parsed.config);
    void checking.then(
      () => running--,
      () => running--,
    );
    const start = Date.now();
    try {
      const report = await orTimeoutWith(checking, checkTimeoutMs, TIMED_OUT);
      if (report === TIMED_OUT) {
        reqLc.warn?.(`check timed out after ${checkTimeoutMs} ms`);
        return reply.code(504).send({error: 'the check timed out'});
      }
      reqLc.info?.(
        `checked databases in ${Date.now() - start} ms:`,
        `upstream ${summarize(report.roles.upstream)},`,
        `cvr ${summarize(report.roles.cvr)}`,
      );
      return reply.send(report);
    } catch (e) {
      // checkDatabases() throws only for an invalid config.
      reqLc.info?.(`refused a check: invalid config`);
      return reply.code(400).send({error: String(e)});
    }
  });
  return fastify;
}

function serverTLS({
  tlsCert,
  tlsKey,
}: DbCheckServerConfig['dbCheck']):
  | {cert: string; key: string; minVersion: 'TLSv1.3'}
  | undefined {
  if (tlsCert === undefined && tlsKey === undefined) {
    return undefined;
  }
  if (tlsCert === undefined || tlsKey === undefined) {
    throw new Error(
      '--db-check-tls-cert and --db-check-tls-key must be set together',
    );
  }
  return {
    cert: readPEM('--db-check-tls-cert', tlsCert),
    key: readPEM('--db-check-tls-key', tlsKey),
    minVersion: 'TLSv1.3',
  };
}

/**
 * Adds the hosts and ports that a check contacts to its log lines: enough to
 * see which stack's databases were checked, without credentials.
 */
function withHosts(lc: LogContext, cfg: DbCheckConfig): LogContext {
  const urls = dbUrls(cfg);
  return lc
    .withContext('upstream', hostAndPort(urls.upstream))
    .withContext('cvr', hostAndPort(urls.cvr));
}

function hostAndPort(url: string): string {
  try {
    const {host, port} = hostPort(url);
    return host.includes(':') ? `[${host}]:${port}` : `${host}:${port}`;
  } catch {
    return 'invalid-url';
  }
}

/** E.g. `DB_TLS_VERIFIED, connected` or `DB_TLS_UNCHECKED, ECONNREFUSED`. */
function summarize({tls, connection}: DbRoleReport): string {
  const connected = connection.ok
    ? 'connected'
    : (connection.error.code ?? 'not connected');
  return tls ? `${tls.code}, ${connected}` : connected;
}

type ParsedRequest =
  | {config: DbCheckConfig}
  /** `reason` is safe to log: it never quotes the request. */
  | {error: string; reason: string};

function parseCheckRequest(body: unknown): ParsedRequest {
  const request = v.test(body, checkRequestSchema);
  if (!request.ok) {
    const reason = 'invalid request';
    return {reason, error: `${reason}: ${request.error}`};
  }
  let config: DbCheckConfig;
  try {
    config = parseOptions(dbCheckOptions, {
      argv: [],
      env: request.value.env,
      envNamePrefix: ZERO_ENV_VAR_PREFIX,
      emitDeprecationWarnings: false,
      logger: {},
      exit: () => {
        throw new Error('invalid options');
      },
    });
  } catch (e) {
    const reason = 'invalid config';
    return {reason, error: `${reason}: ${String(e)}`};
  }
  for (const [name, ca] of [
    ['ZERO_UPSTREAM_TLS_CA', config.upstream.tlsCa],
    ['ZERO_CVR_TLS_CA', config.cvr.tlsCa],
  ] as const) {
    // zero-cache reads a file for a value that isn't PEM.
    if (ca !== undefined && !isPEM(ca)) {
      const error = `${name} must be PEM, not a file`;
      return {reason: error, error};
    }
  }
  return {config};
}

/** Runs the server until the process exits. */
export async function runDbCheckServer(
  lc: LogContext,
  cfg: DbCheckServerConfig,
): Promise<void> {
  const server = createDbCheckServer(cfg);
  const address = await server.listen({host: '::', port: cfg.dbCheck.port});
  lc.info?.(`zero-db-check listening at ${address}`);
}
