import {randomUUID} from 'node:crypto';
import {request as httpRequest, type IncomingHttpHeaders} from 'node:http';
import {request as httpsRequest} from 'node:https';
import type {Profiler} from 'node:inspector';
import type {LogContext} from '@rocicorp/logger';
import type {FastifyReply, FastifyRequest} from 'fastify';
import {resolver} from '../../../shared/src/resolver.ts';
import {sleep} from '../../../shared/src/sleep.ts';
import type {NormalizedZeroConfig} from '../config/normalize.ts';
import {
  singleProcessMode,
  subscribeToMessageType,
  type ProfileResponse,
  type ProfileResponseMessage,
  type Worker,
} from '../types/processes.ts';
import {CpuProfiler} from '../types/profiler.ts';
import {URLParams} from '../types/url-params.ts';
import {authorizeAdminRequest} from './admin-auth.ts';
import {remoteRequestTLSOptions} from './change-streamer/tls.ts';

/**
 * Serves CPU profiles. This is available to the operator password as well as
 * the admin password (see `--operator-password`), so it must never serve
 * application data to `operator` access.
 *
 * A V8 CPU profile describes code, not data: function names, script URLs and
 * positions, and sample timings. The exception is a regular expression, which
 * V8 names after its source (`RegExp: <source>`). zero-cache compiles `LIKE`
 * and `ILIKE` patterns from client queries into regular expressions, so their
 * sources are redacted for `operator` access. See {@link redactProfile}.
 */
export async function handleProfzRequest(
  lc: LogContext,
  config: Pick<NormalizedZeroConfig, 'adminPassword' | 'operatorPassword'>,
  req: FastifyRequest,
  res: FastifyReply,
  getWorker?: (() => Promise<Worker>) | undefined,
  forcedWorker?: string | undefined,
  localProcessName: string = 'dispatcher',
): Promise<void> {
  const access = authorizeAdminRequest(
    lc,
    config,
    req,
    res,
    'Profz Protected Area',
    'operator',
  );
  if (access === undefined) {
    return;
  }

  const params = new URLParams(new URL(req.url, 'http://localhost'));
  const rawDuration =
    params.getInteger('duration', false) ??
    params.getInteger('seconds', false) ??
    5;
  const durationSec = Math.max(1, Math.min(60, rawDuration));
  const durationMs = durationSec * 1000;
  const targetWorker = forcedWorker ?? params.get('worker', false) ?? undefined;
  const targetWorkerIndex = params.getInteger('index', false) ?? undefined;
  const id = randomUUID();

  const responses = new Map<string, unknown>();

  // Profile dispatcher / local process if requested, when profiling all processes,
  // or when no worker dispatcher is available (single process / standalone mode)
  const shouldProfileLocal =
    singleProcessMode() ||
    getWorker === undefined ||
    targetWorker === undefined ||
    targetWorker === localProcessName;

  const localProfilePromise = shouldProfileLocal
    ? CpuProfiler.profile(durationMs).catch(err => {
        lc.warn?.('Failed to capture local CPU profile:', err);
        return null;
      })
    : Promise.resolve(null);

  if (!singleProcessMode() && getWorker !== undefined) {
    try {
      const worker = await getWorker();
      const onMessage = (msg: ProfileResponse) => {
        if (msg.id === id && msg.profile) {
          responses.set(msg.name, msg.profile);
        } else if (msg.id === id && msg.error) {
          lc.warn?.(`Worker ${msg.name} profile error: ${msg.error}`);
        }
      };

      // The worker is long-lived (and shared across requests), so the
      // per-request handler must be removed once this request is done.
      const unsubscribe = subscribeToMessageType<ProfileResponseMessage>(
        worker,
        'profileResponse',
        onMessage,
      );
      try {
        worker.send([
          'profile',
          {
            id,
            durationMs,
            worker:
              targetWorker === localProcessName ? '__none__' : targetWorker,
            workerIndex: targetWorkerIndex,
          },
        ]);

        // Wait for profile duration, then wait for child workers to transfer
        // profiles over IPC. Under heavy production load, serializing and sending
        // large CPU profiles can take several seconds.
        const graceMs =
          params.getInteger('graceMs', false) ??
          params.getInteger('timeout', false) ??
          5000;
        await sleep(durationMs);

        const pollMs = 50;
        let waited = 0;
        let lastCount = responses.size;
        let quietMs = 0;
        while (waited < graceMs) {
          await sleep(pollMs);
          waited += pollMs;

          if (targetWorker && targetWorker !== 'all') {
            const hasTarget = [...responses.keys()].some(
              name =>
                name === targetWorker || name.startsWith(`${targetWorker}-`),
            );
            if (hasTarget) {
              break;
            }
          } else if (responses.size !== lastCount) {
            lastCount = responses.size;
            quietMs = 0;
          } else if (responses.size > 0) {
            quietMs += pollMs;
            if (quietMs >= 400) {
              break;
            }
          }
        }
      } finally {
        unsubscribe();
      }
    } catch (err) {
      lc.warn?.('Failed to dispatch profile request to child workers:', err);
    }
  }

  const localProfile = await localProfilePromise;
  if (localProfile) {
    const localName =
      targetWorker ?? (singleProcessMode() ? 'zero-cache' : localProcessName);
    responses.set(localName, localProfile);
  }

  if (access === 'operator') {
    for (const [name, prof] of responses) {
      responses.set(name, redactProfile(prof));
    }
  }

  // If a single specific worker was requested, return that profile directly
  if (targetWorker !== undefined && targetWorker !== 'all') {
    let matchedProfile = responses.get(targetWorker);
    if (!matchedProfile) {
      // Try matching by prefix or substring (e.g. 'syncer' matches 'syncer-0')
      for (const [name, prof] of responses.entries()) {
        if (name === targetWorker || name.startsWith(`${targetWorker}-`)) {
          matchedProfile = prof;
          break;
        }
      }
    }

    if (matchedProfile) {
      void res
        .header('Content-Type', 'application/json')
        .header(
          'Content-Disposition',
          `attachment; filename="${targetWorker}.cpuprofile"`,
        )
        .send(matchedProfile);
      return;
    }

    void res.code(404).send({
      error: `No profile captured for worker "${targetWorker}". Available: ${[...responses.keys()].join(', ')}`,
    });
    return;
  }

  // Default (Option A): Return multi-process profile bundle as a JSON map
  const bundle: Record<string, unknown> = {};
  for (const [name, prof] of responses.entries()) {
    bundle[name] = prof;
  }

  void res
    .header('Content-Type', 'application/json')
    .header(
      'Content-Disposition',
      `attachment; filename="zero-profile-bundle-${Date.now()}.json"`,
    )
    .send(bundle);
}

export async function handleProfrmzRequest(
  lc: LogContext,
  config: NormalizedZeroConfig,
  req: FastifyRequest,
  res: FastifyReply,
  getWorker?: (() => Promise<Worker>) | undefined,
): Promise<void> {
  if (
    authorizeAdminRequest(
      lc,
      config,
      req,
      res,
      'Profrmz Protected Area',
      'operator',
    ) === undefined
  ) {
    return;
  }

  // In distributed mode, proxy to the upstream Replication Manager. The
  // credentials are forwarded, and the Replication Manager's /profz decides
  // for itself what access they grant (and so what to redact).
  if (config.changeStreamer.uri) {
    const upstreamURL = new URL('/profz', config.changeStreamer.uri);
    if (upstreamURL.protocol === 'ws:') {
      upstreamURL.protocol = 'http:';
    } else if (upstreamURL.protocol === 'wss:') {
      upstreamURL.protocol = 'https:';
    }
    const incomingURL = new URL(req.url, 'http://localhost');
    for (const [key, value] of incomingURL.searchParams.entries()) {
      upstreamURL.searchParams.set(key, value);
    }

    try {
      const headers: Record<string, string> = {};
      if (req.headers.authorization) {
        headers.authorization = req.headers.authorization;
      }
      // The Replication Manager is verified as it is for replication (e.g.
      // against --change-streamer-tls-ca), which fetch() has no option for.
      const response = await get(
        upstreamURL,
        headers,
        remoteRequestTLSOptions(config.changeStreamer),
      );

      res.code(response.status);
      const contentType = response.headers['content-type'];
      if (contentType) {
        res.header('content-type', contentType);
      }
      const contentDisposition = response.headers['content-disposition'];
      if (contentDisposition) {
        res.header('content-disposition', contentDisposition);
      }

      return res.send(response.body);
    } catch (err) {
      lc.error?.(`Failed to proxy /profrmz to RM at ${upstreamURL}:`, err);
      return res.code(502).send({
        error: `Failed to proxy profiling request to RM at ${upstreamURL}: ${String(err)}`,
      });
    }
  }

  // In single-node mode, profile local change-streamer / RM process
  return handleProfzRequest(lc, config, req, res, getWorker, 'change-streamer');
}

type UpstreamResponse = {
  status: number;
  headers: IncomingHttpHeaders;
  body: string;
};

function get(
  url: URL,
  headers: Record<string, string>,
  tls: ReturnType<typeof remoteRequestTLSOptions>,
): Promise<UpstreamResponse> {
  const {promise, resolve, reject} = resolver<UpstreamResponse>();
  const req =
    url.protocol === 'https:'
      ? httpsRequest(url, {method: 'GET', headers, ...tls})
      : httpRequest(url, {method: 'GET', headers});
  req.on('response', res => {
    const chunks: Buffer[] = [];
    res.on('data', (chunk: Buffer) => chunks.push(chunk));
    res.on('end', () =>
      resolve({
        status: res.statusCode ?? 502,
        headers: res.headers,
        body: Buffer.concat(chunks).toString('utf8'),
      }),
    );
    res.on('error', reject);
  });
  req.on('error', reject);
  req.end();
  return promise;
}

// V8 names the code for a regular expression `RegExp: <source>`.
const REGEXP_NAME_PREFIX = 'RegExp:';
const REDACTED_REGEXP_NAME = 'RegExp: <redacted>';

/**
 * Returns a copy of the V8 CPU `profile` with the source of every regular
 * expression replaced, since a pattern built at runtime can contain
 * application data (e.g. a `LIKE` pattern from a client query). The time spent
 * in regular expressions is still attributed to them.
 *
 * A `profile` that is not in the expected format is withheld rather than
 * served unredacted.
 *
 * @visibleForTesting
 */
export function redactProfile(profile: unknown): unknown {
  const {nodes} = (profile ?? {}) as Partial<Profiler.Profile>;
  if (!Array.isArray(nodes)) {
    return {error: 'Profile withheld: unrecognized format'};
  }
  return {
    ...(profile as Profiler.Profile),
    nodes: nodes.map(node =>
      node.callFrame?.functionName?.startsWith(REGEXP_NAME_PREFIX)
        ? {
            ...node,
            callFrame: {...node.callFrame, functionName: REDACTED_REGEXP_NAME},
          }
        : node,
    ),
  };
}
