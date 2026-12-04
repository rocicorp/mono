import type {TlsOptions} from 'node:tls';
import type {LogContext} from '@rocicorp/logger';
import Fastify, {type FastifyInstance} from 'fastify';
import {promiseVoid} from '../../../shared/src/resolved-promises.ts';
import {HeartbeatMonitor} from './life-cycle.ts';
import {RunningState} from './running-state.ts';
import type {Service} from './service.ts';

export type TLSOptions = Pick<TlsOptions, 'cert' | 'key' | 'minVersion'>;

export type Options = {
  port: number;
  keepaliveTimeoutMs: number | undefined;

  // Serves HTTPS with these options instead of plaintext HTTP.
  tls?: TLSOptions | undefined;

  // Wait for the readinessGate to resolve before responding to health checks.
  readinessGate?: Promise<unknown> | undefined;
};

/**
 * Common functionality for all HttpServices. These include:
 * * Responding to health checks at "/"
 * * Tracking optional heartbeats at "/keepalive" and draining when they stop.
 */
export class HttpService implements Service {
  readonly id: string;
  protected readonly _lc: LogContext;
  readonly #fastify: FastifyInstance;
  readonly #port: number;
  protected readonly _state: RunningState;
  readonly #heartbeatMonitor: HeartbeatMonitor | undefined;
  readonly #init: (fastify: FastifyInstance) => void | Promise<void>;

  #ready = false;
  #failReadiness = false;
  #failHealthChecks = false;

  constructor(
    id: string,
    lc: LogContext,
    opts: Options,
    init: (fastify: FastifyInstance) => void | Promise<void>,
  ) {
    const {port, keepaliveTimeoutMs, tls, readinessGate = promiseVoid} = opts;
    this.id = id;
    this._lc = lc.withContext('component', this.id);
    this.#fastify = tls
      ? // An https.Server has the interface of the http.Server that the
        // default FastifyInstance is typed with.
        (Fastify({https: tls}) as unknown as FastifyInstance)
      : Fastify();
    this.#port = port;
    this.#init = init;
    this._state = new RunningState(id);
    this.#heartbeatMonitor = keepaliveTimeoutMs
      ? new HeartbeatMonitor(this._lc, keepaliveTimeoutMs)
      : undefined;

    void readinessGate.then(() => (this.#ready = true));
  }

  // Life-cycle hooks for subclass implementations
  protected _onStart() {}
  protected _onStop(): Promise<void> {
    return promiseVoid;
  }
  // start() is used in unit tests.
  // run() is the lifecycle method called by the ServiceRunner.
  async start(): Promise<string> {
    this.#fastify.get('/', (_req, res) => {
      if (this.#failReadiness || this.#failHealthChecks) {
        res.code(503).send('Draining');
      } else if (this.#ready) {
        res.send('OK');
      }
    });
    this.#fastify.get('/keepalive', ({headers}, res) => {
      this.#heartbeatMonitor?.onHeartbeat(headers);
      if (this.#failHealthChecks) {
        res.code(503).send('Draining');
      } else if (this.#ready) {
        res.send('OK');
      }
    });
    await this.#init(this.#fastify);
    const address = await this.#fastify.listen({
      host: '::',
      port: this.#port,
    });
    this._lc.info?.(`${this.id} listening at ${address}`);
    this._onStart();
    return address;
  }

  async run(): Promise<void> {
    await this.start();
    await this._state.stopped();
  }

  /**
   * Responds to subsequent health checks (both "/" and "/keepalive") with a
   * 503, e.g. to signal the load balancer to stop routing to a server that
   * is draining (see {@link SelfDrain}).
   */
  failHealthChecks() {
    if (!this.#failHealthChecks) {
      this._lc.info?.(`${this.id}: failing health checks while draining`);
      this.#failHealthChecks = true;
    }
  }

  /**
   * Responds to subsequent readiness checks ("/") with a 503, while liveness
   * checks ("/keepalive") continue to succeed, e.g. to signal the load
   * balancer to stop routing to a server that is about to drain.
   */
  failReadiness() {
    if (!this.#failReadiness) {
      this._lc.info?.(`${this.id}: failing readiness checks before draining`);
      this.#failReadiness = true;
    }
  }

  /**
   * Stops accepting new connections (e.g. when draining), while existing
   * connections, including websockets, continue to be served until
   * {@link stop} is called.
   */
  stopAccepting() {
    if (this.#fastify.server.listening) {
      this._lc.info?.(`${this.id}: no longer accepting new connections`);
      this.#fastify.server.close();
    }
  }

  async stop(): Promise<void> {
    this._lc.info?.(`${this.id}: no longer accepting connections`);
    this.#heartbeatMonitor?.stop();
    this._state.stop(this._lc);
    await this.#fastify.close();
    await this._onStop();
  }
}
