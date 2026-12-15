import type {Down, Port, Request, Up} from './protocol.ts';

type TabPort = Port<Down, Up>;
type Response = Up & {type: 'response'};

/**
 * The tabs that can do things for the hub: call the server, or run a store
 * the app handed to a tab. One tab is asked at a time, the one used last.
 */
export class Tabs {
  /** Least recently active first. */
  readonly #ports = new Set<TabPort>();
  readonly #requests = new Map<
    number,
    {port: TabPort; done: (response: Response) => void}
  >();
  readonly #timeout: number;
  #lastRequestID = 0;
  #waiting: (() => void)[] = [];

  /** `timeout`: how long a tab gets to answer before another is asked. */
  constructor(timeout = 30_000) {
    this.#timeout = timeout;
  }

  add(port: TabPort): void {
    this.#ports.add(port);
    this.#waiting.splice(0).forEach(resume => resume());
  }

  remove(port: TabPort): void {
    this.#ports.delete(port);
    for (const [id, request] of this.#requests) {
      if (request.port === port) {
        request.done({type: 'response', id, error: 'tab closed'});
      }
    }
  }

  /** Moves a tab to the end of the line, where the next request goes. */
  touch(port: TabPort): void {
    if (this.#ports.delete(port)) {
      this.#ports.add(port);
    }
  }

  respond(response: Response): void {
    this.#requests.get(response.id)?.done(response);
  }

  /** Throws if the tab fails, closes or does not answer in time. */
  async request(what: Request): Promise<unknown> {
    while (this.#ports.size === 0) {
      await new Promise<void>(resume => this.#waiting.push(resume));
    }
    const port = [...this.#ports].pop()!;
    const id = ++this.#lastRequestID;
    let timer;
    const response = await new Promise<Response>(done => {
      this.#requests.set(id, {port, done});
      port.postMessage({type: 'request', id, ...what});
      // A tab can be frozen by the browser and never answer.
      timer = setTimeout(
        () => done({type: 'response', id, error: 'timeout'}),
        this.#timeout,
      );
    });
    clearTimeout(timer);
    this.#requests.delete(id);
    if (response.error !== undefined) {
      // Whatever went wrong, try another tab next time, if there is one.
      if (this.#ports.delete(port)) {
        const others = [...this.#ports];
        this.#ports.clear();
        [port, ...others].forEach(p => this.#ports.add(p));
      }
      throw new Error(response.error);
    }
    return response.result;
  }
}
