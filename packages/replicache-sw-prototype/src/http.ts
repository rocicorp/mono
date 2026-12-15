import type {Puller, Pusher} from './protocol.ts';

type Fetch = (url: string, init: RequestInit) => Promise<Response>;

async function post(url: string, body: unknown, fetcher: Fetch = fetch) {
  const response = await fetcher(url, {
    method: 'POST',
    headers: {'content-type': 'application/json'},
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    throw new Error(`${url}: HTTP ${response.status}`);
  }
  return response;
}

/** What `pushURL` means. Runs wherever it is called: the hub, or a tab. */
export const httpPusher =
  (url: string, fetcher?: Fetch): Pusher =>
  async request => {
    await post(url, request, fetcher);
  };

/** What `pullURL` means. */
export const httpPuller =
  (url: string, fetcher?: Fetch): Puller =>
  async request =>
    (await post(url, request, fetcher)).json();
