import {readFile} from 'node:fs/promises';
import {createServer} from 'node:http';
import type {AddressInfo} from 'node:net';
import {jsonArrayTestData} from '../../shared/src/test-data.ts';

/**
 * Serves the benchmark page and a scripted pull endpoint. `control` sets what
 * the next pull returns: a client at an older cookie gets `patch`, a client at
 * the current cookie, or one that has not pulled yet, gets nothing. Pushes are accepted and ignored, so
 * mutations stay pending for as long as a benchmark needs them to.
 */
export async function start() {
  let version = 1;
  let patch = '[]';

  const server = createServer(async (req, res) => {
    const {pathname} = new URL(req.url!, 'http://localhost');
    try {
      if (req.method === 'POST') {
        let text = '';
        for await (const chunk of req) {
          text += chunk;
        }
        res.writeHead(200, {'content-type': 'application/json'});
        if (pathname === '/pull') {
          const {cookie} = JSON.parse(text);
          // A client that has never pulled from this server (no cookie, or
          // the -1 that seeded data carries) just gets the current cookie.
          const fresh = cookie === null || cookie < 0;
          const p = fresh || cookie === version ? '[]' : patch;
          res.end(
            `{"cookie":${version},"lastMutationIDChanges":{},"patch":${p}}`,
          );
        } else {
          res.end('{}');
        }
        return;
      }
      const content = await readFile(new URL(`.${pathname}`, import.meta.url));
      const type = pathname.endsWith('.js') ? 'text/javascript' : 'text/html';
      res.writeHead(200, {'content-type': type});
      res.end(content);
    } catch (e) {
      res.writeHead(500).end(String(e));
    }
  });

  await new Promise<void>(resolve => server.listen(0, resolve));
  return {
    url: `http://localhost:${(server.address() as AddressInfo).port}/`,
    close: () => server.close(),
    /** A number means that many 1 KB puts, with keys `key0`, `key1`, ... */
    control(what: 'done' | number) {
      version++;
      patch =
        what === 'done'
          ? '[{"op":"put","key":"pull-done","value":true}]'
          : JSON.stringify(
              jsonArrayTestData(what, 1024).map((value, i) => ({
                op: 'put',
                key: `key${i}`,
                value,
              })),
            );
    },
  };
}
