# The prototype through Vite

`npm install && npm test` here answers two questions in Chromium.

**Can the npm package be built the way `packages/zero/tool/build.ts` builds
it?** (Vite 8 in SSR mode, one output module per source module, bare imports
left alone.) Yes, with one addition. The source names the worker script as
`new URL('./worker.ts', import.meta.url)`, and that build leaves the string
alone, so the published module would name a file that is not there.
`build-package.ts` has a ten-line plugin that makes it `./worker.js`. It
has to stay a literal: the app's bundler finds the worker by that line.

**Can an app that installed the package be built with Vite?**

| | `vite build` | dev server |
| --- | --- | --- |
| The package's worker, found inside `node_modules` | works | works |
| The app's own worker script, which imports its store and calls `runWorker` | works | works from the second load; from the first with `optimizeDeps.include` |
| A store module by `?worker&url` | no: built as a worker script, its exports dropped | works |
| A store module by `new URL('./store.ts', import.meta.url)` | no: the TypeScript source inlined as a `data:` URL | works |

So a store the worker loads by URL does not survive a Vite build. What does
is the app writing the worker script (`app/my-worker.ts`, four lines) and
the line that starts it (`createWorker` in `app/main.ts`), so that Vite
builds store and worker together.

On a cold dev server Vite learns what the app's worker script imports only
when it serves it, then bundles those and reloads the page; the first load
does not come up. Naming them in `optimizeDeps.include` avoids that.

Not tried: webpack, Parcel, Rollup without Vite, and a package build other
than this imitation of Zero's.
