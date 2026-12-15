// Builds the prototype the way packages/zero/tool/build.ts builds the npm
// package: Vite in SSR mode, one output module per source module, bare
// imports left for the consumer.
import {resolve} from 'node:path';
import {build} from 'vite';

const root = resolve(import.meta.dirname, '..');
const external = (id: string) =>
  !(id.startsWith('.') || id.startsWith('/') || id.startsWith('\0'));

await build({
  configFile: false,
  root,
  logLevel: 'warn',
  resolve: {conditions: ['import', 'module', 'default']},
  plugins: [
    {
      // The source names the worker script as it is in the source tree.
      // What is published has to name it as it is in the output, literally,
      // or the bundler of the app cannot find it.
      name: 'worker-url-extension',
      transform(code) {
        const out = code.replace(
          /(new URL\(\s*['"]\.[^'"]*)\.ts(['"]\s*,\s*import\.meta\.url\s*\))/g,
          '$1.js$2',
        );
        return out === code ? null : {code: out, map: null};
      },
    },
  ],
  build: {
    outDir: resolve(import.meta.dirname, 'pkg/out'),
    emptyOutDir: true,
    minify: false,
    sourcemap: true,
    target: 'es2022',
    ssr: true,
    reportCompressedSize: false,
    rollupOptions: {
      external,
      input: {
        'replicache-sw-prototype/src/browser': resolve(root, 'src/browser.ts'),
        'replicache-sw-prototype/src/mod': resolve(root, 'src/mod.ts'),
        'replicache-sw-prototype/src/worker': resolve(root, 'src/worker.ts'),
        'replicache-sw-prototype/src/run-worker': resolve(root, 'src/run-worker.ts'),
      },
      output: {
        format: 'es',
        entryFileNames: '[name].js',
        chunkFileNames: 'chunks/[name]-[hash].js',
        preserveModules: true,
        preserveModulesRoot: resolve(root, '..'),
      },
    },
  },
});
