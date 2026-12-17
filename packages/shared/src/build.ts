// oxlint-disable e18e/prefer-static-regex
import {readFileSync} from 'node:fs';

const external = [
  'node:*',
  '@badrap/valita',
  '@rocicorp/datadog-util',
  '@rocicorp/lock',
  '@rocicorp/logger',
  'replicache',
];

export function sharedOptions(
  minify: boolean | undefined = true,
  metafile: boolean | undefined = false,
) {
  const opts = {
    bundle: true,
    target: 'es2022',
    format: 'esm',
    external,
    minify,
    sourcemap: true,
    metafile,
  } as const;
  if (minify) {
    return /** @type {const} */ {
      ...opts,
      mangleProps: /^_./,
      reserveProps: /^__.*__$/,
    } as const;
  }
  return opts;
}

function getVersion(name: string): string {
  const url = new URL(`../../${name}/package.json`, import.meta.url);
  const s = readFileSync(url, 'utf-8');
  return JSON.parse(s).version;
}

export function makeDefine(
  mode: 'debug' | 'release' | 'unknown' = 'unknown',
): Record<string, string> {
  /** @type {Record<string, string>} */
  const define: Record<string, string> = {
    ['process.env.REPLICACHE_VERSION']: JSON.stringify(
      getVersion('replicache'),
    ),
    ['process.env.ZERO_VERSION']: JSON.stringify(getVersion('zero')),
    ['process.env.DISABLE_MUTATION_RECOVERY']: 'false',
    ['process.env.DISABLE_REPLICACHE_INDEXES']: 'false',
    // The build machine's ZERO_STORAGE_VERSION, to build (or test) a client
    // that stores its data as a later storage version would; see
    // zero-client/src/client/storage-version.ts. Unset is the empty string,
    // not `undefined`: in a Node project vitest assigns these to process.env
    // instead of inlining them, which would make it the string "undefined".
    ['process.env.ZERO_STORAGE_VERSION']: JSON.stringify(
      process.env.ZERO_STORAGE_VERSION ?? '',
    ),
  };
  if (mode === 'unknown') {
    return define;
  }
  return {
    ...define,
    'process.env.NODE_ENV': mode === 'debug' ? '"development"' : '"production"',
  };
}
