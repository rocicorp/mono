#!/bin/sh
# Bundles the benchmark page. Replicache is built from ../replicache/src; its
# npm dependencies resolve from this package's node_modules via NODE_PATH.
cd "$(dirname "$0")/.." && NODE_PATH=$PWD/node_modules exec npx esbuild \
  bench/page.ts src/worker.ts --bundle --format=esm --outbase=. \
  --outdir=bench/out --log-level=warning \
  '--define:process.env.NODE_ENV="production"' \
  '--define:process.env.REPLICACHE_VERSION="bench"' \
  '--define:process.env.ZERO_VERSION="bench"' \
  --define:process.env.DISABLE_MUTATION_RECOVERY=false \
  --define:process.env.DISABLE_REPLICACHE_INDEXES=false
