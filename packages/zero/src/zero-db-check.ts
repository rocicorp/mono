#!/usr/bin/env node

import '../../shared/src/dotenv.ts';

import {format} from 'node:util';
import type {LogSink} from '@rocicorp/logger';
import {createLogContext} from '../../shared/src/logging.ts';
import {parseOptions} from '../../shared/src/options.ts';
import {ZERO_ENV_VAR_PREFIX as envNamePrefix} from '../../zero-cache/src/config/zero-config.ts';
import {
  dbCheckServerOptions,
  runDbCheckServer,
} from '../../zero-cache/src/scripts/db-check-server.ts';
import {
  checkDatabases,
  dbCheckOptions,
} from '../../zero-cache/src/scripts/db-check.ts';

/**
 * `zero-db-check` checks the databases of the zero-cache config it is run
 * with, logs what it finds to stderr, and prints the report as JSON to stdout.
 *
 * `zero-db-check serve` serves the same check over HTTP (see
 * db-check-server.ts).
 */
async function main() {
  const [command, ...argv] = process.argv.slice(2);
  if (command === 'serve') {
    const config = parseOptions(dbCheckServerOptions, {argv, envNamePrefix});
    await runDbCheckServer(createLogContext(config), config);
    return;
  }
  const config = parseOptions(dbCheckOptions, {envNamePrefix});
  const lc = createLogContext(config, {}, stderrSink);
  const report = await checkDatabases(lc, config);
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
}

/** Keeps stdout for the report. */
const stderrSink: LogSink = {
  log: (level, context, ...args) =>
    process.stderr.write(
      `${format(level.toUpperCase(), ...(context ? [context] : []), ...args)}\n`,
    ),
};

main().catch(e => {
  process.stderr.write(`${String(e)}\n`);
  process.exit(1);
});
