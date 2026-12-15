// Runs every scenario in Chromium, each sample in a fresh page, and prints a
// table. `SAMPLES=5 node bench/run.ts` after `bench/build.sh`.
import {createRequire} from 'node:module';
import {writeFile} from 'node:fs/promises';
import {start} from './server.ts';

const {chromium} = createRequire(import.meta.url)('playwright');
const samples = Number(process.env.SAMPLES ?? 5);
const only = process.env.ONLY;
// `proxied` is the prototype with its store in the tab instead of the worker.
const systems = ['replicache', 'prototype', 'proxied'] as const;
type System = (typeof systems)[number];
type Times = Record<string, number>;

const server = await start();
const browser = await chromium.launch();
const context = await browser.newContext();
let armWith: 'done' | number = 'done';

/** Evaluates `code` in a fresh page, with `bench` and `arm` in scope. */
async function inPage<R>(code: string): Promise<R> {
  const page = await context.newPage();
  page.on('pageerror', (e: unknown) => console.error('[page error]', e));
  await page.exposeFunction('arm', () => server.control(armWith));
  await page.goto(`${server.url}index.html`);
  await page.waitForFunction('"bench" in window');
  try {
    return await page.evaluate(`(async () => { ${code} })()`);
  } finally {
    await page.close();
  }
}

const results: Record<string, Record<System, Times[]>> = {};

async function scenario(
  title: string,
  code: (system: System, name: string) => string,
  setup?: (system: System) => Promise<string>,
) {
  if (only && !title.includes(only)) {
    return;
  }
  const bySystem = {
    replicache: [] as Times[],
    prototype: [] as Times[],
    proxied: [] as Times[],
  };
  results[title] = bySystem;
  for (const system of systems) {
    const fixed = await setup?.(system);
    // One unrecorded run first, so every sample runs on compiled code paths
    // of the browser process and a warm disk cache.
    for (let i = -1; i < samples; i++) {
      const name = fixed ?? `b${Date.now()}${i + 1}`;
      const times = await inPage<Times>(code(system, name));
      if (i >= 0) {
        bySystem[system].push(times);
      }
      process.stderr.write('.');
    }
  }
  process.stderr.write(` ${title}\n`);
}

const seeded = new Map<System, Promise<string>>();
function stored100k(system: System): Promise<string> {
  // The same stored data, read by the worker itself or through the tab.
  system = system === 'proxied' ? 'prototype' : system;
  let name = seeded.get(system);
  if (!name) {
    name = inPage<string>(
      `await bench.seed.${system}('stored100k', 100000); return 'stored100k'`,
    );
    seeded.set(system, name);
  }
  return name;
}

for (const what of ['read', 'scan']) {
  await scenario(
    `startup, ${what === 'read' ? 'read 100' : 'scan 111'} of 100,000 stored`,
    (system, name) =>
      `return bench.startup('${system}', '${name}', 100000, '${what}')`,
    stored100k,
  );
}

armWith = 'done';
await scenario(
  'pull that rebases 1,000 pending mutations',
  (system, name) => `return bench.rebase('${system}', '${name}', arm)`,
);

for (const n of [10, 100]) {
  await scenario(
    `tab B makes ${n} mutations, tab A (${n} pending) sees them`,
    (system, name) =>
      `await bench.seed.${system}('${name}', 1000);
       return bench.crossTab('${system}', '${name}', ${n})`,
  );
}

for (const n of [1000, 10000]) {
  armWith = n;
  await scenario(
    `pull ${n} new 1 KB values`,
    (system, name) => `return bench.pull('${system}', '${name}', ${n}, arm)`,
  );
}

await browser.close();
server.close();

const median = (values: number[]) => {
  const sorted = values.toSorted((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)];
};
const cell = (times: Times[], part: string) => {
  const values = times.map(t => t[part]);
  const f = (ms: number) => (ms < 10 ? ms.toFixed(1) : ms.toFixed(0));
  return `${f(median(values))} (${f(Math.min(...values))}–${f(Math.max(...values))})`;
};

console.log(`Median ms (min–max), ${samples} samples\n`);
console.log('| Scenario | Part | Replicache | Prototype | Prototype, store in tab |');
console.log('|---|---|---|---|---|');
for (const [title, {replicache, prototype, proxied}] of Object.entries(
  results,
)) {
  for (const part of Object.keys(replicache[0])) {
    console.log(
      `| ${title} | ${part} | ${cell(replicache, part)} | ${cell(prototype, part)} | ${cell(proxied, part)} |`,
    );
  }
}
await writeFile(
  new URL('./results.json', import.meta.url),
  JSON.stringify({samples, results}, null, 2),
);
