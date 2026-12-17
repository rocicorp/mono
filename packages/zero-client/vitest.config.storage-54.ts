import {mergeConfig} from 'vitest/config';
import config from '../shared/src/tool/vitest-config.ts';

// The row key tests as the next storage version bump ships them: keys.ts
// compares STORAGE_VERSION, a build-time constant, so a run covers one form.
// See src/client/storage-version.ts.
const merged = mergeConfig(config, {
  define: {
    'process.env.ZERO_STORAGE_VERSION': '"54"',
  },
  test: {
    name: 'zero-client/storage-54',
  },
});
// mergeConfig concatenates arrays; this project runs only the key tests.
merged.test.include = ['src/client/keys.test.ts'];

export default merged;
