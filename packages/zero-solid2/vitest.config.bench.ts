import {mergeConfig} from 'vitest/config';
import {benchConfig} from '../shared/src/tool/vitest-config.ts';

export default mergeConfig(benchConfig, {
  // Without the 'development' condition, so that the benchmarks measure
  // Solid's production build rather than the one with its dev-time checks.
  resolve: {conditions: ['browser', 'module', 'import', 'default']},
  test: {
    name: 'zero-solid2/bench',
    // These run in the browser, where results are only printed to the
    // terminal if vitest intercepts the console.
    disableConsoleIntercept: false,
  },
});
