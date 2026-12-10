import solid from '@solidjs/vite-plugin';
import {defineConfig, mergeConfig} from 'vitest/config';
import config from '../shared/src/tool/vitest-config.ts';

export default mergeConfig(config, defineConfig({plugins: [solid()]}));
