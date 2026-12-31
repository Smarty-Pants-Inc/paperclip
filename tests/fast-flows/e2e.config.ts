import type { E2EConfig } from 'e2e';
import { web } from '@e2e-dev/web';
import { product } from './product.ts';

export default {
  projectId: 'fast-flows',
  tests: ['all.e2e.ts'],
  // one target; each page sets its own window size
  targets: [{ name: 'web', engine: web({ reducedMotion: 'reduce' }), app: { url: product.base } }],
  // guards against hanging, far above what a step needs on a crowded machine; a red shows after 40 seconds
  timeout: 300_000, assertionTimeout: 40_000, actionTimeout: 40_000,
  workers: Number(process.env.FLOWS_WORKERS ?? 4), fullyParallel: true, retries: 0,
  cache: 'off', video: 'off', trace: 'off', reporters: ['list'],
} satisfies E2EConfig;
