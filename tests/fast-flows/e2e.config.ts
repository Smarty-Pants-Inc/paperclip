import type { E2EConfig } from 'e2e';
import { surfaceOf, web } from '@e2e-dev/web';
import { product } from './product.ts';

const engine = web({ reducedMotion: 'reduce' });
// The runner imports its config and its tests in separate module graphs within each worker.
if (process.env.FLOWS_REACH) Object.assign(globalThis, { flowSurface: surfaceOf(engine) });

export default {
  projectId: 'fast-flows',
  tests: ['all.e2e.ts'],
  // one target; each page sets its own window size
  targets: [{ name: 'web', engine, app: { url: product.base } }],
  // guards against hanging, far above what a step needs on a crowded machine; a red shows after 40 seconds
  timeout: 300_000, assertionTimeout: 40_000, actionTimeout: 40_000,
  workers: Number(process.env.FLOWS_WORKERS ?? 4), fullyParallel: true, retries: 0,
  cache: 'off', video: 'off', trace: 'off', reporters: ['list'],
} satisfies E2EConfig;
