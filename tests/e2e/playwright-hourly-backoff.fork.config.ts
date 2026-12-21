import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: a person's message or Retry during the hourly recovery back-off
// starts a run at once. The spec reaches the back-off through the test-only
// server clock in start-e2e-server.fork-clock.ts, so it runs only with this
// config, never with the timestamp-paced default server.
// Run: pnpm exec playwright test --config tests/e2e/playwright-hourly-backoff.fork.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_E2E_CLOCK_PORT picks the
// loopback clock listener (default: server port + 1).
const PORT = Number(process.env.PAPERCLIP_E2E_PORT ?? 3199);
const CLOCK_PORT = Number(process.env.PAPERCLIP_E2E_CLOCK_PORT ?? PORT + 1);

process.env.PAPERCLIP_E2E_TEST_CLOCK = "1";
process.env.PAPERCLIP_E2E_CLOCK_PORT = String(CLOCK_PORT);
process.env.PAPERCLIP_E2E_CLOCK_URL = `http://127.0.0.1:${CLOCK_PORT}`;

const webServer = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;

export default defineConfig({
  ...base,
  testMatch: "hourly-backoff-person-input.fork.spec.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  outputDir: "../../test-results/hourly-backoff",
  reporter: [["list"]],
  webServer: {
    ...webServer,
    command: "node cli/node_modules/tsx/dist/cli.mjs tests/e2e/start-e2e-server.fork-clock.ts",
    env: {
      ...webServer.env,
      PAPERCLIP_E2E_TEST_CLOCK: "1",
      PAPERCLIP_E2E_CLOCK_PORT: String(CLOCK_PORT),
    },
  },
});
