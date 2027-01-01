import { defineConfig } from "@playwright/test";

// Fork spec: a refused tool request of an external agent gets an answer, and the agent goes on.
// A throwaway authenticated server, a paired worker and the real runnerd. No browser page and no model.
// Build first: paperclip-runnerd (PAPERCLIP_RUNNER_BINARY names it) and packages/paperclip-runner.
// Run: pnpm exec playwright test --config tests/e2e/playwright-external-agent-refused-tool.config.ts
const PORT = Number(process.env.PAPERCLIP_E2E_PORT ?? 3118);
export default defineConfig({
  testDir: ".",
  testMatch: "external-agent-refused-tool.fork.spec.ts",
  timeout: 240_000,
  expect: { timeout: 30_000 },
  workers: 1,
  fullyParallel: false,
  retries: 0,
  use: { baseURL: `http://127.0.0.1:${PORT}`, headless: true, screenshot: "only-on-failure", trace: "retain-on-failure" },
  projects: [{ name: "chromium", use: { browserName: "chromium",
    ...(process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE ? { launchOptions: { executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE } } : {}) } }],
  outputDir: "../../test-results/external-agent-refused-tool",
  reporter: [["list"]],
});
