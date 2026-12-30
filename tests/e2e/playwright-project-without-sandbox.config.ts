import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: projects on a server where agents may run only in a managed sandbox and none is set up.
// It changes instance-wide settings, so it has the repo's throwaway local_trusted server to itself.
// Run: pnpm exec playwright test --config tests/e2e/playwright-project-without-sandbox.config.ts
// PAPERCLIP_E2E_PORT picks the server port. PLAYWRIGHT_CHROMIUM_EXECUTABLE names an installed Chrome.
export default defineConfig({
  ...base,
  testMatch: "project-without-sandbox.journey.ts",
  workers: 1,
  fullyParallel: false,
  use: { ...base.use, ...(process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE
    ? { launchOptions: { ...base.use?.launchOptions, executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE } } : {}) },
  outputDir: "../../test-results/project-without-sandbox",
  reporter: [["list"]],
});
