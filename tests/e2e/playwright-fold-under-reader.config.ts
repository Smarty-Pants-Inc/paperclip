import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: a reader who has scrolled up keeps the live work rows when the final answer arrives.
// Uses the repo's own throwaway server with real runnerd, and pins the Codex command to a
// deterministic protocol fixture (the installed Codex otherwise takes precedence over PATH).
// Needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-fold-under-reader.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL or PAPERCLIP_E2E_CHROMIUM the browser.
const fixture = path.resolve(import.meta.dirname, "fixtures/fold-under-reader-bin/codex");
const providerHome = fs.mkdtempSync(path.join(os.tmpdir(), "fold-under-reader-codex-home-"));
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "fold-under-reader.journey.ts",
  workers: 1,
  fullyParallel: false,
  timeout: 240_000,
  use: {
    ...base.use,
    trace: "retain-on-failure",
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
  },
  outputDir: "../../test-results/fold-under-reader",
  reporter: [["list"]],
  webServer: {
    ...server,
    // Pin only the test server. Its Vite child builds in production mode and must not inherit the test loader.
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server?.env,
      PAPERCLIP_STOP_CODEX_COMMAND: fixture,
      CODEX_HOME: providerHome,
      OPENAI_API_KEY: "fold-under-reader-fixture-key",
    },
  },
});
