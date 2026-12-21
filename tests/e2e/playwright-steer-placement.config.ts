import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: where a chat message is drawn when several are sent in a row while the reply works (feed or queue tray).
// Uses the repo's own throwaway server with real runnerd, and pins the Codex command to a deterministic protocol
// fixture (the installed Codex otherwise takes precedence over PATH). Needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-steer-placement.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL or PAPERCLIP_E2E_CHROMIUM the browser.
// The spec and the fixture share one control folder: the fixture holds its session start while hold-start is there.
// Worker processes load this config again: keep the folder the first load made.
const controlDir = process.env.PAPERCLIP_STEER_PLACEMENT_DIR ?? fs.mkdtempSync(path.join(os.tmpdir(), "steer-placement-"));
process.env.PAPERCLIP_STEER_PLACEMENT_DIR = controlDir;
const providerHome = path.join(controlDir, "codex-home");
fs.mkdirSync(providerHome, { recursive: true });
const command = path.join(controlDir, "codex");
fs.writeFileSync(command, `#!/bin/sh\nexec node ${JSON.stringify(path.resolve(import.meta.dirname, "fixtures/steer-placement-codex.mjs"))} --control-dir ${JSON.stringify(controlDir)} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "steer-placement-in-a-row.fork.spec.ts",
  // The default config ignores this spec (it needs the provider fixture); this config is its only runner.
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 120_000,
  use: {
    ...base.use,
    trace: "retain-on-failure",
    video: "on",
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
  },
  outputDir: "../../test-results/steer-placement",
  reporter: [["list"]],
  webServer: {
    ...server,
    // Pin only the test server. Its Vite child builds in production mode and must not inherit the test loader.
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server?.env,
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      CODEX_HOME: providerHome,
      OPENAI_API_KEY: "steer-placement-fixture-key",
    },
  },
});
