import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: chat messages sent in a row while the agent works join its reply and never wait for a run of their own.
// Uses the repo's own throwaway server with real runnerd, and pins the Codex command to a deterministic protocol
// fixture (the installed Codex otherwise takes precedence over PATH). Needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-chat-messages-in-a-row.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL or PAPERCLIP_E2E_CHROMIUM the browser.
// The default config ignores this spec (it needs the fixture provider); this config is its only runner.
const fixture = path.resolve(import.meta.dirname, "fixtures/chat-messages-in-a-row-codex.mjs");
// Worker processes reload this file: one provider folder for the whole run.
const providerDir = process.env.PAPERCLIP_CHAT_ROWS_PROVIDER_DIR ?? fs.mkdtempSync(path.join(os.tmpdir(), "chat-messages-in-a-row-"));
process.env.PAPERCLIP_CHAT_ROWS_PROVIDER_DIR = providerDir;
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const command = path.join(providerDir, "codex");
fs.mkdirSync(path.join(providerDir, "codex-home"), { recursive: true });
fs.writeFileSync(command,
  `#!/bin/sh\nCHAT_ROWS_API=${quote(String(base.use?.baseURL))} exec ${quote(process.execPath)} ${quote(fixture)} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "chat-messages-in-a-row.fork.spec.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 180_000,
  use: {
    ...base.use,
    trace: "retain-on-failure",
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
  },
  outputDir: "../../test-results/chat-messages-in-a-row",
  reporter: [["list"]],
  webServer: {
    ...server,
    // Pin only the test server. Its Vite child builds in production mode and must not inherit the test loader.
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server?.env,
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      CODEX_HOME: path.join(providerDir, "codex-home"),
      OPENAI_API_KEY: "chat-messages-in-a-row-fixture-key",
    },
  },
});
