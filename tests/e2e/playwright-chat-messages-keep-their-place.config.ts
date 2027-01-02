import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork journey: a message a person sent in a chat keeps its place, whichever read the page gets late.
// Uses the repo's own throwaway server in authenticated mode with real runnerd, and pins the Codex command to a
// deterministic protocol fixture. Needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-chat-messages-keep-their-place.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL or PAPERCLIP_E2E_CHROMIUM the browser.
// Named *.journey.ts, so no other config lists it (it needs the fixture provider); this config is its only runner.
const fixture = path.resolve(import.meta.dirname, "fixtures/chat-messages-keep-their-place-codex.mjs");
// Worker processes reload this file: one provider folder and one lookup port for the whole run.
const providerDir = process.env.PAPERCLIP_CHAT_WAITING_DIR ??= fs.mkdtempSync(path.join(os.tmpdir(), "chat-waiting-messages-"));
const baseURL = String(base.use?.baseURL);
process.env.PAPERCLIP_CHAT_WAITING_LOOKUP_PORT ??= String(Number(new URL(baseURL).port) + 1000);
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const command = path.join(providerDir, "codex");
fs.mkdirSync(path.join(providerDir, "codex-home"), { recursive: true });
fs.writeFileSync(command,
  `#!/bin/sh\nCHAT_WAITING_DIR=${quote(providerDir)} CHAT_WAITING_LOOKUP=${quote(`http://127.0.0.1:${process.env.PAPERCLIP_CHAT_WAITING_LOOKUP_PORT}/comment-id`)} exec ${quote(process.execPath)} ${quote(fixture)} "$@"\n`,
  { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
const launchOptions = process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {};
const shared = { browserName: "chromium" as const, launchOptions,
  ...(process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL ? { channel: process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL } : {}) };

export default defineConfig({
  ...base,
  testMatch: "chat-messages-keep-their-place.journey.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 180_000,
  // The person signs in (authenticated mode); the spec supplies their session. Mutating API calls need the origin.
  use: { baseURL, headless: true, trace: "retain-on-failure", extraHTTPHeaders: { Origin: baseURL } },
  projects: [
    { name: "desktop", use: { ...shared, viewport: { width: 1280, height: 900 } } },
    { name: "phone", use: { ...shared, viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true },
      // The menu actions and the task page are checked once, on desktop.
      grepInvert: /@once/ },
  ],
  outputDir: "../../test-results/chat-waiting-messages",
  reporter: [["list"]],
  webServer: {
    ...server,
    // Pin only the test server. Its Vite child builds in production mode and must not inherit the test loader.
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server?.env,
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      CODEX_HOME: path.join(providerDir, "codex-home"),
      OPENAI_API_KEY: "chat-waiting-messages-fixture-key",
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      BETTER_AUTH_SECRET: "test-server-only-better-auth-secret-000000",
    },
  },
});
