import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork journey: the cards for a created project and a created task keep their place in a chat, and a project's card stays in a long one.
// Uses the repo's own throwaway server with real runnerd, and pins the Codex command to a deterministic protocol fixture.
// Needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-creation-cards-keep-their-place.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL or PAPERCLIP_E2E_CHROMIUM the browser.
const fixture = path.resolve(import.meta.dirname, "fixtures/creation-cards-codex.mjs");
// Worker processes reload this file: one provider folder and one journey port for the whole run.
const providerDir = process.env.PAPERCLIP_CREATION_CARDS_PROVIDER_DIR ?? fs.mkdtempSync(path.join(os.tmpdir(), "creation-cards-"));
process.env.PAPERCLIP_CREATION_CARDS_PROVIDER_DIR = providerDir;
process.env.PAPERCLIP_CREATION_CARDS_PORT ??= String(Number(new URL(String(base.use?.baseURL)).port) + 1000);
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const command = path.join(providerDir, "codex");
fs.mkdirSync(path.join(providerDir, "codex-home"), { recursive: true });
fs.writeFileSync(command,
  `#!/bin/sh\nCREATION_CARDS_JOURNEY=${quote(`http://127.0.0.1:${process.env.PAPERCLIP_CREATION_CARDS_PORT}`)} exec ${quote(process.execPath)} ${quote(fixture)} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "creation-cards-keep-their-place.fork.journey.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 300_000,
  use: {
    ...base.use,
    trace: "retain-on-failure",
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
  },
  outputDir: "../../test-results/creation-cards-keep-their-place",
  reporter: [["list"]],
  webServer: {
    ...server,
    // Pin only the test server. Its Vite child builds in production mode and must not inherit the test loader.
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server?.env,
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      CODEX_HOME: path.join(providerDir, "codex-home"),
      OPENAI_API_KEY: "creation-cards-fixture-key",
    },
  },
});
