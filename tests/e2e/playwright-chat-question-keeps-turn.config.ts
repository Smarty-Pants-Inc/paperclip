import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork journey: an agent's question in a chat doesn't cut its reply off, and nothing the person wrote is lost or answered twice.
// Uses the repo's own throwaway server with real runnerd, and pins the Codex command to a deterministic protocol fixture.
// Needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-chat-question-keeps-turn.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL or PAPERCLIP_E2E_CHROMIUM the browser.
// The other journeys' config leaves this file out (it needs the fixture provider); this config is its only runner.
const fixture = path.resolve(import.meta.dirname, "fixtures/chat-question-keeps-turn-codex.mjs");
// Worker processes reload this file: one provider folder and one lookup port for the whole run.
const providerDir = process.env.PAPERCLIP_CHAT_QUESTION_PROVIDER_DIR ?? fs.mkdtempSync(path.join(os.tmpdir(), "chat-question-keeps-turn-"));
process.env.PAPERCLIP_CHAT_QUESTION_PROVIDER_DIR = providerDir;
process.env.PAPERCLIP_CHAT_QUESTION_LOOKUP_PORT ??= String(Number(new URL(String(base.use?.baseURL)).port) + 1000);
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const command = path.join(providerDir, "codex");
fs.mkdirSync(path.join(providerDir, "codex-home"), { recursive: true });
fs.writeFileSync(command,
  `#!/bin/sh\nCHAT_QUESTION_LOOKUP=${quote(`http://127.0.0.1:${process.env.PAPERCLIP_CHAT_QUESTION_LOOKUP_PORT}`)} exec ${quote(process.execPath)} ${quote(fixture)} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "chat-question-keeps-turn.fork.journey.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 240_000,
  use: {
    ...base.use,
    trace: "retain-on-failure",
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
  },
  outputDir: "../../test-results/chat-question-keeps-turn",
  reporter: [["list"]],
  webServer: {
    ...server,
    // Pin only the test server. Its Vite child builds in production mode and must not inherit the test loader.
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server?.env,
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      CODEX_HOME: path.join(providerDir, "codex-home"),
      OPENAI_API_KEY: "chat-question-keeps-turn-fixture-key",
    },
  },
});
