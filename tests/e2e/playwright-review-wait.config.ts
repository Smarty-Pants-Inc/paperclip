import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// A throwaway server with real runnerd and real channel code. Only the two outside services are scripted: the Codex
// command and api.telegram.org. Build the runner first (doc/composer-stop.md), then:
//   PAPERCLIP_RUNNER_BINARY=<paperclip-runnerd> pnpm exec playwright test --config tests/e2e/playwright-review-wait.config.ts
const root = process.env.PAPERCLIP_REVIEW_WAIT_DIR ??= fs.mkdtempSync(path.join(os.tmpdir(), "review-wait-"));
const fixtures = path.resolve(import.meta.dirname, "fixtures");
const command = path.join(root, "codex");
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
fs.mkdirSync(path.join(root, "home"), { recursive: true });
fs.mkdirSync(path.join(root, "telegram"), { recursive: true });
fs.writeFileSync(command,
  `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(path.join(fixtures, "review-wait-codex.mjs"))} ${quote(root)} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;

export default defineConfig({
  ...base,
  testMatch: "chat-review-wait-answer.fork.journey.ts",
  workers: 1,
  fullyParallel: false,
  timeout: 240_000,
  use: {
    ...base.use,
    trace: "retain-on-failure",
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
  },
  outputDir: "../../test-results/review-wait",
  reporter: [["list"]],
  webServer: {
    ...server,
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs"
      + " --import ./tests/e2e/fixtures/review-wait-telegram.mjs tests/e2e/start-e2e-server.ts",
    env: {
      ...server.env,
      PAPERCLIP_STOP_CODEX_COMMAND: command,
      PAPERCLIP_FAKE_TELEGRAM_DIR: path.join(root, "telegram"),
      CODEX_HOME: path.join(root, "home"),
      OPENAI_API_KEY: "review-wait-fixture-key",
    },
  },
});
