import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: an agent in Plan mode answers without a plan. After its second try the Inbox asks a person, and nothing starts by itself.
// The repo's own throwaway server with real runnerd. Only the Codex command is a script, the one of the chat-messages-in-a-row spec:
// it answers every turn at once and never saves a plan. Needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-plan-without-plan.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL or PAPERCLIP_E2E_CHROMIUM the browser.
// Worker processes reload this file: one provider folder for the whole run.
const providerDir = process.env.PAPERCLIP_PLAN_WITHOUT_PLAN_DIR ??= fs.mkdtempSync(path.join(os.tmpdir(), "plan-without-plan-"));
const command = path.join(providerDir, "codex"), quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
fs.mkdirSync(path.join(providerDir, "codex-home"), { recursive: true });
fs.writeFileSync(command, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(path.resolve(import.meta.dirname, "fixtures/chat-messages-in-a-row-codex.mjs"))} "$@"\n`, { mode: 0o755 });
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "plan-without-plan.fork.spec.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 300_000,
  use: { ...base.use, trace: "off", // A trace would hold the key of the helper's agent.
    launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {} },
  outputDir: "../../test-results/plan-without-plan",
  reporter: [["list"]],
  webServer: { ...server,
    // Pin only the test server. Its Vite child builds in production mode and must not inherit the test loader.
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/composer-stop-codex-loader.mjs tests/e2e/start-e2e-server.ts",
    env: { ...server?.env, PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(providerDir, "codex-home"), OPENAI_API_KEY: "plan-without-plan-fixture-key" } },
});
