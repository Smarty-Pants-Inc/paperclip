import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";

// Fork spec: a person connects their own computer, and only that person's work reaches it.
// A throwaway authenticated server with people who really sign in, and the real runnerd. No model runs.
// Build first: the UI (pnpm --filter @paperclipai/ui build) and paperclip-runnerd (PAPERCLIP_RUNNER_BINARY names it).
// Run: pnpm exec playwright test --config tests/e2e/playwright-own-computer.config.ts
const PORT = Number(process.env.PAPERCLIP_E2E_PORT ?? 3117);
const ROOT = path.resolve(import.meta.dirname, "../..");
const home = process.env.PAPERCLIP_E2E_OWN_COMPUTER_HOME ?? fs.mkdtempSync(path.join(os.tmpdir(), "own-computer-e2e-"));
process.env.PAPERCLIP_E2E_OWN_COMPUTER_HOME = home;
process.env.PAPERCLIP_E2E_PORT = String(PORT);

export default defineConfig({
  testDir: ".",
  testMatch: "own-computer-rule-for-owners.fork.spec.ts",
  timeout: 240_000,
  expect: { timeout: 30_000 },
  workers: 1,
  fullyParallel: false,
  retries: 0,
  // No trace: it would keep the session cookies, the tokens in addresses and the computer's key.
  use: { baseURL: `http://127.0.0.1:${PORT}`, headless: true, screenshot: "only-on-failure", trace: "off" },
  projects: [{ name: "chromium", use: { browserName: "chromium",
    ...(process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE ? { launchOptions: { executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE } } : {}) } }],
  outputDir: "../../test-results/own-computer",
  reporter: [["list"]],
  webServer: {
    cwd: path.join(ROOT, "server"),
    command: "./node_modules/.bin/tsx src/index.ts",
    url: `http://127.0.0.1:${PORT}/api/health`,
    reuseExistingServer: false,
    timeout: 180_000,
    stdout: "ignore",
    stderr: "pipe",
    env: {
      PATH: process.env.PATH ?? "", HOME: home, PAPERCLIP_HOME: home, NODE_ENV: "test", LANG: "C.UTF-8",
      HOST: "127.0.0.1", PORT: String(PORT), SERVE_UI: "true", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_PUBLIC_URL: "https://paperclip.test", PAPERCLIP_ALLOWED_HOSTNAMES: "paperclip.test,127.0.0.1,localhost",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_MIGRATION_AUTO_APPLY: "true", PAPERCLIP_DB_BACKUP_ENABLED: "false",
      PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1", PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false",
      BETTER_AUTH_SECRET: "own-computer-e2e-auth-secret-0123456789", PAPERCLIP_AGENT_JWT_SECRET: "own-computer-e2e-jwt-secret-0123456789",
      ...(process.env.PAPERCLIP_RUNNER_BINARY ? { PAPERCLIP_RUNNER_BINARY: process.env.PAPERCLIP_RUNNER_BINARY } : {}),
    },
  },
});
