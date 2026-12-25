import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { defineConfig } from "@playwright/test";

// Fork spec: a refused tool request of an external agent gets an answer, and the agent goes on.
// A throwaway authenticated server, a paired worker and the real runnerd. No browser page and no model.
// Build first: paperclip-runnerd (PAPERCLIP_RUNNER_BINARY names it) and packages/paperclip-runner.
// Run: pnpm exec playwright test --config tests/e2e/playwright-external-agent-refused-tool.config.ts
const PORT = Number(process.env.PAPERCLIP_E2E_PORT ?? 3118);
const ROOT = path.resolve(import.meta.dirname, "../..");
const home = process.env.PAPERCLIP_E2E_REFUSED_TOOL_HOME ?? fs.mkdtempSync(path.join(os.tmpdir(), "refused-tool-e2e-"));
process.env.PAPERCLIP_E2E_REFUSED_TOOL_HOME = home;
process.env.PAPERCLIP_E2E_PORT = String(PORT);

export default defineConfig({
  testDir: ".",
  testMatch: "external-agent-refused-tool.fork.spec.ts",
  timeout: 240_000,
  expect: { timeout: 30_000 },
  workers: 1,
  fullyParallel: false,
  retries: 0,
  use: { baseURL: `http://127.0.0.1:${PORT}`, headless: true, screenshot: "only-on-failure", trace: "retain-on-failure" },
  projects: [{ name: "chromium", use: { browserName: "chromium",
    ...(process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE ? { launchOptions: { executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE } } : {}) } }],
  outputDir: "../../test-results/external-agent-refused-tool",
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
      HOST: "127.0.0.1", PORT: String(PORT), SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_PUBLIC_URL: "https://paperclip.test", PAPERCLIP_ALLOWED_HOSTNAMES: "paperclip.test,127.0.0.1,localhost",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_MIGRATION_AUTO_APPLY: "true", PAPERCLIP_DB_BACKUP_ENABLED: "false",
      PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1", PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false",
      BETTER_AUTH_SECRET: "refused-tool-e2e-auth-secret-0123456789", PAPERCLIP_AGENT_JWT_SECRET: "refused-tool-e2e-jwt-secret-0123456789",
      ...(process.env.PAPERCLIP_RUNNER_BINARY ? { PAPERCLIP_RUNNER_BINARY: process.env.PAPERCLIP_RUNNER_BINARY } : {}),
    },
  },
});
