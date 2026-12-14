import path from "node:path";
import { defineConfig } from "@playwright/test";

// Black-box specs for the review-writer return ledger. Each Playwright worker hosts one in-process
// Paperclip stack (see harness.ts), so the worker is started with the GitHub fixture preloaded
// before the server is imported, and with the server's TypeScript loader.
// One command for every lane:
//   npx playwright test --config tests/e2e/github-review-return/playwright.config.ts [spec]
const repoRoot = path.resolve(import.meta.dirname, "../../..");
const fixture = path.resolve(import.meta.dirname, "fixtures/github-fixture.mjs");
const tsx = path.resolve(repoRoot, "cli/node_modules/tsx/dist/loader.mjs");

// Workers inherit this environment when they are forked.
process.env.NODE_OPTIONS = `${process.env.NODE_OPTIONS ?? ""} --import=${fixture} --import=${tsx}`.trim();
process.env.GH_FIXTURE_CONTROL_PORT ??= "3499";
// Endpoint setup needs a public HTTPS origin for the webhook; nothing is ever sent to it.
process.env.PAPERCLIP_CHAT_WEBHOOK_PUBLIC_URL ??= "https://grr-fixture.invalid";
// The server's port is per run, so two runs on one host do not collide. The embedded Postgres port comes from the
// instance config (54329 by default): keep one stack per host, or give each run its own PAPERCLIP_CONFIG.
process.env.PORT ??= String(20000 + Math.floor(Math.random() * 20000));
process.env.GH_FIXTURE_EXPOSE_DATABASE_URL ??= "1";
process.env.PAPERCLIP_MIGRATION_AUTO_APPLY ??= "true";
process.env.PAPERCLIP_DB_BACKUP_ENABLED ??= "false";
process.env.PAPERCLIP_ANNOUNCEMENTS_ENABLED ??= "false";
process.env.PAPERCLIP_TELEMETRY_ENABLED ??= "false";

export default defineConfig({
  testDir: import.meta.dirname,
  globalSetup: path.resolve(import.meta.dirname, "global-setup.ts"),
  testMatch: "*.spec.ts",
  timeout: 15 * 60_000,
  expect: { timeout: 10_000 },
  retries: 0,
  workers: 1,
  fullyParallel: false,
  reporter: [["list"]],
  outputDir: "./test-results",
});
