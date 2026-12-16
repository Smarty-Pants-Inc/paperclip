import { readdirSync } from "node:fs";
import path from "node:path";
import { defineConfig } from "@playwright/test";
import { pinDisposableEnvironment } from "./disposable-env";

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
// The server's port is per run, so two runs on one host do not collide (GRR_PORT is chosen once, here, and inherited by
// the workers). The embedded Postgres port comes from the instance config (54329 by default): keep one stack per host.
// Only a disposable instance may run: see disposable-env.ts (no database URL or `.env` from the checkout, a loopback
// listener of its own, and an API address that is that listener).
process.env.GRR_PORT ??= String(20000 + Math.floor(Math.random() * 20000));
pinDisposableEnvironment({ port: Number(process.env.GRR_PORT) });
process.env.PAPERCLIP_MIGRATION_AUTO_APPLY ??= "true";
process.env.PAPERCLIP_DB_BACKUP_ENABLED ??= "false";
process.env.PAPERCLIP_ANNOUNCEMENTS_ENABLED ??= "false";
process.env.PAPERCLIP_TELEMETRY_ENABLED ??= "false";

// One project per spec file, so each file gets its own worker and so its own stack. Two specs in one stack would
// connect a second GitHub endpoint with the fixture's one App, which the product refuses (409): one App, one bot.
// With one worker the files still run one after another.
const specs = readdirSync(import.meta.dirname).filter((name) => name.endsWith(".spec.ts")).sort();

export default defineConfig({
  testDir: import.meta.dirname,
  globalSetup: path.resolve(import.meta.dirname, "global-setup.ts"),
  testMatch: "*.spec.ts",
  projects: specs.map((name) => ({ name: name.replace(/\.spec\.ts$/, ""), testMatch: name })),
  timeout: 15 * 60_000,
  expect: { timeout: 10_000 },
  retries: 0,
  workers: 1,
  fullyParallel: false,
  reporter: [["list"]],
  outputDir: "./test-results",
});
