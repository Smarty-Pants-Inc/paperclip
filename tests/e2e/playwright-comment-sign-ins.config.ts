import fs from "node:fs";
import path from "node:path";
import { defineConfig } from "@playwright/test";

// The journey starts its own authenticated server with real sign-ins, so it serves the prebuilt UI (server/ui-dist).
// It also needs the Runner build (node scripts/agent-preflight.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-comment-sign-ins.config.ts
if (!fs.existsSync(path.resolve(import.meta.dirname, "../../server/ui-dist/index.html"))) {
  throw new Error("Build @paperclipai/ui into server/ui-dist before running the comment-sign-ins journey.");
}

export default defineConfig({
  testDir: ".",
  testMatch: "comment-sign-ins.journey.ts",
  timeout: 600_000,
  expect: { timeout: 20_000 },
  retries: 0,
  workers: 1,
  // No trace: it would keep the signed-in people's cookies and passwords.
  use: { headless: true, actionTimeout: 30_000, navigationTimeout: 60_000, screenshot: "off", trace: "off" },
  projects: [{
    name: "chromium",
    use: { browserName: "chromium", ...(process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL ? { channel: process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL } : {}) },
  }],
  outputDir: "../../test-results/comment-sign-ins",
  reporter: [["list"]],
});
