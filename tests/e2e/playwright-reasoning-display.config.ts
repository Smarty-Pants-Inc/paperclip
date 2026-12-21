import fs from "node:fs";
import path from "node:path";
import { defineConfig } from "@playwright/test";

// The journey starts, restarts and stops its own authenticated server, so it
// serves the prebuilt UI (server/ui-dist) instead of building one per start.
if (!fs.existsSync(path.resolve(import.meta.dirname, "../../server/ui-dist/index.html"))) {
  throw new Error("Build @paperclipai/ui into server/ui-dist before running the reasoning-display journey.");
}

export default defineConfig({
  testDir: ".",
  testMatch: "reasoning-display.journey.ts",
  timeout: 600_000,
  expect: { timeout: 15_000 },
  retries: 0,
  workers: 1,
  // No trace: it would keep the signed-in people's cookies and passwords.
  use: { headless: true, actionTimeout: 30_000, navigationTimeout: 60_000, screenshot: "only-on-failure", trace: "off" },
  projects: [{
    name: "chromium",
    use: { browserName: "chromium", ...(process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL ? { channel: process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL } : {}) },
  }],
  outputDir: "../../test-results/reasoning-display",
  reporter: [["list"]],
});
