import fs from "node:fs";
import path from "node:path";
import { defineConfig } from "@playwright/test";

// Fork journey: after Stop on a reply, the next message can be sent and that reply can be stopped too.
// The journey starts and stops its own authenticated server with real runnerd and a scripted Codex provider, and serves
// the prebuilt UI. The native e2e job runs it (tests/e2e/native-configs.json). Before running it, and again after every change to the UI:
//   node scripts/agent-preflight.mjs && pnpm --filter @paperclipai/server prepare:ui-dist
// Run: PAPERCLIP_RUNNER_BINARY=<paperclip-runnerd> pnpm exec playwright test --config tests/e2e/playwright-stop-then-send.config.ts
// PAPERCLIP_E2E_CHROMIUM or PAPERCLIP_PLAYWRIGHT_CHANNEL picks the browser.
if (!fs.existsSync(path.resolve(import.meta.dirname, "../../server/ui-dist/index.html"))) {
  throw new Error("Run pnpm --filter @paperclipai/server prepare:ui-dist before running the stop-then-send journey.");
}
if (!fs.existsSync(process.env.PAPERCLIP_RUNNER_BINARY ?? "")) {
  throw new Error("Set PAPERCLIP_RUNNER_BINARY to the built paperclip-runnerd.");
}

export default defineConfig({
  testDir: ".",
  testMatch: "stop-then-send.journey.ts",
  timeout: 180_000,
  expect: { timeout: 30_000 },
  retries: 0,
  workers: 1,
  fullyParallel: false,
  // No trace: it would keep the signed-in person's cookie. The journey films each case itself.
  use: { headless: true, actionTimeout: 30_000, navigationTimeout: 60_000, screenshot: "off", video: "off", trace: "off" },
  projects: [{
    name: "chromium",
    use: {
      browserName: "chromium",
      ...(process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL ? { channel: process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL } : {}),
      launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
    },
  }],
  outputDir: "../../test-results/stop-then-send",
  reporter: [["list"]],
});
