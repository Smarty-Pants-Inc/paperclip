import fs from "node:fs";
import path from "node:path";
import { defineConfig } from "@playwright/test";

// Fork journey: a message sent while the agent reports a finished task joins that report.
// The journey starts and stops its own authenticated server with real runnerd and a scripted Codex provider, and serves
// the prebuilt UI. The e2e native job runs it (native-configs.json). By hand:
//   node scripts/agent-preflight.mjs && pnpm --filter @paperclipai/server prepare:ui-dist
// Run: PAPERCLIP_RUNNER_BINARY=<paperclip-runnerd> pnpm exec playwright test --config tests/e2e/playwright-chat-report-takes-a-message.config.ts
// PAPERCLIP_E2E_CHROMIUM or PAPERCLIP_PLAYWRIGHT_CHANNEL picks the browser.
if (!fs.existsSync(path.resolve(import.meta.dirname, "../../server/ui-dist/index.html"))) {
  throw new Error("Run pnpm --filter @paperclipai/server prepare:ui-dist before running this journey.");
}
if (!fs.existsSync(process.env.PAPERCLIP_RUNNER_BINARY ?? "")) {
  throw new Error("Set PAPERCLIP_RUNNER_BINARY to the built paperclip-runnerd.");
}
process.env.CHAT_REPORT_JOURNEY = "1";

export default defineConfig({
  testDir: ".",
  testMatch: "chat-report-takes-a-message.fork.journey.ts",
  timeout: 300_000,
  expect: { timeout: 30_000 },
  retries: 0,
  workers: 1,
  fullyParallel: false,
  // No trace: it would keep the signed-in person's cookie.
  use: { headless: true, actionTimeout: 30_000, navigationTimeout: 60_000, screenshot: "off", video: "off", trace: "off" },
  projects: [{
    name: "chromium",
    use: {
      browserName: "chromium",
      ...(process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL ? { channel: process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL } : {}),
      launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
    },
  }],
  outputDir: "../../test-results/chat-report-takes-a-message",
  reporter: [["list"]],
});
