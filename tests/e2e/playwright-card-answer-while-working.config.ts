import fs from "node:fs";
import path from "node:path";
import { defineConfig } from "@playwright/test";

// Fork journey: a card answered while the agent works shows on the task page as the answer, never as the text written
// for the agent: when the agent's program takes it, after a Stop, and with the next message.
// The journey starts and stops its own authenticated server with real runnerd and a scripted Codex provider, and serves
// the prebuilt UI. The e2e native job runs it (native-configs.json). By hand: before running it, and again after every change to the UI:
//   node scripts/agent-preflight.mjs && pnpm --filter @paperclipai/server prepare:ui-dist
// Run: PAPERCLIP_RUNNER_BINARY=<paperclip-runnerd> pnpm exec playwright test --config tests/e2e/playwright-card-answer-while-working.config.ts
// PAPERCLIP_E2E_CHROMIUM or PAPERCLIP_PLAYWRIGHT_CHANNEL picks the browser.
if (!fs.existsSync(path.resolve(import.meta.dirname, "../../server/ui-dist/index.html"))) {
  throw new Error("Run pnpm --filter @paperclipai/server prepare:ui-dist before running the card-answer journey.");
}
if (!fs.existsSync(process.env.PAPERCLIP_RUNNER_BINARY ?? "")) {
  throw new Error("Set PAPERCLIP_RUNNER_BINARY to the built paperclip-runnerd.");
}

export default defineConfig({
  testDir: ".",
  testMatch: "card-answer-while-working.journey.ts",
  timeout: 240_000,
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
  outputDir: "../../test-results/card-answer-while-working",
  reporter: [["list"]],
});
