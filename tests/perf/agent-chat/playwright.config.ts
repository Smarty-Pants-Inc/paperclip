import { defineConfig } from "@playwright/test";

// The shared config calls new URL at module load. Do not let it throw with the raw input.
const baseURL = process.env.PAPERCLIP_ISSUE_PERF_BASE_URL;
if (baseURL && !URL.canParse(baseURL)) throw new Error("Check PAPERCLIP_ISSUE_PERF_BASE_URL");
const { default: base } = await import("../issue-detail/playwright.config");

export default defineConfig({
  ...base,
  testDir: ".",
  testMatch: "agent-chat-startup.spec.ts",
  timeout: 60_000,
  workers: 1,
  use: { ...base.use, serviceWorkers: "block" },
  projects: [
    { name: "desktop", use: { viewport: { width: 1440, height: 900 } } },
    { name: "mobile", use: { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true } },
  ],
  outputDir: "../../../test-results/agent-chat/playwright",
});
