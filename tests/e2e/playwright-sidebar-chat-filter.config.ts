import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: the sidebar's pins and Recents list a chat only with an agent the instance operator marks as a principal's
// agent. The mark is instance-wide, so the spec has its own throwaway local_trusted server, where the local board is the
// instance admin, and stays out of the shared shards.
// Run: pnpm exec playwright test --config tests/e2e/playwright-sidebar-chat-filter.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
export default defineConfig({
  ...base,
  testMatch: "sidebar-chat-filter.fork.spec.ts",
  // The shared config ignores this spec; this config is its only runner.
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  outputDir: "../../test-results/sidebar-chat-filter",
  reporter: [["list"]],
});
