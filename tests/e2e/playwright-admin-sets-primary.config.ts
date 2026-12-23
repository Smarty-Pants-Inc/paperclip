import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: an instance admin makes an agent a named person's main agent from the agent's page.
// It uses the repo's own throwaway local_trusted server, where the local board is the instance admin.
// Run: pnpm exec playwright test --config tests/e2e/playwright-admin-sets-primary.config.ts
// PAPERCLIP_E2E_PORT picks the server port.
export default defineConfig({
  ...base,
  testMatch: "admin-sets-primary.fork.journey.ts",
  workers: 1,
  fullyParallel: false,
  outputDir: "../../test-results/admin-sets-primary",
  reporter: [["list"]],
});
