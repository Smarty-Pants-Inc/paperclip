import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: an open sidebar drops a removed person's main agent and shows it again when access is restored, without a reload.
// It uses the repo's own throwaway local_trusted server, where the local board is the instance admin.
// Run: pnpm exec playwright test --config tests/e2e/playwright-admin-company-access-sidebar.config.ts
// PAPERCLIP_E2E_PORT picks the server port.
export default defineConfig({
  ...base,
  testMatch: "admin-company-access-sidebar.fork.journey.ts",
  workers: 1,
  fullyParallel: false,
  outputDir: "../../test-results/admin-company-access-sidebar",
  reporter: [["list"]],
});
