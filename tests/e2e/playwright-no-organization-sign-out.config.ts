import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: a signed-in person without an organization can sign out from the page that tells them so.
// It uses the repo's own throwaway server, started with real accounts (authenticated mode) instead of local_trusted.
// Run: pnpm exec playwright test --config tests/e2e/playwright-no-organization-sign-out.config.ts
// PAPERCLIP_E2E_PORT picks the server port.
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "no-organization-sign-out.journey.ts",
  workers: 1,
  fullyParallel: false,
  // A new visitor: nothing is stored in this browser yet.
  use: { ...base.use, storageState: { cookies: [], origins: [] }, trace: "retain-on-failure" },
  outputDir: "../../test-results/no-organization-sign-out",
  reporter: [["list"]],
  webServer: { ...server, env: { ...server?.env, PAPERCLIP_DEPLOYMENT_MODE: "authenticated" } },
});
