import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: an open sidebar follows the operator's mark of principal agents without a reload.
// It needs people who sign in, so it boots the repo's throwaway server in authenticated mode (made-up people only).
// Run: pnpm exec playwright test --config tests/e2e/playwright-sidebar-follows-mark.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
// Each browser is filmed: the videos are in test-results/sidebar-follows-mark.
const webServer = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
export default defineConfig({
  ...base,
  testMatch: "sidebar-follows-mark.fork.spec.ts",
  // The default local_trusted config ignores this spec (it needs people who sign in); this config is its only runner.
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 240_000,
  // People sign in here: no local board, so no browser data is pre-owned by one.
  // PAPERCLIP_E2E_SLOW_MO (ms per browser action) slows the filmed run down enough for a person to follow it.
  use: { ...base.use, storageState: undefined, launchOptions: { slowMo: Number(process.env.PAPERCLIP_E2E_SLOW_MO ?? 0) } },
  webServer: {
    ...webServer,
    env: {
      ...webServer.env,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET ?? "playwright-e2e-sidebar-follows-mark-auth-secret",
    },
  },
  outputDir: "../../test-results/sidebar-follows-mark",
  reporter: [["list"]],
});
