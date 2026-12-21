import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: a person's unsent draft files stay private to that person until the message is sent.
// It needs two people who sign in, so it boots the repo's throwaway server in authenticated mode (made-up people only).
// Run: pnpm exec playwright test --config tests/e2e/playwright-unsent-draft-attachments.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
const webServer = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
export default defineConfig({
  ...base,
  testMatch: "unsent-draft-attachments.fork.spec.ts",
  // The default local_trusted config ignores this spec (it needs people who sign in); this config is its only runner.
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 300_000,
  // People sign in here: no local board, so no browser data is pre-owned by one.
  use: { ...base.use, storageState: undefined },
  webServer: {
    ...webServer,
    env: {
      ...webServer.env,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET ?? "playwright-e2e-unsent-draft-attachments-auth-secret",
    },
  },
  outputDir: "../../test-results/unsent-draft-attachments",
  reporter: [["list"]],
});
