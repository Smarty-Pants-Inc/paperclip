import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork journey: an agent's one page and the tidy list of agents. It needs people who sign in and the server setting
// that shortens the menus, so it boots the repo's throwaway server in authenticated mode (made-up people only).
// Run: pnpm exec playwright test --config tests/e2e/playwright-agent-one-page.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
// Each person's browser is filmed: the videos are in test-results/agent-one-page.
const webServer = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
export default defineConfig({
  ...base,
  testMatch: "agent-one-page.fork.journey.ts",
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 240_000,
  // People sign in here: no local board, so no browser data is pre-owned by one.
  use: { ...base.use, storageState: undefined },
  webServer: {
    ...webServer,
    env: {
      ...webServer.env,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      PAPERCLIP_HIDDEN_SETTINGS: "navigation.advanced",
      BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET ?? "playwright-e2e-agent-one-page-auth-secret",
    },
  },
  outputDir: "../../test-results/agent-one-page",
  reporter: [["list"]],
});
