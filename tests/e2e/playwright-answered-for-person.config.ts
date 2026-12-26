import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: a person's primary agent answers a card and an approval about money with that person's own words, and the
// pages say why and with which words, to that person and to somebody who may not read their chat.
// It needs people who sign in, so it boots the repo's throwaway server in authenticated mode (made-up people only).
// Run: pnpm exec playwright test --config tests/e2e/playwright-answered-for-person.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
// Each person's browser is filmed: the videos are in test-results/answered-for-person.
const webServer = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
export default defineConfig({
  ...base,
  testMatch: "answered-for-person.fork.spec.ts",
  // The default local_trusted config ignores this spec (it needs people who sign in); this config is its only runner.
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  timeout: 300_000,
  use: { ...base.use, storageState: undefined, launchOptions: { slowMo: Number(process.env.PAPERCLIP_E2E_SLOW_MO ?? 0) } },
  webServer: {
    ...webServer,
    env: {
      ...webServer.env,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET ?? "playwright-e2e-answered-for-person-auth-secret",
    },
  },
  outputDir: "../../test-results/answered-for-person",
  reporter: [["list"]],
});
