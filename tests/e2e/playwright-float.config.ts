import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork journeys of the Float look: every short-menu float-*.fork.journey.ts, each at computer and at phone size. They share one
// throwaway server where made-up people sign in, with Float on and the menus short. A new journey needs no change here.
// The server marks only a page that lists UI themes, and the built page lists none: the E2E starter adds it in memory when this server reads the page.
// Run: pnpm exec playwright test --config tests/e2e/playwright-float.config.ts [float-switch] [--project phone]
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
// Each person's browser is filmed, into the results folder. There is no trace: it would keep passwords and cookies.
const webServer = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
const chromium = base.projects?.[0] ?? {};
export default defineConfig({
  ...base,
  testMatch: "float-*.fork.journey.ts",
  testIgnore: ["float-full-menus.fork.journey.ts"],
  // One server and one file at a time: a journey may change a setting of the whole server.
  workers: 1,
  fullyParallel: false,
  timeout: 240_000,
  // People sign in here: no local board, so no browser data is pre-owned by one.
  use: { ...base.use, storageState: undefined, trace: "off" },
  projects: [
    { ...chromium, name: "computer", use: { ...chromium.use, viewport: { width: 1440, height: 900 } } },
    { ...chromium, name: "phone", use: { ...chromium.use, viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true, deviceScaleFactor: 2 } },
  ],
  webServer: {
    ...webServer,
    // On a machine that has just started, loading the server alone can take almost three minutes.
    timeout: 300_000,
    gracefulShutdown: { signal: "SIGTERM", timeout: 30_000 },
    env: {
      ...webServer.env,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      // Everybody in these journeys signs up from one address within seconds, which the server's limit rightly refuses.
      PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
      PAPERCLIP_HIDDEN_SETTINGS: "navigation.advanced",
      PAPERCLIP_UI_FLOAT: "true",
      PAPERCLIP_E2E_FLOAT_THEME: "1",
      BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET ?? "playwright-e2e-float-auth-secret",
    },
  },
  outputDir: "../../test-results/float",
  reporter: [["list"]],
});
