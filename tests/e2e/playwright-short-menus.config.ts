import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Signed-in fork journeys with shorter menus. Run with:
// pnpm exec playwright test --config tests/e2e/playwright-short-menus.config.ts
const server = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
export default defineConfig({
  ...base,
  testMatch: "short-menus-*.fork.journey.ts",
  testIgnore: [],
  fullyParallel: false,
  workers: 1,
  timeout: 240_000,
  use: { ...base.use, storageState: undefined, actionTimeout: 15_000, video: "on", trace: "off" },
  webServer: {
    ...server,
    env: {
      ...server.env,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      PAPERCLIP_HIDDEN_SETTINGS: "navigation.advanced,routines.addWebhook",
      BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET ?? "playwright-e2e-short-menus-auth-secret",
    },
  },
  outputDir: "../../test-results/short-menus",
  reporter: [["list"]],
});
