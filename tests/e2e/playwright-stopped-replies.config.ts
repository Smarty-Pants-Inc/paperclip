import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Isolate this provider from other journeys. Use the real local server, runnerd and database.
// pnpm exec playwright test --config tests/e2e/playwright-stopped-replies.config.ts
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "stopped-replies.journey.ts",
  workers: 1,
  reporter: "list",
  timeout: 120_000,
  webServer: {
    ...server,
    command: "node --import ./cli/node_modules/tsx/dist/loader.mjs --import ./tests/e2e/fixtures/stopped-replies-loader.mjs tests/e2e/start-e2e-server.ts",
  },
});
