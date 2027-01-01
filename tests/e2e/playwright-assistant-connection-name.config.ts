import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: a person names an assistant's connection, and the activity page tells which key or connection made a change.
// Assistants connect only to a server with real accounts and a public address, so it starts the repo's own throwaway
// server that way instead of as local_trusted.
// Run: pnpm exec playwright test --config tests/e2e/playwright-assistant-connection-name.config.ts
// PAPERCLIP_E2E_PORT picks the server port.
const server = base.webServer as Exclude<typeof base.webServer, unknown[] | undefined>;
export default defineConfig({
  ...base,
  testMatch: "assistant-connection-name.journey.ts",
  workers: 1,
  fullyParallel: false,
  // A new visitor: nothing is stored in this browser yet.
  use: { ...base.use, storageState: { cookies: [], origins: [] }, trace: "retain-on-failure" },
  outputDir: "../../test-results/assistant-connection-name",
  reporter: [["list"]],
  webServer: { ...server, env: {
    ...server?.env, PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_PUBLIC_URL: base.use!.baseURL!,
  } },
});
