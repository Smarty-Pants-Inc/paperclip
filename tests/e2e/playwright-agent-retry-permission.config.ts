import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Fork spec: an operator grants and revokes an agent's tasks:retry permission on the agent's Permissions screen,
// as the signed-in user. It uses the repo's own throwaway local_trusted server.
// Run: pnpm exec playwright test --config tests/e2e/playwright-agent-retry-permission.config.ts
// PAPERCLIP_E2E_PORT picks the server port; PAPERCLIP_PLAYWRIGHT_CHANNEL=chrome uses an installed Chrome.
const webServer = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
export default defineConfig({
  ...base,
  testMatch: "agent-retry-permission.fork.spec.ts",
  workers: 1,
  fullyParallel: false,
  outputDir: "../../test-results/agent-retry-permission/run",
  reporter: [["list"]],
  webServer,
});
