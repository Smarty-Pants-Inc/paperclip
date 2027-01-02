import { defineConfig } from "@playwright/test";
import shortMenus from "./playwright-short-menus.config";

// The short sidebar and what opens first, with the people and settings of the short menus. Run with:
// pnpm exec playwright test --config tests/e2e/playwright-short-sidebar.config.ts
const server = Array.isArray(shortMenus.webServer) ? shortMenus.webServer[0]! : shortMenus.webServer!;
export default defineConfig({
  ...shortMenus,
  testMatch: "short-sidebar.fork.journey.ts",
  webServer: {
    ...server,
    command: server.command.replace("tests/e2e/start-e2e-server.ts", "tests/e2e/fixtures/short-sidebar-server.ts"),
    // One address signs in more than three times within ten seconds here.
    env: { ...server.env, PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false" },
  },
  outputDir: "../../test-results/short-sidebar",
});
