import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

export default defineConfig({
  ...base,
  testMatch: "main-agent-retry.fork.spec.ts",
  // The default config leaves this spec out: it changes instance settings and runs for more than 30 seconds.
  testIgnore: [],
  workers: 1,
  fullyParallel: false,
  outputDir: "../../test-results/main-agent-retry",
  reporter: [["list"]],
  use: { ...base.use, video: process.env.MAIN_AGENT_RETRY_FILM === "1" ? "on" : "off" },
});
