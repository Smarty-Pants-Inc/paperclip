import { defineConfig } from "@playwright/test";
import authenticated from "./playwright-invite-binds-primary.config";

// The same throwaway authenticated server, with a fresh instance for this journey.
export default defineConfig({
  ...authenticated,
  testMatch: "primary-agent-link-settings.fork.journey.ts",
  outputDir: "../../test-results/primary-agent-link-settings",
});
