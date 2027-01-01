import { defineConfig } from "@playwright/test";
import authenticated from "./playwright-invite-binds-primary.config";

// This needs sign-up and its own instance. Run only in the authenticated native suite,
// not the shared local_trusted server that picks up *.fork.journey.ts.
export default defineConfig({
  ...authenticated,
  testMatch: "primary-agent-link-settings.journey.ts",
  outputDir: "../../test-results/primary-agent-link-settings",
});
