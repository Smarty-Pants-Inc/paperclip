import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// The invite role copy guard starts its own Storybook dev server next to the e2e server,
// so it runs on its own in the e2e native job rather than in the ordinary e2e shards.
export default defineConfig({
  ...base,
  testMatch: "invite-role-copy.fork.journey.ts",
});
