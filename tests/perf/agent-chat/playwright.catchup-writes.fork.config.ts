import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Cold opens against a hard-loaded agent chat: measure catch-up cache writes
// and React commits when no comment and no card was missed.
export default defineConfig({
  ...base,
  testMatch: "agent-chat-catchup-writes.fork.spec.ts",
  projects: [
    { name: "desktop", use: { viewport: { width: 1440, height: 900 } } },
  ],
});
