import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

export default defineConfig({
  ...base,
  fullyParallel: false,
  testMatch: "no-computer-wait.fork.journey.ts",
  use: { ...base.use, actionTimeout: 15_000, trace: "retain-on-failure" },
});
