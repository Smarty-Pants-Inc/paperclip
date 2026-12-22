import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// A dedicated throwaway instance: this journey changes the board's workspace preference.
export default defineConfig({
  ...base,
  testMatch: "pinned-navigation.journey.ts",
  workers: 1,
  outputDir: "../../test-results/pinned-navigation",
  reporter: [["list"]],
});
