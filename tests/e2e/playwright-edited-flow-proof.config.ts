import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Proof only, never for landing: a new flow with a server of its own that is red on purpose.
export default defineConfig({
  ...base,
  testMatch: "edited-flow-proof.journey.ts",
  workers: 1,
  outputDir: "../../test-results/edited-flow-proof",
  reporter: [["list"]],
});
