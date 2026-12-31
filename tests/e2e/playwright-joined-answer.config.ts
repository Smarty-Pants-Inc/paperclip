import { defineConfig } from "@playwright/test";
import placement from "./playwright-steer-placement.config";

export default defineConfig({
  ...placement,
  testMatch: "joined-answer.fork.journey.ts",
  outputDir: "../../test-results/joined-answer",
  use: { ...placement.use, trace: "off" },
});
