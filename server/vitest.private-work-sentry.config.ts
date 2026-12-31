import { defineConfig } from "vitest/config";
import base from "./vitest.config.js";

export default defineConfig({
  ...base,
  test: {
    ...base.test,
    include: ["src/__tests__/private-work-switch-sentry.fork.integration.ts"],
    fileParallelism: false,
    maxWorkers: 1,
  },
});
