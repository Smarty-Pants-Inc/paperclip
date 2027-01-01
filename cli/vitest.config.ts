import { configDefaults, defineConfig } from "vitest/config";
import unitTestsOff from "../scripts/ci/unit-tests-off.json" with { type: "json" };

export default defineConfig({
  test: {
    exclude: [...configDefaults.exclude, ...unitTestsOff["cli"]],
    environment: "node",
    hookTimeout: 30_000,
    teardownTimeout: 30_000,
  },
});
