import { configDefaults, defineConfig } from "vitest/config";
import unitTestsOff from "../../../scripts/ci/unit-tests-off.json" with { type: "json" };

export default defineConfig({
  test: {
    exclude: [...configDefaults.exclude, ...unitTestsOff["packages/plugins/sdk"]],
    environment: "node",
    include: ["tests/**/*.test.ts", "src/**/*.test.ts"],
  },
});
