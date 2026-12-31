import { configDefaults, defineConfig } from "vitest/config";
import unitTestsOff from "../../scripts/ci/unit-tests-off.json" with { type: "json" };

export default defineConfig({
  test: {
    exclude: [...configDefaults.exclude, ...unitTestsOff["packages/skills-catalog"]],
    environment: "node",
    include: ["src/**/*.test.ts"],
  },
});
