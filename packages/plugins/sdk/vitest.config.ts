import { configDefaults, defineConfig } from "../../../scripts/ci/vitest-unit-gate.ts";
import { offByList } from "../../../scripts/ci/unit-gate.mjs";
import unitTestsOff from "../../../scripts/ci/unit-tests-off.json" with { type: "json" };

export default defineConfig({
  test: {
    exclude: [...configDefaults.exclude, ...offByList(unitTestsOff["packages/plugins/sdk"])],
    environment: "node",
    include: ["tests/**/*.test.ts", "src/**/*.test.ts"],
  },
});
