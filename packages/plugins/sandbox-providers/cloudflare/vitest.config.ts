import { defineConfig } from "../../../../scripts/ci/vitest-unit-gate.ts";

export default defineConfig({
  test: {
    include: ["src/**/*.test.ts", "bridge-template/src/**/*.test.ts"],
    environment: "node",
  },
});
