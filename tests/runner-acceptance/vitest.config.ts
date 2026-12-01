import { defineConfig } from "../../scripts/ci/vitest-unit-gate.ts";

export default defineConfig({
  root: import.meta.dirname,
  test: {
    name: "runner-acceptance",
    include: ["**/*.test.ts"],
    environment: "node",
  },
});
