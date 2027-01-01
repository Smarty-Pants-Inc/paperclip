import { defineConfig } from "../../scripts/ci/vitest-unit-gate.js";

export default defineConfig({
  root: import.meta.dirname,
  test: {
    name: "runner-acceptance",
    include: ["**/*.test.ts"],
    environment: "node",
  },
});
