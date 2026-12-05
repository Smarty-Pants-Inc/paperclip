import { defineConfig } from "../../../scripts/ci/vitest-unit-gate.ts";

export default defineConfig({
  test: {
    environment: "node",
  },
});
