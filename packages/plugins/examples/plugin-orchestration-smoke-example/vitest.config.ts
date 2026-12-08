import { defineConfig } from "../../../../scripts/ci/vitest-unit-gate.ts";

export default defineConfig({
  test: {
    include: ["tests/**/*.spec.ts"],
    environment: "node",
  },
});
