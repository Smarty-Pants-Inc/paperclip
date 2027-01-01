import { defineConfig } from "../../scripts/ci/vitest-unit-gate.ts";

export default defineConfig({
  test: {
    environment: "node",
    hookTimeout: 30_000,
    teardownTimeout: 30_000,
    include: ["src/**/*.test.ts", "scripts/**/*.test.ts"],
  },
});
