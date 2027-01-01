import { fileURLToPath } from "node:url";
import { dirname } from "node:path";
import { defineConfig } from "../../scripts/ci/vitest-unit-gate.ts";

const root = dirname(fileURLToPath(import.meta.url));

export default defineConfig({
  root,
  test: {
    include: ["src/**/*.test.ts"],
    environment: "node",
  },
});
