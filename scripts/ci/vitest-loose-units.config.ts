import { defineConfig } from "./vitest-unit-gate.ts";
import { fileURLToPath } from "node:url";

// Standalone units not owned by a workspace's default src-only include.
export default defineConfig({
  root: fileURLToPath(new URL("../../", import.meta.url)),
  test: {
    environment: "node",
    include: ["packages/db/scripts/*.test.ts"],
  },
});
