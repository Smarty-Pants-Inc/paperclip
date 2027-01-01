import path from "path";
import { configDefaults, defineConfig } from "../scripts/ci/vitest-unit-gate.ts";
import { offByList } from "../scripts/ci/unit-gate.mjs";
import unitTestsOff from "./unit-tests-off.json" with { type: "json" };

export default defineConfig({
  resolve: {
    alias: {
      "@": path.resolve(import.meta.dirname, "./src"),
      lexical: path.resolve(import.meta.dirname, "./node_modules/lexical/dist/Lexical.mjs"),
    },
  },
  test: {
    environment: "node",
    // The user flows (tests/fast-flows) take their place. The files stay, so that merges from upstream stay easy.
    exclude: [...configDefaults.exclude, ...offByList(unitTestsOff)],
    css: { include: [/motion-tokens\.css/] },
    setupFiles: ["./vitest.setup.ts"],
  },
});
