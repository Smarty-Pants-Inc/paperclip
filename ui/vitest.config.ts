import path from "path";
import { configDefaults, defineConfig } from "vitest/config";
import unitTestsOff from "./unit-tests-off.json" with { type: "json" };
import { smartsEditor } from "./src/lib/vite-smarts-editor";

export default defineConfig({
  plugins: [smartsEditor()],
  resolve: {
    alias: {
      "@": path.resolve(import.meta.dirname, "./src"),
      lexical: path.resolve(import.meta.dirname, "./node_modules/lexical/dist/Lexical.mjs"),
    },
  },
  test: {
    environment: "node",
    // The user flows (tests/fast-flows) take their place. The files stay, so that merges from upstream stay easy.
    exclude: [...configDefaults.exclude, ...unitTestsOff],
    css: { include: [/motion-tokens\.css/] },
    setupFiles: ["./vitest.setup.ts"],
  },
});
