import path from "path";
import { defineConfig } from "vitest/config";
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
    css: { include: [/motion-tokens\.css/] },
    setupFiles: ["./vitest.setup.ts"],
  },
});
