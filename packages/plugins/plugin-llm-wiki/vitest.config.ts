import { createRequire } from "node:module";
import { dirname } from "node:path";
import { defineConfig } from "../../../scripts/ci/vitest-unit-gate.ts";

// React is a peer dependency here, and this repository doesn't install peers by itself (.npmrc). Without this the tests
// that draw a page can't load it. Take the copy that react-dom uses, so there is only one.
const fromReactDom = createRequire(createRequire(import.meta.url).resolve("react-dom/package.json"));

export default defineConfig({
  resolve: {
    alias: { react: dirname(fromReactDom.resolve("react/package.json")) },
  },
  test: {
    include: ["tests/**/*.spec.ts"],
    environment: "node",
  },
});
