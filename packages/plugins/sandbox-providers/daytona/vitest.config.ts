import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { configDefaults, defineConfig } from "../../../../scripts/ci/vitest-unit-gate.ts";

const dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(dirname, "../../../..");

// Fork: these tests use Daytona's own client. The root workspace doesn't install it (pnpm-workspace.yaml); the lane of the sandbox
// providers does (scripts/test-sandbox-providers.mjs), and runs them. Every other test here puts a stand-in in its place.
const needClient = existsSync(path.join(dirname, "node_modules/@daytonaio/sdk")) ? [] : [path.join(dirname, "src/saved-conversation-release.fork.integration.test.ts")];

export default defineConfig({
  root: repoRoot,
  resolve: {
    alias: {
      "@paperclipai/plugin-sdk": path.resolve(dirname, "../../sdk/src/index.ts"),
    },
  },
  test: {
    include: [path.join(dirname, "src/**/*.test.ts")],
    exclude: [...configDefaults.exclude, ...needClient],
    environment: "node",
  },
});
