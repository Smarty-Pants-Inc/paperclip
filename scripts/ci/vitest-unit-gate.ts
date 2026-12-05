import { configDefaults } from "vitest/config";
import { ciUnitGateEnabled, ciVitestExcludes, reportVitestSelection } from "./unit-gate.mjs";

export { configDefaults } from "vitest/config";

// Do not couple workspace configs to one installed Vitest peer-dependency identity.
type GateConfig = {
  plugins?: unknown[];
  test?: { exclude?: string[]; [option: string]: unknown };
};

export function defineConfig<T extends GateConfig>(config: T): T {
  if (!ciUnitGateEnabled()) return config;
  return {
    ...config,
    plugins: [
      ...(config.plugins ?? []),
      { name: "paperclip-ci-unit-selection", configureVitest: reportVitestSelection },
    ],
    test: {
      ...config.test,
      // Shards can be empty; the full config is checked by configureVitest first.
      passWithNoTests: true,
      // Compiled copies must not bypass the source-file list.
      exclude: [...(config.test?.exclude ?? configDefaults.exclude), "**/dist/**", ...ciVitestExcludes()],
    },
  };
}

export default defineConfig({});
