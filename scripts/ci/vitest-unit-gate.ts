import { configDefaults } from "vitest/config";
import { fileURLToPath } from "node:url";
import { isNamed, packageIsAllUnitTests, unitTestFiles, unitTestsOff } from "./unit-gate.mjs";

export { configDefaults } from "vitest/config";

// Do not couple workspace configs to one installed Vitest peer-dependency identity.
type GateConfig = { test?: { exclude?: string[]; [option: string]: unknown } };
const root = fileURLToPath(new URL("../../", import.meta.url));

/** Vitest's defineConfig, without the unit tests in CI (unit-gate.mjs). */
export function defineConfig<T extends GateConfig>(config: T): T {
  if (!unitTestsOff()) return config;
  const args = process.argv.slice(2);
  return {
    ...config,
    test: {
      ...config.test,
      // Only a package whose files are all switched off by the rule may be empty. Any other empty run fails, as before.
      ...(packageIsAllUnitTests(process.cwd(), args) ? { passWithNoTests: true } : {}),
      exclude: [...(config.test?.exclude ?? configDefaults.exclude),
        ...unitTestFiles().filter((file) => !isNamed(file, args)).map((file) => root + file)],
    },
  };
}

export default defineConfig({});
