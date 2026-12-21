import { execFile } from "node:child_process";
import { cp, mkdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { prepareMaintenanceRuntime } from "./maintenance/runtime-build.js";

const serverDir = fileURLToPath(new URL("../../..", import.meta.url));
const repoRoot = fileURLToPath(new URL("../../../..", import.meta.url));

/**
 * Builds the server's production runtime bundle once for a test file, following
 * the repository's own server build: compile with `PAPERCLIP_TSC_EMIT_ONLY=1`,
 * stage the assets and the Runner's compiled dist tree, then bundle with
 * `server/scripts/bundle-runtime.mjs`. The bundle runs as plain Node without a
 * TypeScript loader.
 */
export async function buildBuiltServerRuntime() {
  await prepareMaintenanceRuntime();
  const cacheRoot = join(serverDir, `.test-build-${process.pid}-${Date.now()}`);
  const distDir = join(cacheRoot, "dist");
  const runtimeDir = join(cacheRoot, "dist-runtime");
  await mkdir(distDir, { recursive: true });
  await cp(join(serverDir, "package.json"), join(cacheRoot, "package.json"));
  try {
    await promisify(execFile)(process.execPath, [
      join(repoRoot, "scripts", "run-tsc.mjs"),
      "-p", join(serverDir, "tsconfig.build.json"),
      "--outDir", distDir,
    ], {
      cwd: repoRoot,
      env: { ...process.env, PAPERCLIP_TSC_EMIT_ONLY: "1" },
      timeout: 120_000,
      maxBuffer: 8 * 1024 * 1024,
    });
    for (const asset of ["onboarding-assets", "built-ins", "services/scripts"]) {
      await cp(join(serverDir, "src", asset), join(distDir, asset), { recursive: true });
    }
    await cp(join(repoRoot, "packages", "paperclip-runner", "dist"), join(distDir, "vendor", "paperclip-runner"), {
      recursive: true,
      force: true,
    });
    const { bundleRuntime } = await import(pathToFileURL(join(serverDir, "scripts", "bundle-runtime.mjs")).href) as {
      bundleRuntime: (options: { entry: string; outdir: string }) => Promise<unknown>;
    };
    await bundleRuntime({ entry: join(distDir, "index.js"), outdir: runtimeDir });
    return {
      entry: join(runtimeDir, "index.mjs"),
      dispose: () => rm(cacheRoot, { recursive: true, force: true }),
    };
  } catch (error) {
    await rm(cacheRoot, { recursive: true, force: true });
    throw error;
  }
}
