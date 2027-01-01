// Run in a package lane after build:rust. Only the deterministic provider and
// the local Runner participate; the server consumes the actual handoff journals.
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { startEmbeddedPostgresTestDatabase } from "../../packages/db/src/test-embedded-postgres.ts";

const root = fileURLToPath(new URL("../../", import.meta.url));
const runner = join(root, "packages/paperclip-runner");
const scratch = mkdtempSync(join(tmpdir(), "warm-transition-"));

function vitest(cwd, args, env) {
  const result = spawnSync(process.execPath, [
    join(root, "node_modules/vitest/vitest.mjs"), "run", ...args, "--maxWorkers=2", "--retry=0",
  ], { cwd, env: { ...process.env, ...env }, stdio: "inherit" });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(`Warm transition: ${args[0]} failed (${result.signal ?? result.status})`);
}

// Only the original routed cases write one distinct receipt per loss point.
// Other variants exercise the same points and would overwrite those receipts.
function capture(scope, prefix) {
  const directory = join(scratch, scope);
  mkdirSync(directory);
  vitest(runner, [
    "src/live/runnerd-codex-transport-attachment-recovery.test.ts",
    "-t", prefix + "routed=true, fault=none, followup=undefined, external=undefined, prepared=undefined",
  ], {
    PAPERCLIP_ATTACH_TRANSITION_FIXTURE_SCOPE: scope,
    PAPERCLIP_ATTACH_TRANSITION_FIXTURE_DIRECTORY: directory,
  });
  return directory;
}

try {
  const transient = capture("transient", "");
  const managed = capture("managed", "before-result, ");
  const database = await startEmbeddedPostgresTestDatabase("warm-restart-", { localOnly: true });
  try {
    const report = join(scratch, "restart.json");
    vitest(root, [
      "server/src/services/native-runtime/native-warm-transition-restart.integration.test.ts",
      "--reporter=default", "--reporter=json", `--outputFile.json=${report}`,
    ], {
      PAPERCLIP_TEST_DATABASE_URL: database.connectionString,
      PAPERCLIP_WARM_TRANSITION_FIXTURE_DIRECTORY: transient,
      PAPERCLIP_WARM_TRANSITION_MANAGED_FIXTURE_DIRECTORY: managed,
    });
    const { numPassedTests, numTotalTests } = JSON.parse(readFileSync(report, "utf8"));
    if (!numPassedTests || numPassedTests !== numTotalTests) throw new Error("Warm restart cases were missing or skipped");
  } finally {
    await database.cleanup();
  }
} finally {
  rmSync(scratch, { recursive: true, force: true });
}
