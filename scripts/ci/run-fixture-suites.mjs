// Run from server/ after start-test-stores.sh. Each URL belongs to this job's disposable Postgres.
import { execFileSync } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { applyPendingMigrations } from "../../packages/db/src/client.ts";
import suites from "./fixture-suites.json" with { type: "json" };

const files = process.env.FIXTURE_FILES ? JSON.parse(process.env.FIXTURE_FILES) : Object.keys(suites);
if (!files.length || files.some(file => !Object.hasOwn(suites, file))) throw new Error("Invalid fixture selection");

const output = mkdtempSync(path.join(tmpdir(), "fixture-results-"));
const base = "postgres://postgres:ci@127.0.0.1:15432";
const env = {
  ...process.env,
  PAPERCLIP_TEST_POSTGRES_ADMIN_URL: base + "/postgres",
  PAPERCLIP_TEST_S3_ENDPOINT: "http://127.0.0.1:19000",
  PAPERCLIP_MUSE_CONTACT_ACCEPTANCE_PATH: path.join(output, "contact.json"),
  PAPERCLIP_FEATURE_OWNER_TRACE: path.join(output, "feature.jsonl"),
};

// The S3 suites make their own databases. Muse expects a migrated database on entry.
// Keep unrelated suites apart: workspace cleanup truncates shared tables.
const keys = new Set(files.map(file => suites[file]).filter(Boolean));
if (keys.size) await applyPendingMigrations(base + "/paperclip_test");
let index = 0;
for (const key of keys) {
  const database = `fixture_${index++}_test`;
  execFileSync("docker", ["exec", "ci-s3-postgres", "createdb", "-U", "postgres", "-T", "paperclip_test", database]);
  env[key] = `${base}/${database}`;
}
if (env.PAPERCLIP_RECOVERY_DEADLINES_TEST_DATABASE_URL) {
  env.PAPERCLIP_RECOVERY_DEADLINES_TEST_ADMIN_DATABASE_URL = env.PAPERCLIP_RECOVERY_DEADLINES_TEST_DATABASE_URL;
}
execFileSync("pnpm", ["exec", "vitest", "run", "--maxWorkers=2", "--reporter=default", "--reporter=json",
  `--outputFile.json=${env.RUNNER_TEMP}/fixtures.json`, ...files.map(file => path.relative("server", file))],
  { env, stdio: "inherit" });
