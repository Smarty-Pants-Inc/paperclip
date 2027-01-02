import { randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { expect, it, onTestFinished } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, instanceUserRoles, issues } from "@paperclipai/db";
import { ensureEmbeddedPostgres, readWorktreeSeedManifest, worktreeInitCommand } from "../commands/worktree.js";
import type { PaperclipConfig } from "../config/schema.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// A minimal worktree copy leaves the runs out. The copies of their secret registries belong to the runs. In the seed, these
// encrypted values would go along without their runs, and nothing would say so: a restore does not check foreign keys.
it.skipIf(!support.supported)("a minimal worktree copy restores without the runs' secret registries, and keeps them for its own runs", async () => {
  const root = fs.mkdtempSync(path.join(fs.realpathSync(os.tmpdir()), "worktree-run-registries-"));
  const cwd = process.cwd();
  onTestFinished(() => { process.chdir(cwd); fs.rmSync(root, { recursive: true, force: true }); });
  const source = await startEmbeddedPostgresTestDatabase("worktree-run-registries-source-");
  onTestFinished(() => source.cleanup());

  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = "local-board", now = new Date();
  const registry = { paperclipSecretRedactions: [{ fingerprintSha256: "0".repeat(64), material: { scheme: "made-up" } }] };
  const run = { companyId, agentId, issueId, status: "succeeded", contextSnapshot: { issueId, ...registry } };
  const copies = async (db: ReturnType<typeof createDb>) =>
    [...await db.execute<{ registries: unknown }>(sql`select registries from heartbeat_run_secret_registries`)].map(row => row.registries);
  const db = createDb(source.connectionString);
  await db.insert(authUsers).values({ id: userId, name: "Board", email: "board@example.invalid", emailVerified: true, createdAt: now, updatedAt: now });
  await db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
  await db.insert(companies).values({ id: companyId, name: "Seed source", issuePrefix: "SEED" });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker" });
  await db.insert(issues).values({ id: issueId, companyId, title: "A task", issueNumber: 1, identifier: "SEED-1" });
  await db.insert(heartbeatRuns).values(run);
  expect(await copies(db)).toEqual([registry]);
  await db.$client.end({ timeout: 5 });

  const sourceDir = path.join(root, "source"), worktree = path.join(root, "minimal-copy"), keyFilePath = path.join(sourceDir, "secrets", "master.key");
  fs.mkdirSync(path.dirname(keyFilePath), { recursive: true });
  fs.mkdirSync(worktree);
  fs.writeFileSync(keyFilePath, "source-master-key");
  const config: PaperclipConfig = {
    $meta: { version: 1, updatedAt: now.toISOString(), source: "configure" },
    database: { mode: "postgres", connectionString: source.connectionString, embeddedPostgresDataDir: path.join(sourceDir, "db"), embeddedPostgresPort: 54329,
      backup: { enabled: true, intervalMinutes: 60, retentionDays: 30, dir: path.join(sourceDir, "backups") } },
    logging: { mode: "file", logDir: path.join(sourceDir, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", host: "127.0.0.1", port: 3100, allowedHostnames: ["localhost"], serveUi: true },
    auth: { baseUrlMode: "auto", disableSignUp: false },
    telemetry: { enabled: false },
    storage: { provider: "local_disk", localDisk: { baseDir: path.join(sourceDir, "storage") }, s3: { bucket: "paperclip", region: "us-east-1", prefix: "", forcePathStyle: false } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath } },
  };
  const fromConfig = path.join(sourceDir, "config.json");
  fs.writeFileSync(fromConfig, JSON.stringify(config));
  process.chdir(worktree);
  await worktreeInitCommand({ name: "minimal-copy", home: path.join(root, "worktrees"), fromConfig, seedMode: "minimal", force: true });

  const targetConfigPath = path.join(worktree, ".paperclip", "config.json");
  expect(readWorktreeSeedManifest(targetConfigPath)).toMatchObject({ state: "verified", phase: "complete" });
  const { database } = JSON.parse(fs.readFileSync(targetConfigPath, "utf8")) as PaperclipConfig;
  const target = await ensureEmbeddedPostgres(database.embeddedPostgresDataDir, database.embeddedPostgresPort);
  onTestFinished(() => target.stop());
  const copy = createDb(`postgres://paperclip:paperclip@127.0.0.1:${target.port}/paperclip`);
  try {
    expect(await copy.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId))).toHaveLength(1);
    expect(await copy.select({ id: heartbeatRuns.id }).from(heartbeatRuns)).toEqual([]);
    expect(await copies(copy)).toEqual([]);
    await copy.insert(heartbeatRuns).values(run);
    expect(await copies(copy)).toEqual([registry]);
  } finally {
    await copy.$client.end({ timeout: 5 });
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
