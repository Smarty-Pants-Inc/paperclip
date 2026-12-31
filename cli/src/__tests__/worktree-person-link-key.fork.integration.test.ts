import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, it, onTestFinished } from "vitest";
import {
  authAccounts,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  ensurePostgresDatabase,
  instanceUserRoles,
  issues,
  personLinkSigningKeys,
  runDatabaseBackup,
  runDatabaseRestore,
} from "@paperclipai/db";
import { ensureEmbeddedPostgres } from "../commands/worktree.js";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const run = promisify(execFile);
const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../..");
const support = await getEmbeddedPostgresTestSupport();

async function linkKeys(connectionString: string) {
  const db = createDb(connectionString);
  const rows = await db.select({ keyId: personLinkSigningKeys.keyId }).from(personLinkSigningKeys);
  await db.$client.end({ timeout: 5 });
  return rows.map((row) => row.keyId);
}

async function seedSource(connectionString: string) {
  const db = createDb(connectionString);
  const [companyId, userId, now] = [randomUUID(), "example-user", new Date()];
  await db.insert(authUsers).values({ id: userId, name: "Example", email: "person@example.com", emailVerified: true, createdAt: now, updatedAt: now });
  await db.insert(authAccounts).values({ id: "example-login", issuer: "local:credential", accountId: "person@example.com", providerId: "credential", userId, password: "example", createdAt: now, updatedAt: now });
  await db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: "EXA" });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active" });
  await db.insert(issues).values({ companyId, title: "Example", issueNumber: 1, identifier: "EXA-1" });
  await db.insert(personLinkSigningKeys).values({ slot: "active", keyId: "example", publicJwk: {}, privateKeyMaterial: { ciphertext: "example" } });
  await db.$client.end({ timeout: 5 });
}

it.skipIf(!support.supported).each(["minimal", "full"])(
  "paperclipai worktree init leaves out the server's key for linked accounts with --seed-mode %s",
  async (seedMode) => {
    const root = fs.mkdtempSync(path.join(fs.realpathSync(os.tmpdir()), "paperclip-worktree-link-key-"));
    onTestFinished(() => fs.rmSync(root, { recursive: true, force: true }));
    const source = await startEmbeddedPostgresTestDatabase("paperclip-worktree-link-key-source-");
    onTestFinished(() => source.cleanup());
    await seedSource(source.connectionString);
    expect(await linkKeys(source.connectionString)).toEqual(["example"]);

    const [home, worktree] = [path.join(root, "source"), path.join(root, "copy")];
    const [config, keyFilePath] = [path.join(home, "config.json"), path.join(home, "master.key")];
    for (const dir of [home, worktree]) fs.mkdirSync(dir);
    fs.writeFileSync(keyFilePath, "source-master-key");
    fs.writeFileSync(config, JSON.stringify({
      $meta: { version: 1, updatedAt: "2026-01-01T00:00:00.000Z", source: "configure" },
      database: { mode: "postgres", connectionString: source.connectionString },
      logging: { mode: "file", logDir: path.join(home, "logs") },
      server: { deploymentMode: "authenticated", exposure: "private", host: "127.0.0.1", port: 3100 },
      secrets: { provider: "local_encrypted", localEncrypted: { keyFilePath } },
    }));
    await run(process.execPath, [
      path.join(repoRoot, "cli/node_modules/tsx/dist/cli.mjs"), path.join(repoRoot, "cli/src/index.ts"),
      "worktree", "init", "--name", "copy", "--home", path.join(root, "home"), "--from-config", config, "--seed-mode", seedMode,
    ], { cwd: worktree, maxBuffer: 10 * 1024 * 1024 });

    const { database } = JSON.parse(fs.readFileSync(path.join(worktree, ".paperclip", "config.json"), "utf8"));
    const copy = await ensureEmbeddedPostgres(database.embeddedPostgresDataDir, database.embeddedPostgresPort);
    onTestFinished(() => copy.stop());
    expect(await linkKeys(`postgres://paperclip:paperclip@127.0.0.1:${copy.port}/paperclip`)).toEqual([]);
  },
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
);

it.skipIf(!support.supported)("a server's own backup keeps its key for linked accounts", async () => {
  const root = fs.mkdtempSync(path.join(fs.realpathSync(os.tmpdir()), "paperclip-backup-link-key-"));
  onTestFinished(() => fs.rmSync(root, { recursive: true, force: true }));
  const source = await startEmbeddedPostgresTestDatabase("paperclip-backup-link-key-source-");
  onTestFinished(() => source.cleanup());
  await seedSource(source.connectionString);
  const { backupFile } = await runDatabaseBackup({
    connectionString: source.connectionString,
    backupDir: root,
    retention: { dailyDays: 1, weeklyWeeks: 1, monthlyMonths: 1 },
    includeMigrationJournal: true,
  });
  const restored = new URL(source.connectionString);
  restored.pathname = "/postgres";
  await ensurePostgresDatabase(restored.toString(), "restored");
  restored.pathname = "/restored";
  await runDatabaseRestore({ connectionString: restored.toString(), backupFile });
  expect(await linkKeys(restored.toString())).toEqual(["example"]);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
