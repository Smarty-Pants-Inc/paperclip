// test-budget:allow-standalone-db: each case runs its own server process on its own database.
// Fork suite. A server that runs agents only in managed sandboxes removes Git settings it does not use from a task's
// repository, and first saves a copy of the settings file in one folder. The folder keeps to one total limit, in
// files and in bytes, however many repositories are cleaned. Real server process, real Git and real files: each case
// asks over HTTP whether a workspace can be closed, which runs `git status` in it, and then reads the folder.
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { lstat, mkdir, readdir, realpath, truncate, utimes, writeFile } from "node:fs/promises";
import { devNull } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { describe } from "vitest";
import { createDb, executionWorkspaces, projects } from "@paperclipai/db";
import { maintenanceTest } from "./helpers/maintenance/routes-test-harness.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const FILES = 1_000;
const MIB = 1024 * 1024;
const BYTES = 64 * MIB;
const HOUR_MS = 60 * 60 * 1000;
const run = promisify(execFile);
const git = (cwd: string, ...args: string[]) => run("git", ["-c", "user.name=T", "-c", "user.email=t@example.com", "-C", cwd, ...args],
  { env: { PATH: process.env.PATH, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: devNull } });
const nameFor = (file: string) => createHash("sha256").update(file).digest("hex");

async function withServer(databaseUrl: string, work: (context: {
  saved: string;
  /** A workspace whose repository has a setting Paperclip does not use. */
  workspace: () => Promise<{ config: string; readiness: () => Promise<{ git: { workspacePath: string } | null }> }>;
}) => Promise<void>) {
  const db = createDb(databaseUrl, { maxConnections: 2 });
  let server: Awaited<ReturnType<typeof startMaintenanceServer>> | undefined;
  try {
    server = await startMaintenanceServer(databaseUrl, { enabled: false });
    const { api } = server;
    await api("PATCH", "/instance/settings/experimental", { enableManagedSandboxOnly: true });
    const { id: companyId } = await api<{ id: string }>("POST", "/companies", { name: "Saved settings" });
    const root = path.join(await realpath(server.directory), "instances/maintenance-test");
    await work({
      saved: path.join(root, "saved-repository-settings"),
      async workspace() {
        const [project] = await db.insert(projects).values({ companyId, name: `Project ${randomUUID()}` }).returning();
        const cwd = path.join(root, "projects", companyId, project!.id, "repo");
        await mkdir(cwd, { recursive: true });
        await git(cwd, "init", "-q", "-b", "main");
        await git(cwd, "commit", "-q", "--allow-empty", "-m", "one");
        await git(cwd, "config", "unknown.setting", "1");
        const [workspace] = await db.insert(executionWorkspaces).values({ companyId, projectId: project!.id, mode: "shared_workspace",
          strategyType: "project_primary", name: "Repository", status: "active", providerType: "local_fs", cwd, providerRef: cwd }).returning();
        return { config: path.join(cwd, ".git/config"), readiness: () => api("GET", `/execution-workspaces/${workspace!.id}/close-readiness`) };
      },
    });
  } finally {
    try { await server?.stop(); } finally { await db.$client.end(); }
  }
}

/** Copies that earlier repositories left, the oldest first, all far younger than the 30 days a copy is kept. */
async function leaveCopies(saved: string, count: number, size: number): Promise<string[]> {
  await mkdir(saved, { recursive: true, mode: 0o700 });
  const names = Array.from({ length: count }, (_, index) => nameFor(`/earlier/repository-${index}/.git/config`));
  for (const [index, name] of names.entries()) {
    const file = path.join(saved, name);
    await writeFile(file, "", { mode: 0o600 });
    await truncate(file, size);
    const when = new Date(Date.now() - 24 * HOUR_MS + index * 1_000);
    await utimes(file, when, when);
  }
  return names;
}

async function read(saved: string) {
  const names = await readdir(saved);
  const sizes = await Promise.all(names.map(async name => (await lstat(path.join(saved, name))).size));
  return { names, files: names.length, bytes: sizes.reduce((sum, size) => sum + size, 0) };
}

describe("the folder of saved Git settings (fork)", () => {
  maintenanceTest("keeps to its limit in files and in bytes; the oldest copies make room for the new one", async ({ databaseUrl, expect }) => {
    await withServer(databaseUrl, async ({ saved, workspace }) => {
      const byCount = await leaveCopies(saved, FILES, 16);
      const first = await workspace();
      expect((await first.readiness()).git).not.toBeNull();
      const full = await read(saved);
      expect(full.names).toContain(nameFor(first.config));
      expect(full.files).toBe(FILES);
      expect(full.names).not.toContain(byCount[0]);
      expect(full.names).toContain(byCount[1]);

      const bySize = await leaveCopies(saved, 4, BYTES / 4);
      const second = await workspace();
      await second.readiness();
      const large = await read(saved);
      expect(large.names).toContain(nameFor(second.config));
      expect(large.bytes).toBeLessThanOrEqual(BYTES);
      expect(large.names).not.toContain(bySize[0]);
      expect(large.names).toContain(bySize[3]);
    });
  }, 180_000);

  maintenanceTest("removes the oldest copy, not a newer one, when a repository whose copy is the oldest is cleaned again", async ({ databaseUrl, expect }) => {
    await withServer(databaseUrl, async ({ saved, workspace }) => {
      // The folder grew past the limit before there was one, and its oldest copy is of this repository.
      const repository = await workspace();
      const later = await leaveCopies(saved, FILES, 16);
      const own = path.join(saved, nameFor(repository.config));
      await writeFile(own, "first version", { mode: 0o600 });
      const when = new Date(Date.now() - 48 * HOUR_MS);
      await utimes(own, when, when);
      expect((await repository.readiness()).git).not.toBeNull();
      expect((await read(saved)).names.sort()).toEqual([...later].sort());
    });
  }, 180_000);

  maintenanceTest("counts the lock files set aside there, and keeps none that is larger than a settings file can be", async ({ databaseUrl, expect }) => {
    await withServer(databaseUrl, async ({ saved, workspace }) => {
      // A stopped process left its lock file behind in each repository, long enough ago to be set aside.
      const leaveLock = async (config: string, size: number) => {
        await writeFile(`${config}.lock`, "");
        await truncate(`${config}.lock`, size);
        const when = new Date(Date.now() - HOUR_MS);
        await utimes(`${config}.lock`, when, when);
      };
      const setAside = (names: string[]) => names.filter(name => name.startsWith("config.lock-"));
      const earlier = await leaveCopies(saved, FILES, 16);
      const small = await workspace();
      await leaveLock(small.config, 16);
      await small.readiness();
      const counted = await read(saved);
      expect(counted.names).toContain(nameFor(small.config));
      expect(setAside(counted.names)).toHaveLength(1);
      expect(counted.files).toBe(FILES);

      const large = await workspace();
      await leaveLock(large.config, BYTES + MIB);
      await large.readiness();
      const after = await read(saved);
      expect(after.names).toContain(nameFor(large.config));
      expect(after.bytes).toBeLessThanOrEqual(BYTES);
      expect(setAside(after.names)).toEqual(setAside(counted.names));
      expect(after.names).toContain(earlier.at(-1));
    });
  }, 180_000);
});
