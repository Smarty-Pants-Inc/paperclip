import { execFile } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createDb, executionWorkspaceSnapshots, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import {
  captureRemoteWorkspaceDirectory,
  restoreRemoteWorkspaceArchive,
} from "./remote-workspace-snapshot-archive.js";
import { beginWorkspaceSnapshot, uploadWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";

const execute = promisify(execFile);
const gitEnv = {
  ...process.env,
  GIT_CONFIG_NOSYSTEM: "1",
  GIT_CONFIG_GLOBAL: os.devNull,
  GIT_TERMINAL_PROMPT: "0",
  GIT_AUTHOR_NAME: "Snapshot Test",
  GIT_COMMITTER_NAME: "Snapshot Test",
  GIT_AUTHOR_EMAIL: "snapshot@example.test",
  GIT_COMMITTER_EMAIL: "snapshot@example.test",
};

const EXCLUDED_DIRECTORY = ".paperclip-runtime";

async function git(cwd: string, ...args: string[]): Promise<string> {
  return (await execute("git", ["-C", cwd, ...args], { env: gitEnv })).stdout.trim();
}

async function commit(cwd: string, ...paths: string[]): Promise<void> {
  await git(cwd, "add", "--", ...(paths.length ? paths : ["."]));
  await git(cwd, "commit", "-qm", "fixture");
}

async function readManifest(archivePath: string): Promise<{
  excluded: string[];
  excludedEntries?: Array<{ path: string; byteSize: number }>;
  entries: Array<{ path: string; type: string }>;
}> {
  const handle = await fs.open(archivePath, "r");
  try {
    const header = Buffer.alloc(10);
    await handle.read(header, 0, header.length, 0);
    const size = header.readUInt32BE(6);
    const body = Buffer.alloc(size);
    await handle.read(body, 0, size, 10);
    return JSON.parse(body.toString("utf8")) as {
      excluded: string[];
      excludedEntries?: Array<{ path: string; byteSize: number }>;
      entries: Array<{ path: string; type: string }>;
    };
  } finally {
    await handle.close();
  }
}

describe("workspace archive build-output exclusion corrections", () => {
  let scratch: string;

  beforeEach(async () => {
    scratch = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-build-output-exclusion-fork-")));
  });

  afterEach(async () => {
    await fs.rm(scratch, { recursive: true, force: true });
  });

  async function initRepo(name = "workspace"): Promise<string> {
    const workspace = path.join(scratch, name);
    await fs.mkdir(workspace, { recursive: true });
    await git(workspace, "init", "-q", "-b", "main");
    return workspace;
  }

  it("keeps a nested checkout under an ignored build directory with its uncommitted edit and unpushed commit", async () => {
    const workspace = await initRepo();
    await fs.writeFile(path.join(workspace, "package.json"), "{\"name\":\"outer\"}\n");
    await fs.writeFile(path.join(workspace, ".gitignore"), "build/\n");
    await commit(workspace);

    const checkout = path.join(workspace, "build", "checkout");
    await fs.mkdir(checkout, { recursive: true });
    await git(checkout, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(checkout, "tracked.txt"), "first version\n");
    await commit(checkout);
    await fs.writeFile(path.join(checkout, "unpushed.txt"), "unpushed commit contents\n");
    await commit(checkout, "unpushed.txt");
    const nestedHead = await git(checkout, "rev-parse", "HEAD");
    await fs.writeFile(path.join(checkout, "tracked.txt"), "uncommitted edit\n");
    expect(await git(checkout, "status", "--porcelain")).toContain("tracked.txt");

    const archivePath = path.join(scratch, "nested-repo.pcws");
    const result = await captureRemoteWorkspaceDirectory({ cwd: workspace, archivePath });
    const manifest = await readManifest(archivePath);

    expect(manifest.excluded).not.toContain("build");
    expect(manifest.excluded).not.toContain("build/checkout");
    expect(manifest.entries.some(entry => entry.path === "build/checkout/tracked.txt")).toBe(true);
    expect(manifest.entries.some(entry => entry.path === "build/checkout/unpushed.txt")).toBe(true);
    expect(manifest.entries.some(entry => entry.path === "build/checkout/.git")).toBe(true);

    const restored = path.join(scratch, "restored-nested-repo");
    await restoreRemoteWorkspaceArchive({ archivePath, targetDir: restored, expectedManifestDigest: result.manifestDigest });
    const restoredCheckout = path.join(restored, "build", "checkout");
    expect(await fs.readFile(path.join(restoredCheckout, "tracked.txt"), "utf8")).toBe("uncommitted edit\n");
    expect(await fs.readFile(path.join(restoredCheckout, "unpushed.txt"), "utf8")).toBe("unpushed commit contents\n");
    expect(await git(restoredCheckout, "rev-parse", "HEAD")).toBe(nestedHead);
    expect(await git(restoredCheckout, "status", "--porcelain")).toContain("tracked.txt");
  }, 60_000);

  it("retries the same boundary after the disk-full fallback capture and a failed journaled upload", async () => {
    const postgres = await startEmbeddedPostgresTestDatabase("remote-workspace-exclusion-fix-", { localOnly: true });
    const db = createDb(postgres.connectionString);
    const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-exclusion-retry-")));
    try {
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
      const storage = createStorageService(createLocalDiskStorageProvider(path.join(root, "objects")));

      const workspace = path.join(root, "workspace");
      await fs.mkdir(workspace, { recursive: true });
      await git(workspace, "init", "-q", "-b", "main");
      await fs.writeFile(path.join(workspace, "result.txt"), "saved result\n");
      await commit(workspace);
      await fs.mkdir(path.join(workspace, EXCLUDED_DIRECTORY), { recursive: true });
      await fs.writeFile(path.join(workspace, EXCLUDED_DIRECTORY, "runtime-state.log"), "runtime state that has bytes\n");

      // A normal capture sees .paperclip-runtime and measures it; the read-only
      // fallback transfer omits it and captures the copy with the same exclude.
      const normalArchive = path.join(root, "normal.pcws");
      const normal = await captureRemoteWorkspaceDirectory({ cwd: workspace, archivePath: normalArchive });
      const copy = path.join(root, "fallback-copy");
      await fs.cp(workspace, copy, {
        recursive: true,
        verbatimSymlinks: true,
        filter: source => {
          const relative = path.relative(workspace, source).split(path.sep).join("/");
          return relative !== EXCLUDED_DIRECTORY && !relative.startsWith(`${EXCLUDED_DIRECTORY}/`);
        },
      });
      const fallbackArchive = path.join(root, "fallback.pcws");
      const fallback = await captureRemoteWorkspaceDirectory({
        cwd: copy,
        archivePath: fallbackArchive,
        exclude: [EXCLUDED_DIRECTORY],
      });
      expect((await readManifest(normalArchive)).excludedEntries?.find(entry => entry.path === EXCLUDED_DIRECTORY)?.byteSize)
        .toBeGreaterThan(0);
      expect((await readManifest(fallbackArchive)).excludedEntries?.find(entry => entry.path === EXCLUDED_DIRECTORY)).toEqual({
        path: EXCLUDED_DIRECTORY,
        byteSize: 0,
      });

      const companyId = randomUUID();
      const workspaceId = randomUUID();
      const { id: snapshotId } = await beginWorkspaceSnapshot(db, {
        companyId,
        workspaceId,
        operationId: randomUUID(),
        generation: 1,
        epoch: 1,
      });

      let failedUpload = false;
      const failingUploadStorage = {
        ...storage,
        putFile: async (upload: Parameters<typeof storage.putFile>[0]) => {
          if (!failedUpload) {
            failedUpload = true;
            throw new Error("journaled upload storage unavailable");
          }
          return storage.putFile(upload);
        },
      };
      await expect(uploadWorkspaceSnapshot({
        db,
        storage: failingUploadStorage,
        companyId,
        workspaceId,
        snapshotId,
        archivePath: fallbackArchive,
        manifestDigest: fallback.manifestDigest,
      })).rejects.toThrow("journaled upload storage unavailable");
      const [journaled] = await db.select().from(executionWorkspaceSnapshots)
        .where(eq(executionWorkspaceSnapshots.id, snapshotId));
      expect(journaled?.metadata?.uploads).toHaveLength(1);

      const saved = await uploadWorkspaceSnapshot({
        db,
        storage,
        companyId,
        workspaceId,
        snapshotId,
        archivePath: normalArchive,
        manifestDigest: normal.manifestDigest,
      });
      expect(fallback.manifestDigest).toBe(normal.manifestDigest);
      expect(saved.manifestDigest).toBe(normal.manifestDigest);

      const restored = path.join(root, "restored");
      await restoreRemoteWorkspaceArchive({
        archivePath: normalArchive,
        targetDir: restored,
        expectedManifestDigest: saved.manifestDigest,
      });
      expect(await fs.readFile(path.join(restored, "result.txt"), "utf8")).toBe("saved result\n");
      await expect(fs.stat(path.join(restored, EXCLUDED_DIRECTORY))).rejects.toMatchObject({ code: "ENOENT" });
    } finally {
      vi.unstubAllEnvs();
      await postgres.cleanup();
      await fs.rm(root, { recursive: true, force: true });
    }
  }, 60_000);
});
