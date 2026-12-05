import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { companies, createDb, executionWorkspaces, issueWorkProducts, issues, projects, type Db } from "@paperclipai/db";
import { executionWorkspaceService } from "../services/execution-workspaces.js";
import { gitDirtyWitness, gitDirtyWitnessHolds, gitInspectionStamp } from "../services/git-inspection-stamp.js";
import { WORKSPACE_GIT_SCAN_ERROR_CODES, WorkspaceGitScanError, workspaceGitOperationScheduler } from "../services/workspace-git-operation-scheduler.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const execFileAsync = promisify(execFile);
const support = await getEmbeddedPostgresTestSupport();
const HOUR = 3_600_000;

// Every git process appends to the GIT_TRACE file, so the file counts them all,
// whichever code path started them.
(support.supported ? describe : describe.skip)("terminal workspace kept inspection", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let root: string;
  let tracePath: string;
  const previousTrace = process.env.GIT_TRACE;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("terminal-workspace-kept-inspection-");
    db = createDb(temporary.connectionString);
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-kept-inspection-")));
    tracePath = path.join(root, "git-trace.log");
  }, 120_000);
  afterEach(async () => {
    vi.restoreAllMocks();
    if (previousTrace === undefined) delete process.env.GIT_TRACE; else process.env.GIT_TRACE = previousTrace;
    await db.execute(sql`truncate companies cascade`);
  });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); await fs.rm(root, { recursive: true, force: true }); });

  const git = (cwd: string, ...args: string[]) => execFileAsync("git", ["-C", cwd, ...args], { cwd, env: { ...process.env, GIT_TRACE: "0" } })
    .then(result => result.stdout.trim());

  // A linked worktree on a branch one commit ahead of `main`: terminal, past the
  // cooldown, and not delivered, so every sweep keeps it.
  async function seed() {
    const repo = path.join(root, `repo-${randomUUID()}`), worktree = path.join(root, `worktree-${randomUUID()}`);
    await fs.mkdir(repo);
    await git(repo, "init", "-b", "main");
    await git(repo, "config", "user.name", "Paperclip Test");
    await git(repo, "config", "user.email", "test@paperclip.local");
    await fs.writeFile(path.join(repo, "README.md"), "# Test repo\n");
    await git(repo, "add", "README.md");
    await git(repo, "commit", "-m", "Initial commit");
    await git(repo, "worktree", "add", "-b", "work", worktree);
    await fs.writeFile(path.join(worktree, "work.txt"), "work\n");
    await git(worktree, "add", "work.txt");
    await git(worktree, "commit", "-m", "Work");
    const companyId = randomUUID(), projectId = randomUUID(), id = randomUUID(), issueId = randomUUID();
    const old = new Date(Date.now() - 48 * HOUR);
    await db.insert(companies).values({ id: companyId, name: "Kept", issuePrefix: `K${companyId.slice(0, 6)}` });
    await db.insert(projects).values({ id: projectId, companyId, name: "Project", status: "in_progress" });
    await db.insert(executionWorkspaces).values({ id, companyId, projectId, mode: "isolated_workspace", strategyType: "git_worktree",
      name: id, status: "active", providerType: "git_worktree", cwd: worktree, providerRef: worktree,
      repoUrl: "https://github.com/paperclipai/paperclip.git", baseRef: "main", branchName: "work", createdAt: old, updatedAt: old });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Done", status: "done", executionWorkspaceId: id,
      completedAt: old, updatedAt: old });
    await db.update(executionWorkspaces).set({ sourceIssueId: issueId, updatedAt: old }).where(eq(executionWorkspaces.id, id));
    return { repo, worktree, companyId, id, issueId };
  }

  function start(options: Parameters<typeof executionWorkspaceService>[1] = {}) {
    const service = executionWorkspaceService(db, { workspaceReaperCooldownDays: 1, ...options });
    // Returns the sweep result and how many git processes the sweep started.
    const sweep = async () => {
      await fs.rm(tracePath, { force: true });
      process.env.GIT_TRACE = tracePath;
      try {
        const result = await service.sweepTerminalWorkspaces();
        const trace = await fs.readFile(tracePath, "utf8").catch(() => "");
        return { result, gitStarts: trace.split("\n").filter(line => line.includes("trace: built-in: git")).length };
      } finally {
        delete process.env.GIT_TRACE;
      }
    };
    return { service, sweep };
  }
  const status = (id: string) => db.select({ status: executionWorkspaces.status }).from(executionWorkspaces)
    .where(eq(executionWorkspaces.id, id)).then(rows => rows[0]!.status);

  it("starts no git process on a second pass over an unchanged kept workspace", async () => {
    const seeded = await seed();
    const { sweep } = start();
    const first = await sweep();
    expect(first.result).toMatchObject({ checked: 1, archived: 0, skippedUndelivered: 1 });
    // rev-parse --show-toplevel, status, rev-list, rev-parse HEAD.
    expect(first.gitStarts).toBe(4);
    for (let pass = 0; pass < 3; pass++) {
      const again = await sweep();
      expect(again.result).toMatchObject({ checked: 1, archived: 0, skippedUndelivered: 1 });
      expect(again.gitStarts).toBe(0);
    }
    expect(await status(seeded.id)).toBe("active");
  }, 60_000);

  it("inspects again when the branch, the base ref or the index moves", async () => {
    const seeded = await seed();
    const { sweep } = start();
    expect((await sweep()).gitStarts).toBe(4);
    expect((await sweep()).gitStarts).toBe(0);

    await fs.writeFile(path.join(seeded.worktree, "more.txt"), "more\n");
    await git(seeded.worktree, "add", "more.txt");
    const staged = await sweep();
    expect(staged.gitStarts).toBe(4);
    expect(staged.result).toMatchObject({ archived: 0, skippedUndelivered: 1 });
    expect((await sweep()).gitStarts).toBe(0);

    await git(seeded.worktree, "commit", "-m", "More");
    expect((await sweep()).gitStarts).toBe(4);
    expect((await sweep()).gitStarts).toBe(0);

    // The base catches up with the branch: the workspace is now delivered by
    // ancestry, and the sweep must see it on the very next pass and archive it.
    await git(seeded.repo, "merge", "--ff-only", "work");
    const delivered = await sweep();
    expect(delivered.gitStarts).toBeGreaterThanOrEqual(4);
    expect(delivered.result).toMatchObject({ archived: 1, cleanupFailed: 0 });
    expect(await status(seeded.id)).toBe("archived");
  }, 60_000);

  it("keeps a dirty workspace without walking it, and inspects again once the dirt is gone", async () => {
    const seeded = await seed();
    await git(seeded.repo, "merge", "--ff-only", "work");
    const scratch = path.join(seeded.worktree, "scratch.txt");
    await fs.writeFile(scratch, "local only\n");
    const { sweep } = start();
    const first = await sweep();
    expect(first.gitStarts).toBe(4);
    expect(first.result).toMatchObject({ archived: 0, skippedUndelivered: 1 });
    expect((await sweep()).gitStarts).toBe(0);
    expect(await status(seeded.id)).toBe("active");

    // Nothing git records changes when an untracked file is removed.
    await fs.rm(scratch);
    const clean = await sweep();
    expect(clean.gitStarts).toBeGreaterThanOrEqual(4);
    expect(clean.result).toMatchObject({ archived: 1, cleanupFailed: 0 });
    expect(await status(seeded.id)).toBe("archived");
  }, 60_000);

  it("never archives from a reused answer: a pull request merged later gets a fresh inspection", async () => {
    const seeded = await seed();
    const head = await git(seeded.worktree, "rev-parse", "HEAD");
    let merged = false;
    const { service, sweep } = start({ resolvePullRequestDetails: async () => merged
      ? { state: "merged" as const, headRef: "work", headSha: head }
      : { state: "open" as const, headRef: "work", headSha: head } });
    await db.insert(issueWorkProducts).values({ companyId: seeded.companyId, issueId: seeded.issueId, type: "pull_request", provider: "github",
      title: "Work", url: "https://github.com/paperclipai/paperclip/pull/7", status: "open" });
    expect((await sweep()).gitStarts).toBe(4);
    expect((await sweep()).gitStarts).toBe(0);

    // Dirt that arrived after the kept answer was stored. The reused answer says
    // "clean"; only a fresh inspection can see it and keep the workspace.
    await fs.writeFile(path.join(seeded.worktree, "late.txt"), "late\n");
    merged = true;
    // The merge reaches the sweep as an issue hint, which also ends its cached pull request state.
    service.terminalWorkspaceWorkSettled(new Set([`issue:${seeded.issueId}`]), { targeted: true });
    const fresh = await sweep();
    expect(fresh.gitStarts).toBe(4);
    expect(fresh.result).toMatchObject({ archived: 0, skippedUndelivered: 1 });
    expect(await status(seeded.id)).toBe("active");
    expect(await fs.readFile(path.join(seeded.worktree, "late.txt"), "utf8")).toBe("late\n");
  }, 60_000);

  it("does not repeat a scan that ran to its time limit until the working tree's git state changes", async () => {
    const seeded = await seed();
    const scan = vi.spyOn(workspaceGitOperationScheduler, "run")
      .mockRejectedValue(new WorkspaceGitScanError(WORKSPACE_GIT_SCAN_ERROR_CODES.timeout, "Workspace Git scan timed out"));
    const { sweep } = start();
    const first = await sweep();
    expect(first.result).toMatchObject({ archived: 0, skippedUndelivered: 1 });
    expect(scan).toHaveBeenCalledTimes(1);
    for (let pass = 0; pass < 3; pass++) {
      const again = await sweep();
      expect(again.result).toMatchObject({ archived: 0, skippedUndelivered: 1 });
      expect(again.gitStarts).toBe(0);
    }
    expect(scan).toHaveBeenCalledTimes(1);
    await git(seeded.worktree, "commit", "--allow-empty", "-m", "Changed");
    expect((await sweep()).result).toMatchObject({ archived: 0, skippedUndelivered: 1 });
    expect(scan).toHaveBeenCalledTimes(2);
    expect(await status(seeded.id)).toBe("active");
  }, 60_000);

  it("still repeats a scan that failed for another reason", async () => {
    await seed();
    const scan = vi.spyOn(workspaceGitOperationScheduler, "run").mockRejectedValue(new Error("scan queue unavailable"));
    const { sweep } = start();
    await sweep();
    await sweep();
    expect(scan).toHaveBeenCalledTimes(2);
  }, 60_000);

  it("stamps what the inspection read and proves a dirty tree without walking it", async () => {
    const seeded = await seed();
    const before = await gitInspectionStamp(seeded.worktree, "main");
    expect(before?.root).toBe(seeded.worktree);
    expect((await gitInspectionStamp(seeded.worktree, "main"))?.stamp).toBe(before!.stamp);
    // A base ref that needs git's revision syntax cannot be stamped.
    expect(await gitInspectionStamp(seeded.worktree, "main~1")).toBeNull();
    expect(await gitInspectionStamp(path.join(root, "missing"), "main")).toBeNull();
    await git(seeded.repo, "commit", "--allow-empty", "-m", "Base moved");
    expect((await gitInspectionStamp(seeded.worktree, "main"))?.stamp).not.toBe(before!.stamp);
    await git(seeded.repo, "pack-refs", "--all");
    const packed = await gitInspectionStamp(seeded.worktree, "main");
    await git(seeded.repo, "commit", "--allow-empty", "-m", "Base moved again");
    expect((await gitInspectionStamp(seeded.worktree, "main"))?.stamp).not.toBe(packed!.stamp);

    const later = Date.now() + 60_000;
    expect(await gitDirtyWitness(seeded.worktree, ["M  work.txt"], later)).toEqual({ kind: "staged" });
    expect(await gitDirtyWitness(seeded.worktree, ["?? gone.txt"], later)).toBeNull();
    expect(await gitDirtyWitness(seeded.worktree, ["?? \"odd name.txt\""], later)).toBeNull();
    const deleted = await gitDirtyWitness(seeded.worktree, [" D removed.txt"], later);
    expect(deleted).toEqual({ kind: "absent", path: path.join(seeded.worktree, "removed.txt") });
    expect(await gitDirtyWitnessHolds(deleted!)).toBe(true);
    // A file changed just before the inspection may have changed during it.
    expect(await gitDirtyWitness(seeded.worktree, [" M work.txt"], Date.now())).toBeNull();
    const modified = await gitDirtyWitness(seeded.worktree, [" M work.txt"], later);
    expect(modified).toMatchObject({ kind: "unchanged" });
    expect(await gitDirtyWitnessHolds(modified!)).toBe(true);
    await fs.writeFile(path.join(seeded.worktree, "work.txt"), "work, restored\n");
    expect(await gitDirtyWitnessHolds(modified!)).toBe(false);
  }, 60_000);
});
