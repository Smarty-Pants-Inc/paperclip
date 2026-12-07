import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, executionWorkspaces, issues, projects, type Db } from "@paperclipai/db";
import { executionWorkspaceService } from "../services/execution-workspaces.js";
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
});
