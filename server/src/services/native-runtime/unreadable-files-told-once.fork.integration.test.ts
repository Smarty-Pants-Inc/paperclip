import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, asc, eq } from "drizzle-orm";
import { agents, companies, createDb, executionWorkspaces, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finishWorkspaceSaveCheck, WORKSPACE_SAVE_CHECK_EVENT_TYPE, workspaceSaveCheckFeedback } from "./native-workspace-save-check.js";

const run = promisify(execFile);
const gitEnv = { ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null" };
const support = await getEmbeddedPostgresTestSupport();
// Root reads every file, whatever its rights are.
const suite = support.supported && process.getuid?.() !== 0 ? describe : describe.skip;

/**
 * Before a turn ends, the agent hears which files the save could not read, once per run. The real check script runs on
 * a real folder, and the run events are real rows; a local process runner stands in for the sandbox's command runner.
 */
suite("files the workspace save cannot read, before the turn ends", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  const made: string[] = [];
  const companyId = randomUUID(), agentId = randomUUID(), uid = process.getuid?.();

  const runner: Pick<CommandManagedRuntimeRunner, "execute"> = {
    async execute(input) {
      const startedAt = new Date().toISOString();
      const { stdout, stderr } = await run(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs,
        env: { ...gitEnv, ...input.env }, maxBuffer: 8 * 1024 * 1024 });
      return { exitCode: 0, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt };
    },
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-unreadable-files-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
    await db.insert(companies).values({ id: companyId, name: "Unreadable files", issuePrefix: "UNF" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Unreadable files agent", adapterType: "paperclip_runner", status: "running" });
  }, 120_000);

  afterAll(async () => {
    for (const dir of made.splice(0)) {
      await run("chmod", ["-R", "u+rwX", dir]);
      await fs.rm(dir, { recursive: true, force: true });
    }
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function seed() {
    const workspace = await fs.mkdtemp(path.join(os.tmpdir(), "unreadable-files-"));
    made.push(workspace);
    await fs.mkdir(path.join(workspace, "data"));
    await fs.writeFile(path.join(workspace, "readme.txt"), "open\n");
    const runId = randomUUID(), workspaceId = randomUUID(), leaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", startedAt: new Date() });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, mode: "isolated_workspace", strategyType: "remote_sandbox",
      name: "Unreadable files box", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null, source: { kind: "empty" },
        location: { environmentId: randomUUID(), leaseId, providerLeaseId: "unreadable-files-lease", remoteCwd: workspace },
        writerRunId: runId, dirty: true } } });
    const close = async (name: string, rights = 0) => {
      await fs.mkdir(path.dirname(path.join(workspace, name)), { recursive: true });
      await fs.writeFile(path.join(workspace, name), "kept\n");
      await fs.chmod(path.join(workspace, name), rights);
    };
    const finish = (blocked = false) => finishWorkspaceSaveCheck({
      db: db as never, binding: { companyId, agentId, executionWorkspaceId: workspaceId }, runId, pluginTask: null,
      remoteTarget: { leaseId }, runner, result: { reportedWorkDisposition: blocked ? "blocked" : null } })
      .then(() => "went through", (error: Error) => error.message);
    const events = async () => (await db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, WORKSPACE_SAVE_CHECK_EVENT_TYPE)))
      .orderBy(asc(heartbeatRunEvents.seq)));
    const outcomes = async () => (await events()).map(row => {
      const payload = row.payload as { outcome?: string; reason?: string | null; handedBack?: boolean };
      return [payload.outcome, payload.reason, payload.handedBack];
    });
    return { workspace, close, finish, events, outcomes };
  }

  it.each([false, true])("names the file, its owner and its rights once, then lets the report go through (blocked report: %s)", async blocked => {
    const box = await seed();
    await box.close("data/written by root.db", 0o200);
    const first = await box.finish(blocked);
    expect(first).toContain(`"data/written by root.db" (owner uid ${uid}, rights 0200)`);
    expect(first).not.toContain("readme.txt");
    expect(await box.finish(blocked)).toBe("went through");
    expect(await box.finish(blocked)).toBe("went through");
    expect(await box.outcomes()).toEqual([["refused", "fs_eacces", true], ["refused", "fs_eacces", false], ["refused", "fs_eacces", false]]);
    // The run's record never holds the path, and the file stays as it was.
    expect(JSON.stringify(await box.events())).not.toContain("written by root");
    expect((await fs.stat(path.join(box.workspace, "data/written by root.db"))).mode & 0o777).toBe(0o200);
  }, 60_000);

  it("passes once the agent moved the file out", async () => {
    const box = await seed();
    await box.close("data/closed.db");
    expect(await box.finish()).toContain('"data/closed.db"');
    await fs.rename(path.join(box.workspace, "data/closed.db"), path.join(await fs.mkdtemp(path.join(os.tmpdir(), "unreadable-files-out-")), "closed.db"));
    expect(await box.finish()).toBe("went through");
    expect(await box.outcomes()).toEqual([["refused", "fs_eacces", true], ["passed", null, undefined]]);
  }, 60_000);

  it.each([0o000, 0o300, 0o600])("names a folder it cannot read or enter, not what is inside (rights %o)", async rights => {
    const box = await seed();
    await fs.mkdir(path.join(box.workspace, "data/locked"));
    await fs.writeFile(path.join(box.workspace, "data/locked/inside.txt"), "kept\n");
    await fs.chmod(path.join(box.workspace, "data/locked"), rights);
    const first = await box.finish();
    expect(first).toContain(`"data/locked" (owner uid ${uid}, rights ${rights.toString(8).padStart(4, "0")})`);
    expect(first).not.toContain("inside.txt");
    expect(await box.finish()).toBe("went through");
  }, 60_000);

  it("says nothing of a file the save leaves out anyway, nor of one that only others cannot read", async () => {
    const box = await seed();
    await box.close(".paperclip-runtime/closed.sock");
    await box.close("data/mine.key", 0o600);
    await fs.writeFile(path.join(box.workspace, "package.json"), "{}\n");
    await box.close("node_modules/package/closed.js");
    expect(await box.finish()).toBe("went through");
    expect(await box.outcomes()).toEqual([["passed", null, undefined]]);
  }, 60_000);

  it("names an unfinished repository state first, every time, and the file after it", async () => {
    const box = await seed();
    await run("git", ["init", "-q"], { cwd: box.workspace, env: gitEnv });
    await run("git", ["config", "remote.https://example.invalid/source.git.promisor", "true"], { cwd: box.workspace, env: gitEnv });
    await box.close("data/closed.db");
    for (let attempt = 0; attempt < 2; attempt++) expect(await box.finish()).toMatch(/partial-clone remote with no url setting/);
    await run("git", ["config", "--unset-all", "remote.https://example.invalid/source.git.promisor"], { cwd: box.workspace, env: gitEnv });
    expect(await box.finish()).toContain('"data/closed.db"');
    expect(await box.finish()).toBe("went through");
  }, 60_000);

  // The provider's session cuts the text at 1,024 characters, and the agent hears it once.
  it.each([["short", 12, 23], ["long", 90, 23], ["one, too long", 900, 1]])(
    "says first what to do and how many there are, then names whole files while there is room (names: %s)", async (_kind, length, count) => {
      const box = await seed();
      const deep = (at: number) => `data/closed-${at}-`.padEnd(length, "x").replace(/.{200}/g, part => `${part}/`);
      for (let at = 10; at < 10 + count; at++) await box.close(deep(at));
      const first = await box.finish();
      expect(first.length).toBeLessThanOrEqual(1_024);
      expect(first).toContain(`cannot read ${count === 1 ? "1 entry" : `${count} entries`} of this workspace`);
      expect(first).toContain("Then submit the same report again in this turn.");
      expect(first).toContain(`it goes through, and the save leaves ${count === 1 ? "it" : "them"} out and saves all other files`);
      const named = [...first.matchAll(/"(data[^"]*)" \(owner uid \d+, rights 0000\)/g)].map(([, name]) => name);
      expect(named).toEqual(Array.from({ length: named.length }, (_, at) => deep(at + 10)));
      if (count > 1) expect(named.length).toBeGreaterThan(0);
      expect(first).toContain(` ${count - named.length}${named.length ? " more" : ""} not named here: find . ! -readable`);
      expect(await box.finish()).toBe("went through");
    }, 60_000);

  it("says that nothing is saved when a repository's own folder is closed", async () => {
    const box = await seed();
    await run("git", ["init", "-q", "repo"], { cwd: box.workspace, env: gitEnv });
    await fs.chmod(path.join(box.workspace, "repo/.git"), 0);
    const first = await box.finish();
    expect(first).toContain(`"repo/.git" (owner uid ${uid}, rights 0000)`);
    expect(first).toContain("it goes through, but then none of the workspace's new files are saved");
    expect(await box.finish()).toBe("went through");
  }, 60_000);

  it("calls root by name", () => {
    expect(workspaceSaveCheckFeedback({ refusal: "remote_workspace_archive_fs_eacces", repository: null, operation: null, linkedWorktree: false,
      closed: { count: 1, entries: [{ path: "db/state", uid: 0, mode: 0o600 }] } })).toContain('"db/state" (owner root, rights 0600)');
  });
});
