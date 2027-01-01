import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, asc, eq, sql } from "drizzle-orm";
import { agents, companies, createDb, executionWorkspaces, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { finishWorkspaceSaveCheck, WORKSPACE_SAVE_CHECK_EVENT_TYPE } from "./native-workspace-save-check.js";

const run = promisify(execFile);
const gitEnv = { ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null" };
const git = (cwd: string, ...args: string[]) => run("git", args, { cwd, env: gitEnv });
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

/**
 * Ours: the finish's workspace save check on a finish that reports the task blocked. A filtered fetch from a folder leaves
 * a partial-clone remote with no url; the save after the turn refuses it and holds the task. The agent must hear that
 * once, with the repair, while it can still repair it, and its blocked report must still go through after the repair or
 * after that one hand-back. Every finish records the check's outcome, a skip included.
 * The real check script runs on a real Git repository in a temporary workspace; the sandbox's command runner is a local
 * process runner, and the run events are real rows in an embedded Postgres.
 */
describeEmbeddedPostgres("the finish's workspace save check on a blocked report", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  const made: string[] = [];
  const companyId = randomUUID(), agentId = randomUUID();
  // A full URL as the name is a portable remote and is saved. A folder as the name is not, and is refused.
  const source = "/srv/source.git", url = "https://example.invalid/source.git";

  const runner: Pick<CommandManagedRuntimeRunner, "execute"> = {
    async execute(input) {
      const startedAt = new Date().toISOString();
      try {
        const { stdout, stderr } = await run(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs,
          env: { ...gitEnv, ...input.env }, maxBuffer: 8 * 1024 * 1024 });
        return { exitCode: 0, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt };
      } catch (error) {
        const failed = error as { code?: number; signal?: string | null; killed?: boolean; stdout?: string; stderr?: string };
        return { exitCode: typeof failed.code === "number" ? failed.code : 1, signal: failed.signal ?? null, timedOut: failed.killed === true,
          stdout: failed.stdout ?? "", stderr: failed.stderr ?? "", pid: null, startedAt };
      }
    },
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-blocked-save-check-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
    await db.insert(companies).values({ id: companyId, name: "Blocked save check", issuePrefix: "BSC" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Blocked save check agent", adapterType: "paperclip_runner", status: "running" });
  }, 120_000);

  afterAll(async () => {
    for (const dir of made.splice(0)) await fs.rm(dir, { recursive: true, force: true });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** A box whose workspace root is a repository that a filtered fetch from a folder left with a promisor named after it. */
  async function seed() {
    const workspace = await fs.mkdtemp(path.join(os.tmpdir(), "blocked-save-check-"));
    made.push(workspace);
    await git(workspace, "init", "-q");
    await git(workspace, "config", `remote.${source}.promisor`, "true");
    await git(workspace, "config", `remote.${source}.partialclonefilter`, "blob:none");
    const runId = randomUUID(), workspaceId = randomUUID(), leaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", startedAt: new Date() });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, mode: "isolated_workspace", strategyType: "remote_sandbox",
      name: "Blocked save check box", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null, source: { kind: "empty" },
        location: { environmentId: randomUUID(), leaseId, providerLeaseId: "blocked-save-check-lease", remoteCwd: workspace },
        writerRunId: runId, dirty: true } } });
    const finish = (input: { blocked: boolean; remoteTarget?: { leaseId: string } | null; via?: typeof db }) => finishWorkspaceSaveCheck({
      db: (input.via ?? db) as never, binding: { companyId, agentId, executionWorkspaceId: workspaceId }, runId, pluginTask: null,
      remoteTarget: input.remoteTarget === undefined ? { leaseId } : input.remoteTarget, runner,
      result: { reportedWorkDisposition: input.blocked ? "blocked" : null } })
      .then(() => "went through", (error: Error) => `handed back: ${error.message}`);
    const outcomes = async () => (await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, WORKSPACE_SAVE_CHECK_EVENT_TYPE)))
      .orderBy(asc(heartbeatRunEvents.seq))).map(row => {
        const payload = row.payload as { outcome?: string; reason?: string | null };
        return `${payload.outcome}${payload.reason ? `:${payload.reason}` : ""}`;
      });
    return { workspace, runId, finish, outcomes };
  }

  const repair = /a filtered fetch by URL recorded a partial-clone remote with no url setting/;

  it("RED: hands the refusal back once with the repair, then lets the blocked report go through", async () => {
    const box = await seed();
    const first = await box.finish({ blocked: true });
    const second = await box.finish({ blocked: true });
    expect({ first: repair.test(first) && first.startsWith("handed back"), second, outcomes: await box.outcomes() }, first).toEqual({
      first: true, second: "went through",
      outcomes: ["refused:unsupported_git_setting:promisor_remote_without_url", "refused:unsupported_git_setting:promisor_remote_without_url"] });
  }, 60_000);

  it("RED: a blocked report goes through once the agent names the remote", async () => {
    const box = await seed();
    const first = await box.finish({ blocked: true });
    await git(box.workspace, "config", `remote.${source}.url`, url);
    const second = await box.finish({ blocked: true });
    expect({ first: repair.test(first), second, outcomes: await box.outcomes() }, first).toEqual({
      first: true, second: "went through", outcomes: ["refused:unsupported_git_setting:promisor_remote_without_url", "passed"] });
  }, 60_000);

  // The hand-back's mark is the run's own record. When the database cannot answer whether the refusal was already
  // handed back, that is unknown: the blocked report must go through (the save after the turn still holds the task),
  // never fail the finish report, and its record says the mark was unreadable.
  it("RED: a blocked report goes through when its hand-back mark cannot be read, and records that", async () => {
    const box = await seed();
    // The finish's own connections wait at most 1 s for a lock.
    const address = new URL(temporary!.connectionString);
    address.searchParams.set("lock_timeout", "1000");
    const via = createDb(address.toString(), { maxConnections: 2 });
    let result: string | undefined;
    try {
      let finishing: Promise<unknown> = Promise.resolve();
      // Another session holds the run events table, so the mark's read fails with a real lock time-out. The table is
      // held until the finish settles or starts writing its record (its read has failed by then), then released.
      await db.transaction(async tx => {
        await tx.execute(sql`lock table ${heartbeatRunEvents} in access exclusive mode`);
        finishing = box.finish({ blocked: true, via }).then(settled => { result = settled; });
        await vi.waitFor(async () => {
          if (result !== undefined) return;
          const writing = await db.execute(sql`select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and relation = 'heartbeat_run_events'::regclass
            and mode = 'RowExclusiveLock' and not granted`);
          if (!writing.length) throw new Error("the finish has not settled or started its record");
        }, { timeout: 30_000, interval: 10 });
      });
      await finishing;
      const records = (await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, box.runId), eq(heartbeatRunEvents.eventType, WORKSPACE_SAVE_CHECK_EVENT_TYPE))))
        .map(row => row.payload as Record<string, unknown>);
      expect({ result, records: records.map(({ outcome, reason, disposition, handedBack, handedBackReason }) =>
        ({ outcome, reason, disposition, handedBack, handedBackReason })) }).toEqual({ result: "went through",
        records: [{ outcome: "refused", reason: "unsupported_git_setting:promisor_remote_without_url", disposition: "blocked",
          handedBack: false, handedBackReason: "check_unreadable" }] });
    } finally {
      await via.$client.end({ timeout: 1 });
    }
  }, 60_000);

  it("a finish that is not blocked still hands the refusal back every time", async () => {
    const box = await seed();
    const first = await box.finish({ blocked: false });
    const second = await box.finish({ blocked: false });
    expect({ first: repair.test(first), second: repair.test(second) }, `${first}\n${second}`).toEqual({ first: true, second: true });
  }, 60_000);

  it("RED: a finish the check cannot reach records its skip", async () => {
    const box = await seed();
    const result = await box.finish({ blocked: false, remoteTarget: null });
    const outcomes = await box.outcomes();
    expect({ result, skipped: outcomes.length === 1 && outcomes[0]!.startsWith("skipped") }, JSON.stringify(outcomes))
      .toEqual({ result: "went through", skipped: true });
  }, 60_000);
});
