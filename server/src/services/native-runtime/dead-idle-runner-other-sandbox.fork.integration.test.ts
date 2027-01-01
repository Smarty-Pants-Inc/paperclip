// Fork: a server ends and leaves a conversation warm in its sandbox. Its Runner dies there while it waits, but something else that the agent
// had started lives on. The next start can't tell whether that belongs to the Runner, so it doesn't start the Runner again to save its turn.
// It fell then as a plain interruption, and the message was answered in a new conversation. Nothing was lost: the last turn was saved, and the
// next start opens it in another sandbox, where no process of the old one is. Without that save the old way stays.
// Real queue, worker, PostgreSQL, object store, executor and Runner, and a second server in a process of its own. The sandbox provider and the
// model are stand-ins.
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, expect, vi } from "vitest";
import { environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const BEFORE = "Check February.", FIRST = "Check March.", WORDS = "Check April too.";
type Order = { command: string; args?: string[] };
type Call = (plugin: string, method: string, params: Order & { providerLeaseId?: string }, ...rest: unknown[]) => Promise<unknown>;

describeEmbeddedPostgres("a kept sandbox whose waiting Runner has died", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  // An agent's instructions are kept as files in folders that nobody may write. One written behind a case's end would stop the fixture's own
  // clean-up. These hooks run in the order in which they are named, so this one comes before the fixture.
  afterAll(() => { if (t) spawnSync("chmod", ["-R", "u+w", dirname(dirname(t.controller))]); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  afterEach(async () => { await t?.close(); });

  /** The server's own periodic work. */
  async function pass() {
    const later = new Date(Date.now() + 60_000);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.db.execute(sql`update environment_leases set metadata = jsonb_set(metadata, '{releaseDeferral,retryAt}', to_jsonb('2000-01-01T00:00:00.000Z'::text)) where metadata ? 'releaseDeferral'`);
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0 });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await t.heartbeat.promoteDueScheduledRetries(later);
    return t.drain();
  }

  /** One turn on a server that has ended since. Its Runner is dead, and a program of the agent's lives on in the sandbox. */
  async function deadRunner(codex = false) {
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "8000");
    t = await refusingSandboxTask(fixture, { codex });
    t.provider.reopenRecordedFolder = true;
    // Another kind of agent is saved when its session closes, not after each turn: then there is an older save, and the last turn is in none.
    if (codex) {
      await t.say(BEFORE);
      await expect.poll(async () => (await pass())[0]?.status, { timeout: 90_000 }).toBe("succeeded");
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      await pass();
    }
    const gone = await t.otherServer();
    await t.say(FIRST, {}, gone.wakeup);
    await expect.poll(async () => (await t.runs())[Number(codex)]?.status, { timeout: 90_000 }).toBe("succeeded");
    const first = (await t.runs())[Number(codex)];
    if (!codex) await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    const ended = new Promise(resolve => gone.child.once("exit", resolve));
    gone.child.kill("SIGKILL");
    await ended;
    // This server goes on with the other one's disk, as after a restart.
    const disk = join(dirname(t.controller), "server0");
    vi.stubEnv("PAPERCLIP_HOME", join(disk, "home"));
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(disk, "controller"));
    const [box, kept] = [...t.boxes][0]!;
    kept.halt();
    await expect.poll(() => kept.runners()).toBe(0);
    const manager = t.pluginWorkerManager as unknown as { call: Call }, original = manager.call;
    await original("", "environmentExecute", { providerLeaseId: box, command: "sh", args: ["-c", "mkdir -p /box/scratch; echo half > /box/scratch/export.csv; setsid tail -f /dev/null </dev/null >/dev/null 2>&1 &"] });
    const refused: string[] = [], beside: number[] = [];
    manager.call = async (plugin, method, params, ...rest) => {
      if (method === "environmentExecute" && params.args?.[2] === "paperclip-runner-launch") beside.push([...t.boxes.values()].reduce((sum, one) => sum + one.runners(), 0));
      const answer = await original(plugin, method, params, ...rest);
      if (method === "environmentExecute" && params.args?.[2] === "paperclip-runner-predecessor-reap")
        refused.push(String(JSON.parse((answer as { stdout: string }).stdout.trim().split("\n").at(-1)!).reason));
      return answer;
    };
    return { first: first!, box, refused, beside };
  }

  const show = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");

  boxIt.each(["nobody writes", "the person writes again", "the person presses Retry", "it was the task's own check", "the save came after the run's end"])("costs no conversation: %s", async then => {
    const { first, box, refused, beside } = await deadRunner(), check = then === "it was the task's own check";
    // The server takes a sandbox down whose saves are newer than all that its runs did. That says nothing of what lies beside them.
    if (then.startsWith("the save")) await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{nativeHarnessBackup,completedAt}',
      to_jsonb(${new Date().toISOString()}::text))` }).where(and(eq(environmentLeases.heartbeatRunId, first.id), sql`${environmentLeases.metadata} ? 'nativeHarnessBackup'`));
    if (check) {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null, monitorNextCheckAt: new Date(Date.now() - 1_000), monitorWakeRequestedAt: null }).where(eq(issues.id, t.issueId));
      expect(await t.heartbeat.tickIssueMonitors(new Date())).toMatchObject({ triggered: 1 });
    } else await t.say(WORDS);
    await expect.poll(async () => { await pass(); return (await t.runs())[1]?.status; }, { timeout: 90_000 }).toBe("failed");
    expect(refused, "the sandbox shows a program that nobody can tell from the Runner's").toEqual(["unattributed_orphan"]);
    const [, fallen] = await t.runs();
    if (then.includes("writes again")) await t.say("Check May as well.");
    if (then.includes("Retry")) {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
        observedRunId: fallen!.id, idempotencyKey: randomUUID() });
      if (retry.accepted) await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    }
    await expect.poll(async () => { await pass(); return (await t.turns()).length; }, { timeout: 120_000 }).toBeGreaterThan(1);
    await expect.poll(async () => (await pass()).every(run => !["queued", "running"].includes(run.status)), { timeout: 60_000 }).toBe(true);
    const last = (await t.runs()).at(-1)!, turns = await t.turns(), [opened] = await t.opens();
    expect.soft(last.status, await show()).toBe("succeeded");
    expect.soft(last.nativeSessionId, await show()).toBe(first.nativeSessionId);
    expect.soft((await t.opens()).filter(open => open.event === "start"), "no new conversation").toEqual([opened]);
    expect.soft(turns.map(turn => turn.before), "each turn knows every turn before it").toEqual(turns.map((_turn, n) => n));
    if (!check) expect.soft(await t.heard(WORDS), "answered once").toBe(1);
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, last.id));
    expect.soft(lease!.providerLeaseId, "in another sandbox").not.toBe(box);
    // What the agent had put beside the task's folder is in no save. The server's own clean-up leaves the old sandbox alone, also much later.
    for (let again = 0; again < 3; again++) await pass();
    await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 24 * 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, box));
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    const old = t.boxes.get(box);
    expect.soft(old, "the old sandbox is kept").toBeDefined();
    expect.soft(old && existsSync(old.outside("/box/scratch/export.csv")), "with what lies only there").toBe(true);
    expect(beside.every(count => count === 0), `no Runner starts beside another: ${beside}`).toBe(true);
  }, 400_000);

  // Without one of the two saves another sandbox can't go on. The person still gets an answer, soon, and it hides nothing: no older copy of the
  // conversation goes on as if that turn had not been.
  boxIt.each(["conversation is", "files are"])("answers the message also when the last turn's %s in no save", async missing => {
    const { first } = await deadRunner();
    if (missing.startsWith("conversation")) await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first.id));
    // The task's folder names a save that the store never confirmed.
    else {
      const [{ folder } = { folder: "" }] = await t.db.select({ folder: executionWorkspaces.id }).from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId));
      expect(await t.db.update(executionWorkspaceSnapshots).set({ status: "pending" }).where(and(eq(executionWorkspaceSnapshots.executionWorkspaceId, folder),
        eq(executionWorkspaceSnapshots.status, "committed"))).returning({ id: executionWorkspaceSnapshots.id })).toHaveLength(1);
    }
    await t.say(WORDS);
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 120_000 }).toBe(1);
    const anew = (await t.opens()).filter(open => open.event === "start").length === 2;
    expect((await t.turns()).at(-1)!.before, await show()).toBe(anew ? 0 : 1);
  }, 400_000);

  boxIt("takes no other sandbox for an agent whose last turn is only here: one start falls, and the message is answered", async () => {
    const { first, box } = await deadRunner(true), before = (await t.runs()).length;
    await t.say(WORDS);
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 120_000 }).toBe(1);
    const later = (await t.runs()).slice(before);
    expect(later.map(run => run.status), await show()).toEqual(["failed", "succeeded"]);
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, later[1]!.id));
    expect(lease!.providerLeaseId, "in the same sandbox").toBe(box);
    // Never as if the turn that is in no save had not been: it knows both turns, or it is an honest new conversation.
    expect([0, 2], await show()).toContain((await t.turns()).at(-1)!.before);
    expect(first.status).toBe("succeeded");
  }, 400_000);
});
