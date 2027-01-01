// Fork: a start failed before its first turn, the save of its files was given up, and the server put a copy of the folder on the task.
// Reading the folder does not change it: the next run goes on in it. Real queue, file worker, PostgreSQL, executor and Runner. Only
// the sandbox provider and the model are stand-ins.
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRuns, issueComments, issues, issueThreadInteractions, nativeHarnessBackups, workspaceOperations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { questionResponseDeliveryService } from "../question-response-delivery.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

type Call = (plugin: string, method: string, params: object, ...rest: unknown[]) => Promise<unknown>;
type Run = typeof heartbeatRuns.$inferSelect;
const APRIL = "Check April too.", MAY = "And then May, please.";

describeEmbeddedPostgres("a task's folder after the server made a copy of it", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  const outside = (run: Run) => { const { providerLeaseId, remoteCwd } = folder(run); return t.boxes.get(providerLeaseId)!.outside(remoteCwd); };
  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId}`).join("\n");
  const holds = async () => (await t.holds()).map(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state);
  /** The server makes its copy when it looks at the files before it knows that the interruption still answers for them, a matter of
   * tenths of a second. When it knew first, the test records the copy the way the server does. */
  async function copied(saved: Run) {
    if (await copies() === 0) await t.db.insert(workspaceOperations).values({ companyId: t.companyId, issueId: t.issueId, heartbeatRunId: (await t.runs())[2]!.id,
      executionWorkspaceId: folder(saved).workspaceId, phase: "workspace_recovery_quarantine", status: "succeeded", finishedAt: new Date(),
      metadata: { verified: false, applied: false } });
  }
  const copies = async () => (await t.db.select().from(workspaceOperations).where(and(eq(workspaceOperations.issueId, t.issueId),
    eq(workspaceOperations.phase, "workspace_recovery_quarantine"), eq(workspaceOperations.status, "succeeded")))).length;

  async function writes(body: string, context: Record<string, unknown> = {}) {
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented", ...context } });
  }

  /** Two finished turns, a file in the folder, a start that fails before its turn, and a provider that once opens the box elsewhere. */
  async function saveGivenUp() {
    await writes("Check March.");
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    await writeFile(join(outside(first), "month.txt"), "march 41");
    await writes("Check it again.");
    const saved = (await t.drain())[1]!;
    expect(saved.status, saved.error ?? "second turn").toBe("succeeded");
    await expect.poll(async () => t.db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(eq(nativeHarnessBackups.status, "current")),
      { timeout: 30_000 }).toContainEqual({ runId: saved.id });
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: saved.id, createdByAgentId: t.agentId, continuationPolicy: "wake_assignee", payload: { version: 1,
        questions: [{ id: "ledger", prompt: "Which ledger?", selectionMode: "single", required: true, options: [{ id: "plum", label: "Plum ledger" }] }] } }).returning();
    let refused = false;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
    await writes(APRIL, { refreshTools: true });
    await t.drain();
    expect((await t.runs())[2], await seen()).toMatchObject({ status: "failed" });
    await t.db.update(issueThreadInteractions).set({ status: "answered", resolvedByUserId: t.owner, resolvedAt: new Date(),
      result: { version: 1, answers: [{ questionId: "ledger", optionIds: ["plum"] }] } }).where(eq(issueThreadInteractions.id, card!.id));
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let elsewhere = false;
    manager.call = async (plugin, method, params, ...rest) => {
      const answer = await call(plugin, method, params, ...rest) as { metadata?: object };
      if (method !== "environmentResumeLease" || elsewhere || !(await holds()).includes("running")) return answer;
      elsewhere = true;
      return { ...answer, metadata: { ...answer.metadata, remoteCwd: "/box" } };
    };
    return saved;
  }

  /** The server's periodic work, a minute of stored time each pass, until the words were heard and nothing runs. The last run. */
  async function untilHeard(words: string, eachMinute: () => Promise<void> = async () => undefined) {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let minute = 0; minute < 25; minute++) {
      resetBacklogContinuationPacingForTests(t.db);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await eachMinute();
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat }).sweepPending();
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      const runs = await t.drain();
      if (await t.heard(words) > 0 && runs.every(run => ["succeeded", "failed", "cancelled"].includes(run.status))) return runs.at(-1)!;
      await advanceStoredTimeBesideWork(t.db, 60_000);
    }
    throw new Error(`Not heard\n${await seen()}`);
  }

  async function expectTaskFolder(last: Run, saved: Run) {
    expect(await copies(), "one copy was made").toBe(1);
    expect.soft(last.status, await seen()).toBe("succeeded");
    expect.soft(folder(last).workspaceId).toBe(folder(saved).workspaceId);
    expect.soft(await readFile(join(outside(last), "month.txt"), "utf8").catch(() => "missing"), "the file of the first turn").toBe("march 41");
    expect(await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId),
      sql`${issueComments.metadata}->>'kind' = 'unrecovered_files_notice'`)), "nothing was left behind").toEqual([]);
  }

  boxIt("takes the person's next message, in the same conversation", async () => {
    const saved = await saveGivenUp();
    let wrote = false;
    const last = await untilHeard(MAY, async () => { if (!wrote && (await holds()).includes("exhausted")) { wrote = true; await copied(saved); await writes(MAY); } });
    await expectTaskFolder(last, saved);
    expect.soft(last.nativeSessionId, await seen()).toBe(saved.nativeSessionId);
    expect.soft((await t.turns()).find(turn => turn.text!.includes(MAY))!.before, "it knows the two turns").toBe(2);
    expect(await t.heard(MAY)).toBe(1);
  }, 240_000);

  /** A stopped sandbox answers no command until it is opened again. That refusal comes at once, and so the look at the files is quick. */
  function refusesWhileStopped() {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call, asleep = new Set<string>();
    manager.call = async (plugin, method, params, ...rest) => {
      const { providerLeaseId, lease } = params as { providerLeaseId?: string; lease?: { providerLeaseId?: string } }, id = providerLeaseId ?? lease?.providerLeaseId;
      if (id && asleep.has(id) && ["environmentExecute", "environmentSyncIn", "environmentSyncOut", "environmentRunnerIngressEndpoint"].includes(method))
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "The box is stopped" });
      const answer = await call(plugin, method, params, ...rest) as { state?: string } | undefined;
      if (id && method === "environmentResumeLease") asleep.delete(id);
      if (id && answer?.state === "stopped") asleep.add(id);
      return answer;
    };
  }

  /** The server closes the interruption's hold in favour of the files' hold, and looks at what follows in a later pass. Here it does the first in the
   * moment in which the files are given up, as it happens by itself when the sandbox refuses at once. */
  async function handsOver(fell: Run) {
    await t.db.execute(sql.raw(`create function hands_over() returns trigger language plpgsql as $$ begin
      if new.evidence#>>'{systemRecovery,state}' = 'exhausted' and old.evidence#>>'{systemRecovery,state}' <> 'exhausted' then
        update issue_recovery_actions set status = 'cancelled', outcome = 'cancelled', resolved_at = now(), updated_at = now(), wake_policy = null, monitor_policy = null,
          evidence = evidence || jsonb_build_object('supersedingRecoveryActionId', new.id) where id <> new.id and source_issue_id = new.source_issue_id
            and evidence->>'runId' = '${fell.id}' and cause = 'native_session_interrupted' and status in ('active', 'escalated'); end if; return null; end $$`));
    await t.db.execute(sql.raw("create trigger hands_over after update on issue_recovery_actions for each row execute function hands_over()"));
  }

  boxIt("isn't given up while the interruption has only just handed over to it", async () => {
    refusesWhileStopped();
    const saved = await saveGivenUp(), fell = (await t.runs())[2]!;
    await handsOver(fell);
    try {
      let wrote = false;
      const last = await untilHeard(MAY, async () => { if (!wrote && (await holds()).includes("exhausted")) { wrote = true; await writes(MAY); } });
      expect((await t.holds()).filter(hold => hold.evidence.supersedingRecoveryActionId).length, "it handed over").toBe(1);
      expect.soft(last.nativeSessionId, await seen()).toBe(saved.nativeSessionId);
      expect.soft((await t.turns()).find(turn => turn.text!.includes(MAY))!.before, "it knows the two turns").toBe(2);
      expect(await t.heard(MAY)).toBe(1);
    } finally { await t.db.execute(sql.raw("drop function hands_over() cascade")); }
  }, 240_000);

  boxIt("is given up when nothing follows that hand-over, as after a server that ended there", async () => {
    refusesWhileStopped();
    await saveGivenUp();
    await handsOver((await t.runs())[2]!);
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    const givenUp = async () => (await t.holds()).some(hold => hold.evidence.retainedSourceFallback);
    // Only the pass that looks at files works on, as if the other one had ended with its server.
    const looks = async (minutes: number) => { for (let n = 0; n < minutes; n++) {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await advanceStoredTimeBesideWork(t.db, 60_000);
    } };
    try {
      await untilHeard("nobody says this", async () => { if ((await holds()).includes("exhausted")) throw new Error("handed over"); }).catch(error => expect(String(error)).toContain("handed over"));
      expect((await t.holds()).filter(hold => hold.evidence.supersedingRecoveryActionId).length, "it handed over").toBe(1);
      await looks(8);
      expect(await givenUp(), "the interruption can still answer").toBe(false);
      await looks(12);
      expect(await givenUp(), "nobody waits for it for good").toBe(true);
    } finally { await t.db.execute(sql.raw("drop function hands_over() cascade")); }
  }, 240_000);

  // The server can't let the folder go by itself then. The message gives up what is not saved there, and goes on from the last save.
  boxIt("takes the person's next message also when a save of it was recorded after the copy", async () => {
    const saved = await saveGivenUp();
    let wrote = false;
    const last = await untilHeard(MAY, async () => {
      if (wrote || !(await holds()).includes("exhausted")) return;
      wrote = true;
      await copied(saved);
      await t.db.insert(workspaceOperations).values({ companyId: t.companyId, issueId: t.issueId, heartbeatRunId: (await t.runs())[2]!.id,
        executionWorkspaceId: folder(saved).workspaceId, phase: "remote_workspace_snapshot", status: "succeeded", finishedAt: new Date() });
      await writes(MAY);
    });
    await expectTaskFolder(last, saved);
    expect.soft(last.nativeSessionId, await seen()).toBe(saved.nativeSessionId);
    expect.soft((await t.turns()).find(turn => turn.text!.includes(MAY))!.before, "it knows the two turns").toBe(2);
    expect(await t.heard(MAY)).toBe(1);
  }, 240_000);

  boxIt("takes the message of the failed start when nobody writes", async () => {
    const saved = await saveGivenUp();
    const last = await untilHeard(APRIL, async () => { if ((await holds()).includes("exhausted")) await copied(saved); });
    await expectTaskFolder(last, saved);
    expect(await t.heard(APRIL)).toBe(1);
  }, 240_000);
});
