// The first turn saves a file. The second changes it and loses the download halfway through the turn.
// Real Runner, queue, database and file worker; the provider refuses transfers from the original sandbox only.
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agentWakeupRequests, environmentLeases, issueComments, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { reconcileNativeFinalizations } from "./native-runtime/native-finalization-reconciler.js";
import { hasConfirmedSandboxStopAndRetain } from "./sandbox-stop-and-retain.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { WARM_CLOSE_HOLD_MS } from "./warm-close-owed.js";
import { reconcileRetainedWorkspaces } from "./workspace-recovery.js";

const question = "Check April too.", answer = "April is checked.";

describeEmbeddedPostgres("a warm conversation that cannot give back its files", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let stopWorker = async () => {};
  afterEach(async () => {
    try { await stopWorker(); } finally { stopWorker = async () => {}; await t?.close(); }
  });

  const fixture = nativeRestartFixture(), boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  objectStorage(fixture);

  async function waiting(chat: boolean, cut: boolean) {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    const say = (words: string) => t.say(words, chat ? { conversationSessionGeneration: 0 } : {});
    await t.writeMonthOnNextTurn();
    await say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const saved = first!.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; snapshotId: string };
    expect(saved.snapshotId).toBeTruthy();
    if (chat) await t.db.update(issues).set({ conversationState: "active" }).where(eq(issues.id, t.issueId));
    if (cut) await t.cutNextTurn("cancelled");
    else await t.finalAnswer(answer);
    await t.waitForInput();
    await t.writeMonthOnNextTurn();
    await say(question);
    const running = t.drain();
    try {
      await expect.poll(() => t.heard(question), { timeout: 60_000 }).toBe(1);
      t.provider.refuse = tr => tr.providerLeaseId === saved.providerLeaseId && tr.direction === "out";
    } finally { await t.releaseAnswer(); await running; }
    const [, second] = await t.runs(), id = second!.id;
    const state = async () => readSystemRecovery((await t.holds()).find(h => h.evidence.runId === id &&
      h.cause === "native_workspace_sync_out_retry_exhausted")?.evidence);
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, id)))[0]!;
    // The file worker sees the terminal write before environment settlement gets to the lease.
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let i = 0; i < 5 && (await t.runs())[1]!.status === "running"; i++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(and(eq(nativeRunFinalizations.runId, id), eq(nativeRunFinalizations.phase, "retryable_failure")));
      await reconcileNativeFinalizations(t.db, [id], { environmentRuntime: runtime, pluginWorkerManager: t.pluginWorkerManager });
    }
    const save = async () => {
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
    };
    await save();
    expect(await state()).toMatchObject({ state: "scheduled", attempts: 0, nextAttemptAt: expect.any(Number) });
    expect((await lease()).status).toBe("active");
    expect((await t.runs())[1]).toMatchObject({ status: "failed", nativeSessionId: first!.nativeSessionId });
    const [result] = await t.db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, id));
    expect(result).toMatchObject({ schemaStatus: "accepted", resultJson: { terminal: { runTerminalState: cut ? "cancelled" : "succeeded" } } });
    // This worker looks once before the stop. No more messages, Retry or server restart.
    const errors: unknown[] = [];
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { errors.push(error); } });
    const preservation = t.heartbeat.registerCancelledWorkspacePreservationWork(work, () => true);
    stopWorker = async () => { await preservation.stop(); await work.stop(); expect(errors).toEqual([]); };
    await preservation.ready;
    await settleUnrecoverableExecutions(t.db);
    await advanceStoredTimeBesideWork(t.db, WARM_CLOSE_HOLD_MS);
    return { id, saved, lease, save, state };
  }

  const replies = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId),
    eq(issueComments.authorAgentId, t.agentId), eq(issueComments.body, answer)))).map(row => row.createdByRunId);
  async function deliver() {
    await settleUnrecoverableExecutions(t.db);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }

  boxIt.each(["chat", "task"])("answers the cut turn once from the last save after every download was refused (%s)", async place => {
    const f = await waiting(place === "chat", true);
    await t.finalAnswer(answer);
    for (let attempt = 1; attempt <= 6; attempt++) {
      const before = t.transfers.length;
      await f.save();
      expect(t.transfers.slice(before).some(tr => tr.refused && tr.direction === "out")).toBe(true);
      expect(hasConfirmedSandboxStopAndRetain(await f.lease())).toBe(true);
      const saved = await f.state();
      expect(saved).toMatchObject({ attempts: attempt, state: attempt === 6 ? "exhausted" : "scheduled",
        failure: { code: "export_interrupted", retryClass: "retry_transient" } });
      if (attempt === 6) break;
      expect((await f.lease()).metadata?.replaceBeforeReuse).toBeUndefined();
      expect(await deliver()).toHaveLength(2);
      expect((await t.holds()).some(h => h.evidence.freshContinuation)).toBe(false);
      await advanceStoredTimeBesideWork(t.db, Math.max(1, saved!.nextAttemptAt! - Date.now() + 1));
    }
    await settleUnrecoverableExecutions(t.db);
    expect(await t.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")))).toEqual([]);
    await expect.poll(async () => (await t.holds()).filter(h => h.evidence.freshContinuation), { timeout: 10_000 })
      .toMatchObject([{ evidence: { continuationDelivery: "pending", freshContinuation: {
        sourceRunId: f.id, workspace: { snapshotId: f.saved.snapshotId } } } }]);
    expect((await f.lease()).providerLeaseId).toBe(f.saved.providerLeaseId);
    const oldBox = t.boxes.get(f.saved.providerLeaseId)!;
    expect(oldBox.runners(), "the cut turn's Runner is already gone").toBe(0);
    const resumes: string[] = [];
    t.provider.before = (method, id) => { if (method === "environmentResumeLease" && id) resumes.push(id); };
    await deliver();
    const runs = await deliver();
    expect.soft(resumes, "the new start must not wake the stopped box").not.toContain(f.saved.providerLeaseId);
    expect(runs.map(r => r.status), runs[2]?.error ?? "first start after the cut").toEqual(["succeeded", "failed", "succeeded"]);
    const next = runs[2]!, folder = next.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
    expect(next.nativeSessionId).not.toBe(runs[1]!.nativeSessionId);
    expect(folder.providerLeaseId).not.toBe(f.saved.providerLeaseId);
    expect(t.boxes.get(f.saved.providerLeaseId)).toBe(oldBox);
    expect(hasConfirmedSandboxStopAndRetain(await f.lease())).toBe(true);
    expect(await readFile(join(t.boxes.get(folder.providerLeaseId)!.outside(folder.remoteCwd), "month.txt"), "utf8")).toBe("March");
    expect((await t.turns()).slice(2).map(turn => turn.text)).toEqual([expect.stringContaining(question)]);
    expect(await replies()).toEqual([next.id]);
  }, 360_000);

  boxIt("finishes the saved answer on the original thread when the download succeeds after the hold", async () => {
    const f = await waiting(true, false);
    t.provider.refuse = () => false;
    await f.save();
    expect(await f.state()).toMatchObject({ state: "complete", attempts: 1 });
    expect((await f.lease()).metadata?.replaceBeforeReuse).toBeUndefined();
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await deliver();
    const runs = await deliver();
    expect(runs.map(r => r.status)).toEqual(["succeeded", "succeeded"]);
    expect(runs[1]!.nativeSessionId).toBe(runs[0]!.nativeSessionId);
    expect(runs[1]!.runnerProfileJson!.remoteWorkspace).toMatchObject({ state: "saved" });
    expect(await replies()).toEqual([f.id]);
    const turns = await t.turns();
    expect(turns.map(turn => turn.thread)).toEqual([turns[0]!.thread, turns[0]!.thread]);
    expect(await t.heard(question)).toBe(1);
    expect((await t.holds()).some(h => h.evidence.freshContinuation)).toBe(false);
  }, 360_000);
});
