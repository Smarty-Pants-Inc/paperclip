// Fork: a finished answer and the only copy of its files are on a stopped sandbox.
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileRetainedWorkspaces, recoverRetainedWorkspace } from "../workspace-recovery.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { recordRequiredWorkspaceRestoreFailure } from "../legacy-execution-recovery.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";

const words = "Check April too.";
const exhausted = "native_workspace_sync_out_retry_exhausted";

describeEmbeddedPostgres("an answered turn whose files the provider won't send", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  const hold = async () => (await t.holds()).find(h => h.cause === exhausted)!;
  const recovery = async () => readSystemRecovery((await hold())?.evidence);
  const siblings = async () => (await t.holds()).filter(h => h.cause === "native_continuation_requires_reconciliation");
  const say = (body: string) => t.say(body, { conversationSessionGeneration: 0 });

  async function rescue() {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await t.drain();
  }
  async function failedSave(place: "chat" | "task" = "chat", answer?: string) {
    t.provider.reopenRecordedFolder = true;
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"lifecycleMode":"per_turn"}'::jsonb` }).where(eq(agents.id, t.agentId));
    if (place === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    await say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    if (answer) {
      await t.finalAnswer(answer);
      await t.db.update(issues).set({ conversationState: "active" }).where(eq(issues.id, t.issueId));
    }
    await t.writeMonthOnNextTurn();
    t.provider.refuse = tr => tr.direction === "out";
    await say("Check May.");
    const last = (await t.drain()).at(-1)!;
    for (let i = 0; i < 4 && !await hold(); i++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1000) })
        .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.drain();
    }
    const run = (await t.runs())[1]!;
    expect(run.errorCode).toBe(exhausted);
    await expect.poll(async () => (await recovery())?.state, { timeout: 60_000 }).toBe("scheduled");
    // A due save still waits for the conversation close without spending a try.
    // Age only this writer's clock, before any message or recovery pass.
    const past = new Date(Date.now() - WARM_CLOSE_HOLD_MS - 1_000);
    const marked = await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      '{warmCloseOwed,since}', to_jsonb(${past.toISOString()}::text))` }).where(and(eq(environmentLeases.heartbeatRunId, run.id),
      sql`${environmentLeases.metadata}#>>'{warmCloseOwed,leaseId}' = ${environmentLeases.id}::text`)).returning({ id: environmentLeases.id });
    if (marked.length) return run;
    // Before release writes the mark the same window runs from the run's end.
    const [aged] = await t.db.update(heartbeatRuns).set({ finishedAt: past }).where(eq(heartbeatRuns.id, run.id)).returning();
    return aged!;
  }
  // Advance only the recorded due time; each failure is a real refused copy.
  async function due() {
    await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', '0'::jsonb)` })
      .where(sql`${issueRecoveryActions.sourceIssueId} = ${t.issueId} and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'scheduled'`);
  }
  async function spend() {
    const owner = async () => readSystemRecovery((await siblings())[0]?.evidence) ?? await recovery();
    await expect.poll(async () => {
      if ((await owner())?.state !== "exhausted") {
        await due();
        await rescue();
      }
      return (await owner())?.state;
    }, { timeout: 90_000 }).toBe("exhausted");
    const spent = await owner();
    expect(spent).toMatchObject({ state: "exhausted", attempts: 6, failure: { code: "export_interrupted", retryClass: "retry_transient" } });
    return spent!;
  }
  async function retry(id: string) {
    const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner,
      actorSource: "session", observedRunId: id, idempotencyKey: randomUUID() });
    expect(receipt.accepted).toBe(true);
    await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
    return receipt.requestId!;
  }
  async function deliver() {
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{releaseDeferral,retryAt}', to_jsonb(now() - interval '1 second'))` })
      .where(sql`${environmentLeases.issueId} = ${t.issueId} and ${environmentLeases.metadata} ? 'releaseDeferral'`);
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) })
      .where(sql`${agentWakeupRequests.agentId} = ${t.agentId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`);
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
    await t.drain();
  }
  /** The periodic pass, as it runs this many minutes from now. */
  const pass = (minutes = 16.5) => settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
  const missingFilesNotices = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))
    .filter(c => c.authorType === "system" && c.body.startsWith("Paperclip could not recover the unsaved files"));
  const monthIn = async (last: Awaited<ReturnType<typeof t.runs>>[number]) => {
    const path = last.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
    return readFile(join(t.boxes.get(path.providerLeaseId)!.outside(path.remoteCwd), "month.txt"), "utf8");
  };
  async function heardOnce(run: Awaited<ReturnType<typeof failedSave>>, more?: string) {
    await rescue();
    await deliver();
    await deliver();
    expect(await t.heard(words)).toBe(1);
    const runs = await t.runs(), last = runs.at(-1)!;
    expect(runs[1]!.status).toBe("succeeded");
    expect(last).toMatchObject({ status: "succeeded", nativeSessionId: run.nativeSessionId });
    const turns = await t.turns();
    if (more) expect(await t.heard(more)).toBe(1);
    for (const [i, turn] of turns.slice(2).entries()) {
      expect(turn).toMatchObject({ thread: turns[1]!.thread, before: turns[1]!.before! + i + 1 });
      expect(turn.text!.includes(words) || (more && turn.text!.includes(more))).toBe(true);
    }
    expect(await monthIn(last)).toBe("March");
    expect(await missingFilesNotices()).toEqual([]);
  }

  // "old hold" comes back with the repair for a message that is written while files are recovered: only that one settles such a hold.
  boxIt.each(["old hold"] as string[])("delivers one message in the old conversation: %s", async how => {
    const run = await failedSave();
    const first = (await recovery())!;
    if (how === "during" || how === "Retry") await say(words);
    if (how !== "during") await spend();
    if (how === "old hold") {
      const [source] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
      await recordRequiredWorkspaceRestoreFailure(t.db, run, { workspaceRestoreFailure: "restore_failed" }, source!, { filesNotPutBack: true });
      expect((await siblings()).map(h => h.outcome)).toEqual(["blocked"]);
    }
    t.provider.refuse = () => false;
    if (how === "message") await say(words);
    if (how === "Retry") expect(await retry(run.id)).toBe((await recovery())!.generationId);
    if (how === "during") await due();
    if (how === "old hold") {
      await rescue();
      await deliver();
      // Once the files are back and the original answer is committed, the
      // old hold has nothing left to protect. Don't replay that turn.
      console.log("PROBE old hold", JSON.stringify((await siblings()).map(h => [h.status, h.outcome])));
      expect.soft((await siblings())[0]).toMatchObject({ status: "resolved", outcome: "restored",
        evidence: { workspaceRecovery: { runId: run.id, status: "recovered" } } });
      expect((await t.runs())[1]).toMatchObject({ id: run.id, status: "succeeded" });
      expect(await t.turns()).toHaveLength(2);
      await say(words);
    } else {
      expect(await siblings()).toHaveLength(0);
      if (how === "during") expect((await recovery())!.generationId).toBe(first.generationId);
      else expect((await recovery())!.generationId).not.toBe(first.generationId);
    }
    if (how === "old hold") { await rescue(); await deliver(); await deliver(); console.log("PROBE old hold, heard", await t.heard(words), JSON.stringify((await t.runs()).map(x => x.status))); }
    await heardOnce(run);
    expect((await t.holds()).filter(h => h.status === "active" || h.outcome === "blocked")).toEqual([]);
  }, 360_000);

  boxIt.each(["during", "after", "before", "long wait"])("goes on from the previous save and says so, message %s rescue", async when => {
    const run = await failedSave();
    const box = (run.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string }).providerLeaseId;
    t.provider.refuse = tr => tr.providerLeaseId === box && tr.direction === "out";
    const original = when === "during" || when === "before" ? await recovery() : await spend();
    // The provider asked for two hours: longer than a message may wait.
    if (when === "long wait") await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{systemRecovery,providerCooldownAt}', to_jsonb(${Date.now() + 2 * 60 * 60_000}::bigint))` }).where(eq(issueRecoveryActions.id, (await hold()).id));
    const comment = await say(words);
    // Written while the turn's own last tries still ran.
    if (when === "before") {
      const early = new Date(run.finishedAt!.getTime() - 5_000);
      await t.db.update(issueComments).set({ createdAt: early }).where(eq(issueComments.id, comment.id));
      await t.db.update(agentWakeupRequests).set({ requestedAt: early }).where(and(eq(agentWakeupRequests.agentId, t.agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")));
    }
    const renewed = (await recovery())!.generationId !== original!.generationId;
    expect(renewed).toBe(when === "after");
    if (when !== "long wait") await spend();
    await pass();
    await rescue();
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await deliver();
    expect(await t.heard(words)).toBe(1);
    expect((await t.runs()).at(-1)?.nativeSessionId).not.toBe(run.nativeSessionId);
    expect(await missingFilesNotices()).toHaveLength(1);
  }, 360_000);

  boxIt.each(["chat", "task"] as const)("nobody writes: a turn the server began is not begun anew, and Retry gets its files (%s)", async place => {
    const run = await failedSave(place);
    await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`(${heartbeatRuns.contextSnapshot} - 'explicitUserContinuation')
      || '{"wakeReason":"issue_continuation_needed"}'::jsonb` }).where(eq(heartbeatRuns.id, run.id));
    const spent = await spend();
    for (const minutes of [16.5, 20, 60, 20 * 60]) {
      await pass(minutes);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.drain();
    }
    expect(await t.runs()).toHaveLength(2);
    expect(await recovery()).toEqual(spent);
    expect((await t.holds()).filter(h => h.evidence.freshContinuation)).toEqual([]);
    t.provider.refuse = () => false;
    await retry(run.id);
    await rescue();
    await deliver();
    const runs = await t.runs();
    expect(runs).toHaveLength(2);
    expect(runs[1]).toMatchObject({ status: "succeeded", runnerProfileJson: { remoteWorkspace: { state: "saved" } } });
  }, 360_000);

  boxIt("a server disappeared after saving the chat files but before handing back the answer", async () => {
    const answer = "May is checked.";
    const run = await failedSave("chat", answer);
    t.provider.refuse = () => false;
    await due();
    // Stop at the durable receipt, without the queue's in-memory on-success step.
    await recoverRetainedWorkspace({ db: t.db, companyId: t.companyId, issueId: t.issueId, runId: run.id,
      actionId: (await hold()).id, environmentRuntime: environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }) });
    expect((await recovery())?.state).toBe("complete");
    const transfers = t.transfers.length;
    await rescue();
    await deliver();
    await rescue();
    expect((await t.runs())[1]?.status).toBe("succeeded");
    expect((await hold()).outcome).toBe("restored");
    expect(t.transfers).toHaveLength(transfers);
    expect(await t.turns()).toHaveLength(2);
    expect(await t.db.select({ body: issueComments.body }).from(issueComments).where(and(
      eq(issueComments.createdByRunId, run.id), eq(issueComments.authorAgentId, t.agentId)))).toEqual([{ body: answer }]);
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0])
      .toMatchObject({ status: "in_review", conversationState: "waiting" });
  }, 360_000);

  boxIt("an unsuccessful answer's files are asked for again by a message", async () => {
    const run = await failedSave();
    await t.db.update(nativeRunResults).set({ resultJson: sql`jsonb_set(${nativeRunResults.resultJson}, '{terminal,runTerminalState}', '"failed"'::jsonb)` })
      .where(eq(nativeRunResults.runId, run.id));
    await spend();
    t.provider.refuse = () => false;
    await say(words);
    await rescue();
    await deliver();
    await deliver();
    expect(await t.heard(words)).toBe(1);
    expect(await monthIn((await t.runs()).at(-1)!)).toBe("March");
    expect(await missingFilesNotices()).toEqual([]);
  }, 360_000);

  boxIt("the pass running beside her message does not set its files aside", async () => {
    const run = await failedSave();
    const spent = await spend();
    t.provider.refuse = () => false;
    let writing = true;
    const passes = (async () => { while (writing) await pass(); })();
    try { await say(words); } finally { writing = false; await passes; }
    await pass();
    expect((await recovery())!.generationId).not.toBe(spent.generationId);
    await heardOnce(run);
  }, 360_000);

  boxIt.each([
    ["original sandbox", "this server"],
    ["next save too", "this server"],
    ["next save too", "another server"],
  ] as const)("a second message does not make the first wait through another rescue: %s, %s", async (refusal, sender) => {
    const run = await failedSave();
    const mayBox = (run.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string }).providerLeaseId;
    const other = sender === "another server" ? await t.otherServer() : null;
    await say(words);
    const spent = await spend();
    const more = "Check July too.";
    const july = await t.say(more, { conversationSessionGeneration: 0 }, other?.wakeup);
    expect((await recovery())!.generationId).toBe(spent.generationId);
    // A second failed workspace export must keep July behind April. Don't
    // also break the separate conversation backup on April's new sandbox.
    const refuseMay: typeof t.provider.refuse = tr => tr.providerLeaseId === mayBox && tr.direction === "out";
    t.provider.refuse = tr => refuseMay(tr) ||
      (refusal === "next save too" && tr.direction === "out" && tr.to.endsWith("/workspace.pcws"));
    await pass();
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await deliver();
    await deliver();
    expect(await t.heard(words)).toBe(1);
    if (refusal === "next save too") {
      expect(await t.heard(more)).toBe(0);
      const [waiting] = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${july.id}`));
      expect(waiting).toMatchObject({ status: "deferred_issue_execution", runId: null });
      // Let only April's scheduled save retry come due. No new message or Retry.
      const april = (await t.runs()).at(-1)!;
      t.provider.refuse = refuseMay;
      const dueSave = await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(and(eq(nativeRunFinalizations.runId, april.id), eq(nativeRunFinalizations.phase, "retryable_failure")))
        .returning({ id: nativeRunFinalizations.runId });
      expect(dueSave).toHaveLength(1);
      await deliver();
      await deliver();
    }
    expect((await t.turns()).slice(2).map(turn => [words, more].filter(text => turn.text!.includes(text))))
      .toEqual([[words], [more]]);
    expect(await t.answerCount()).toBe(4);
    expect((await t.runs()).slice(2).map(r => r.status)).toEqual(["succeeded", "succeeded"]);
    expect(await missingFilesNotices()).toHaveLength(1);
  }, 360_000);

  boxIt("two servers see one message, keep the provider's cooldown and never restart its rescue", async () => {
    const run = await failedSave();
    const spent = await spend();
    const other = await t.otherServer();
    const until = Date.now() + 600_000;
    await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{systemRecovery,providerCooldownAt}', to_jsonb(${until}::bigint))` }).where(eq(issueRecoveryActions.id, (await hold()).id));
    await t.say(words, { conversationSessionGeneration: 0 }, async (...wake) => {
      await Promise.all([t.heartbeat.wakeup(...wake), other.wakeup(...wake)]);
    });
    const next = (await recovery())!;
    expect(next.generationId).not.toBe(spent.generationId);
    expect(next).toMatchObject({ attempts: 0, state: "scheduled", nextAttemptAt: until, providerCooldownAt: until });
    await rescue();
    expect(await recovery()).toEqual(next);
    // The held-work pass listed the old generation before the other server took the issue lock.
    const stale = await ensureFreshContinuation(t.db, { companyId: t.companyId, runId: run.id, trigger: "held_recovery",
      now: new Date(spent.firstFailureAt! + 16 * 60_000) });
    expect(stale.kind).toBe("exact_recovery_pending");
    await due();
    let copying = false;
    let release!: () => void;
    const held = new Promise<void>(resolve => { release = resolve; });
    t.provider.refuse = async tr => {
      if (tr.direction === "out") { copying = true; await held; }
      return false;
    };
    const worker = rescue();
    const more = "Check July too.";
    try {
      await expect.poll(() => copying, { timeout: 30_000 }).toBe(true);
      const saving = (await recovery())!;
      expect(saving).toMatchObject({ state: "running", generationId: next.generationId, attempts: 1 });
      await t.say(more, { conversationSessionGeneration: 0 }, other.wakeup);
      await retry(run.id);
      expect((await recovery())!.attemptId).toBe(saving.attemptId);
      expect(await siblings()).toHaveLength(0);
    } finally {
      release();
      await worker;
    }
    await heardOnce(run, more);
    expect(await recovery()).toMatchObject({ state: "complete", generationId: next.generationId, attempts: 1 });
  }, 360_000);

  boxIt("a Retry of an unsuccessful answer cannot start fresh while the worker is saving it", async () => {
    const run = await failedSave();
    await t.db.update(nativeRunResults).set({ resultJson: sql`jsonb_set(${nativeRunResults.resultJson}, '{terminal,runTerminalState}', '"failed"'::jsonb)` })
      .where(eq(nativeRunResults.runId, run.id));
    const before = await recovery();
    const id = await retry(run.id);
    const [wake] = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id));
    expect(wake!.status).toBe("deferred_issue_execution");
    expect(await siblings()).toHaveLength(0);
    expect((await recovery())!.generationId).toBe(before!.generationId);
    expect(await t.runs()).toHaveLength(2);
    expect((await hold()).status).toBe("active");
  }, 360_000);
});
