// Fork: a finished answer and the only copy of its files are on a stopped sandbox.
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, environmentLeases, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { readSystemRecovery } from "../system-recovery-state.js";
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
  async function failedSave() {
    t.provider.reopenRecordedFolder = true;
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"lifecycleMode":"per_turn"}'::jsonb` }).where(eq(agents.id, t.agentId));
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    await say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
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
    return run;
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
    const path = last.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
    expect(await readFile(join(t.boxes.get(path.providerLeaseId)!.outside(path.remoteCwd), "month.txt"), "utf8")).toBe("March");
  }

  boxIt.each(["message", "Retry", "during", "old hold"])("delivers one message in the old conversation: %s", async how => {
    const run = await failedSave();
    const first = (await recovery())!;
    if (how === "during" || how === "Retry") await say(words);
    if (how !== "during") await spend();
    if (how === "old hold") {
      const [source] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
      await recordRequiredWorkspaceRestoreFailure(t.db, run, { workspaceRestoreFailure: "restore_failed" }, source!, { filesNotPutBack: true });
      expect(await siblings()).toHaveLength(1);
    }
    t.provider.refuse = () => false;
    if (how === "message") await say(words);
    if (how === "Retry") expect(await retry(run.id)).toBe((await recovery())!.generationId);
    if (how === "during") await due();
    if (how === "old hold") {
      await rescue();
      await deliver();
      expect((await siblings())[0]?.outcome).toBe("blocked");
      await say(words);
    } else {
      expect(await siblings()).toHaveLength(0);
      if (how === "during") expect((await recovery())!.generationId).toBe(first.generationId);
      else await expect.poll(async () => (await recovery())!.generationId, { timeout: 10_000 }).not.toBe(first.generationId);
    }
    await heardOnce(run);
    expect((await t.holds()).filter(h => h.status === "active" || h.outcome === "blocked")).toEqual([]);
  }, 360_000);

  boxIt.each(["during", "after"])("goes on from the previous save when every copy is refused, message %s rescue", async when => {
    const run = await failedSave();
    const box = (run.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string }).providerLeaseId;
    t.provider.refuse = tr => tr.providerLeaseId === box && tr.direction === "out";
    const original = when === "after" ? await spend() : await recovery();
    await say(words);
    if (when === "after") await expect.poll(async () => (await recovery())!.generationId, { timeout: 15_000 }).not.toBe(original!.generationId);
    const spent = await spend();
    // The first periodic check after a sixteen-minute outage, without waiting out the backoffs.
    const now = new Date(spent.firstFailureAt! + 16 * 60_000 + 30_000);
    await settleUnrecoverableExecutions(t.db, now);
    await rescue();
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await deliver();
    expect((await recovery())!.generationId).toBe(when === "during" ? original!.generationId : spent.generationId);
    expect(await t.heard(words)).toBe(1);
    expect((await t.runs()).at(-1)?.nativeSessionId).not.toBe(run.nativeSessionId);
  }, 360_000);

  boxIt("two servers see one message, keep the provider's cooldown and never restart its rescue", async () => {
    const run = await failedSave();
    const spent = await spend();
    const other = await t.otherServer();
    const until = Date.now() + 600_000;
    await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{systemRecovery,providerCooldownAt}', to_jsonb(${until}::bigint))` }).where(eq(issueRecoveryActions.id, (await hold()).id));
    const comment = await t.say(words, { conversationSessionGeneration: 0 }, async (...wake) => {
      await Promise.all([t.heartbeat.wakeup(...wake), other.wakeup(...wake)]);
    });
    await expect.poll(async () => (await recovery())!.generationId, { timeout: 15_000 }).not.toBe(spent.generationId);
    const next = (await recovery())!;
    expect(next).toMatchObject({ attempts: 0, state: "scheduled", nextAttemptAt: until, providerCooldownAt: until });
    const receipts = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `task-retry:person-comment:${comment.id}`));
    expect(receipts.map(r => r.id)).toEqual([next.generationId]);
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
    expect(wake).toMatchObject({ status: "deferred_issue_execution", payload: { executionWait: { reason: "workspace_repair_required" } } });
    expect(await siblings()).toHaveLength(0);
    expect((await recovery())!.generationId).toBe(before!.generationId);
    expect(await t.runs()).toHaveLength(2);
    expect((await hold()).status).toBe("active");
  }, 360_000);
});
