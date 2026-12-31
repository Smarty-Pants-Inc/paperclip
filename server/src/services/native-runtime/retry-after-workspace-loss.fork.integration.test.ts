import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { runIdentityContexts, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, executionWorkspaces, issueComments,
  issueRecoveryActions, nativeHarnessBackups } from "@paperclipai/db";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { warmRetirementSaveWait } from "./native-session-executor.js";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { nativeStartsFixture } from "../../__tests__/helpers/native-starts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/cut-line-refusing-sandbox-provider.fork.js";
import { issueRoutes } from "../../routes/issues.js";
import { errorHandler } from "../../middleware/index.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { mergeExecutionWorkspaceConfig } from "../execution-workspaces.js";

const question = "Check May too.";
describeEmbeddedPostgres("a message carried into a replacement workspace", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });
  const fixture = nativeStartsFixture();
  objectStorage(fixture);

  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  async function recover() {
    const { db, companyId, issueId, heartbeat, pluginWorkerManager } = t;
    const runtime = environmentRuntimeService(db, { pluginWorkerManager });
    // Run the ordinary sweeps with their waits elapsed. Settlement sees the exhausted save
    // just before the file worker releases the comments; the message travels with that decision.
    for (let pass = 1; pass <= 10; pass++) {
      const later = new Date(Date.now() + pass * 10 * 60_000);
      await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId });
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', '1'::jsonb)` })
        .where(and(eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'scheduled'`));
      await Promise.all(await reconcileRetainedWorkspaces(db, runtime, async run => {
        await settleUnrecoverableExecutions(db, later);
        await heartbeat.resumeRemoteStopComments(run);
      }, true) ?? []);
      await settleUnrecoverableExecutions(db, later);
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) })
        .where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      await heartbeat.promoteDueScheduledRetries(later);
      if ((await t.drain()).length > 2) break;
    }
  }

  boxIt.each(["unchanged", "another person", "replaced", "continued", "late turn receipt"])("after the old folder could not be saved: %s", async change => {
    t = await refusingSandboxTask(fixture);
    const { db, companyId, issueId, heartbeat, pluginWorkerManager } = t;
    resetBacklogContinuationPacingForTests(db);
    const other = change === "another person";
    const sender = other ? randomUUID() : t.owner;
    if (other) {
      await db.insert(authUsers).values({ id: sender, name: "Reader", email: `${sender}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: sender, principalType: "user", status: "active", membershipRole: "owner" });
      await t.thinkOnNextTurn("Private ledger notes");
      await t.answerOnNextTurn("Unposted draft", "March was checked.");
    }
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first?.status, first?.error ?? "").toBe("succeeded");
    await expect.poll(async () => (await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, issueId)))
      .map(row => row.status), { timeout: 30_000 }).toContain("current");
    const [box] = t.boxes.keys();

    // Per-run setup changes the folder before a model turn. The server must try to save it,
    // even though it never delivered the turn. Only the original box refuses downloads.
    const [workspace] = await db.select().from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.sourceIssueId, issueId)));
    await db.update(executionWorkspaces).set({ metadata: mergeExecutionWorkspaceConfig(workspace!.metadata,
      { runtimeProvisionCommand: "echo ready >> status.txt" }) }).where(eq(executionWorkspaces.id, workspace!.id));
    const waits = warmRetirementSaveWait.delaysMs;
    warmRetirementSaveWait.delaysMs = [5, 5, 5];
    t.provider.refuse = ({ direction, providerLeaseId }) => providerLeaseId === box && direction === "out";
    try {
      await t.say("Check April.", { refreshTools: true });
      await t.drain();
    } finally { warmRetirementSaveWait.delaysMs = waits; }
    const [, failed] = await t.runs();
    expect(failed).toMatchObject({ status: "failed", errorCode: "adapter_failed", nativeSessionId: first!.nativeSessionId,
      resultJson: { failureCause: "native_predecessor_retirement_unproven" }, runnerProfileJson: { remoteWorkspace: { state: "prepared" } } });
    expect(await t.turns()).toHaveLength(1);

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: sender, companyIds: [companyId] }; next(); });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager }));
    app.use(errorHandler);
    const sent = await request(app).post(`/api/issues/${issueId}/comments`).send({ body: question });
    expect(sent.status, sent.body.error).toBeLessThan(300);
    const message = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
      .find(wake => wake.payload?.commentId === sent.body.id);
    await expect.poll(async () => (await message())?.status).toBe("deferred_issue_execution");

    const saved = async () => (await db.select().from(agentTaskSessions)
      .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, t.agentId),
        eq(agentTaskSessions.taskKey, issueId))))[0]!;
    const prior = await saved();
    if (change === "unchanged" || other) await recover();
    else {
      // Change the evidence after selection, before the Runner can deliver a turn.
      const opening = await t.pauseNextOpening();
      const work = recover();
      try {
        await expect.poll(async () => opening.reached() || (await t.runs())[2]?.status === "failed", { timeout: 60_000 }).toBe(true);
        expect(opening.reached()).toBe(true);
        if (change === "late turn receipt") {
          await appendHeartbeatRunEvent(db, { companyId, agentId: t.agentId, runId: failed!.id, eventType: "turn.started",
            stream: "system", level: "info", message: "Turn started" });
        } else if (change === "continued") {
          await db.update(agentTaskSessions).set({ lastRunId: failed!.id }).where(eq(agentTaskSessions.id, prior.id));
        } else {
          await heartbeat.resetRuntimeSession(t.agentId, { taskKey: issueId });
          await db.insert(agentTaskSessions).values({ ...prior, id: randomUUID() });
        }
      } finally {
        await opening.letGo();
        await work;
      }
    }
    const runs = await t.runs();
    const retry = runs[2]!;
    expect(runs).toHaveLength(3);
    expect((await t.holds()).map(h => h.evidence.freshContinuation)).toContainEqual(expect.objectContaining({
      sourceRunId: failed!.id, delivery: "saved_input", stopProof: "unproven_epoch_abandoned", session: "kept",
    }));
    expect((await message())?.runId).toBe(retry.id);
    const oldFolder = (failed!.runnerProfileJson!.remoteWorkspace as { remoteCwd: string }).remoteCwd;
    const newFolder = (retry.runnerProfileJson!.remoteWorkspace as { remoteCwd: string }).remoteCwd;
    expect(newFolder).not.toBe(oldFolder);
    if (change !== "unchanged" && !other) {
      expect(retry).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect(await t.heard(question)).toBe(0);
      expect(await t.turns()).toHaveLength(1);
      const left = await saved();
      expect(left.lastRunId).toBe(change === "continued" ? failed!.id : prior.lastRunId);
      expect(left.id === prior.id).toBe(change !== "replaced");
      return;
    }
    expect(retry.status, retry.error ?? "").toBe("succeeded");
    if (other) {
      // The earlier unanswered comment can steer the run again. Check who opened the
      // conversation with this message, not who was responsible when the run ended.
      const [instruction] = await db.select().from(runIdentityContexts).where(and(
        eq(runIdentityContexts.runId, retry.id), eq(runIdentityContexts.messageId, sent.body.id),
        eq(runIdentityContexts.cause, "instruction")));
      expect(instruction).toMatchObject({ status: "accepted", responsibleUserId: sender });
      const prompt = (await t.turns()).at(-1)!.text;
      expect(prompt).toContain("March was checked.");
      expect(prompt).not.toContain("Unposted draft");
      expect(prompt).not.toContain("Private ledger notes");
    }
    expect((await message())?.status).toBe("completed");
    expect((await saved()).lastRunId).toBe(retry.id);
    expect(retry.nativeSessionId).not.toBe(first!.nativeSessionId);
    expect(await t.heard(question)).toBe(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0]);
    const replies = await db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.createdByRunId, retry.id), eq(issueComments.authorType, "agent")));
    expect(replies).toHaveLength(1);
  }, 180_000);
});
