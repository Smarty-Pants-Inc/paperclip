import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { agentWakeupRequests, executionWorkspaces, issueComments, issueRecoveryActions, nativeHarnessBackups } from "@paperclipai/db";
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

  boxIt("answers once after the old folder could not be saved", async () => {
    t = await refusingSandboxTask(fixture);
    const { db, companyId, issueId, heartbeat, pluginWorkerManager } = t;
    resetBacklogContinuationPacingForTests(db);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager });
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
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [companyId] }; next(); });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager }));
    app.use(errorHandler);
    const sent = await request(app).post(`/api/issues/${issueId}/comments`).send({ body: question });
    expect(sent.status, sent.body.error).toBeLessThan(300);
    const message = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
      .find(wake => wake.payload?.commentId === sent.body.id);
    await expect.poll(async () => (await message())?.status).toBe("deferred_issue_execution");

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
    expect(retry.status, retry.error ?? "").toBe("succeeded");
    expect(retry.nativeSessionId).not.toBe(first!.nativeSessionId);
    expect(await t.heard(question)).toBe(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0]);
    const replies = await db.select({ id: issueComments.id }).from(issueComments)
      .where(and(eq(issueComments.createdByRunId, retry.id), eq(issueComments.authorType, "agent")));
    expect(replies).toHaveLength(1);
  }, 180_000);
});
