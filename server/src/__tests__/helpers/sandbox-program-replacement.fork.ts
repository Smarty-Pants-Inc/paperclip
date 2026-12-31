import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { and, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, environmentLeases, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions,
  sandboxPrograms, workspaceOperations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceRunReference } from "@paperclipai/shared";
import { fixtureAccess, startTurn } from "./sandbox-program.fork.js";
import { checkSandboxPrograms } from "../../services/sandbox-program-checks.fork.js";
import { readFreshWorkspaceReadiness } from "../../services/fresh-workspace-continuation.js";
import { remoteWorkspaceReplacementEvidence } from "../../services/native-runtime/native-safe-replacement.js";
import { selectNativeSessionResumeRun } from "../../services/native-runtime/native-session-resume.js";
import { remoteTerminationReceipt } from "../../services/remote-execution-termination.js";

// Supply the same host receipts as a recovery and an explicit Retry; no model
// or controller state on disk can supply the replacement's files.
export async function replacementPlay(db: Db, root: string, extra: boolean) {
  const t = await startTurn(db, root);
  const { companyId, issueId, agentId, providerLeaseId } = t.box;
  const nativeSessionId = randomUUID(), checkpoint = { fixture: randomUUID() };
  const file = "finished.log";
  await fs.writeFile(path.join(t.workspaceRoot, "finished.sh"), 'while [ ! -e go ]; do sleep .02; done; echo result');
  if (extra) await t.declare("finished", new Date(Date.now() + 30000).toISOString());
  else await fs.writeFile(path.join(t.workspaceRoot, file), "result\n");
  await t.finish();
  const run = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId)))[0]!;
  const profile = (await run()).runnerProfileJson!;
  const ref = readRemoteWorkspaceRunReference(profile.remoteWorkspace)!;
  const [sealed] = await db.update(heartbeatRuns).set({ nativeSessionId, runnerProfileJson: { ...profile,
    nativeExecutionInput: { workspace: { cwd: ref.remoteCwd } }, sessionCheckpoint: checkpoint } }).where(eq(heartbeatRuns.id, t.runId)).returning();
  const [base] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, ref.snapshotId!));
  if (extra) {
    const [job] = await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, issueId));
    const scratch = path.join(root, providerLeaseId, "scratch/finished", job!.id);
    await fs.writeFile(path.join(scratch, "go"), "");
    for (let i = 0; i < 100 && !await fs.stat(path.join(scratch, "exit")).catch(() => null); i++) await sleep(20);
    await checkSandboxPrograms(db, fixtureAccess(db, root), new Date(Date.now() + 61000));
    assert.deepEqual(await run(), sealed);
  }
  const [head] = await db.select().from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.executionWorkspaceId, t.workspaceId),
    eq(executionWorkspaceSnapshots.status, "committed")));
  assert.equal(base!.id !== head!.id, extra);
  // A later opening fails before provider work. A replacement still needs the
  // last writer, the stop receipt and the original conversation checkpoint.
  const retryId = randomUUID(), wakeId = randomUUID(), actorId = randomUUID();
  const [failed] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId, status: "failed",
    nativeSessionId, runtimeMode: "native", errorCode: "provider_transport_failed", finishedAt: new Date() }).returning();
  const [retry] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId, status: "queued", id: retryId,
    nativeSessionId, runtimeMode: "native", contextSnapshot: { issueId, taskRetryRequestId: wakeId } }).returning();
  await db.insert(agentWakeupRequests).values({ companyId, agentId, id: wakeId, runId: retryId, reason: "task_retry", source: "on_demand",
    status: "coalesced", requestedByActorType: "user", requestedByActorId: actorId, payload: { issueId,
      taskRetry: { schema: "paperclip.task-retry.v1", generationId: wakeId, actorId, sourceRunId: failed!.id, strategy: "evaluate" } } });
  const [repair] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
    status: "resolved", outcome: "recovered", cause: "workspace_recovery", nextAction: "Recovered", fingerprint: randomUUID(),
    evidence: { runId: t.runId, explicitUserContinuation: { runId: retryId }, workspaceRecovery: {
      schema: "paperclip.workspace-recovery.v1", runId: t.runId, status: "recovered", stage: "saving_receipts", attempt: 1, requestIds: [] } } }).returning();
  const [receipt] = await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: t.runId,
    executionWorkspaceId: t.workspaceId, phase: "workspace_recovery", status: "succeeded", metadata: { storage: "remote_workspace",
      recoveryActionId: repair!.id, leaseId: t.leaseId, providerLeaseId, epoch: ref.epoch, snapshotId: base!.id,
      generation: base!.generation, sha256: base!.sha256 } }).returning();
  const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, t.leaseId));
  const [stopped] = await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date(),
    metadata: { ...lease!.metadata, remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId, state: "stopped" }) } })
    .where(eq(environmentLeases.id, t.leaseId)).returning();
  const native = () => remoteWorkspaceReplacementEvidence(db, sealed!, issueId, [stopped!]);
  const evidence = await native();
  const readiness = await readFreshWorkspaceReadiness(db, retry!);
  const selected = selectNativeSessionResumeRun({ companyId, agentId, issueId, normalizedSessionId: nativeSessionId,
    currentRunId: retryId, beforeCreatedAt: retry!.createdAt, providerEvidenceRunIds: new Set([t.runId]), runs: [failed!, await run()] });
  assert.equal(selected?.id, t.runId);
  assert.deepEqual(selected.runnerProfileJson?.sessionCheckpoint, checkpoint);
  if (extra) {
    // A different parent is not proof, even with a valid stop, head and digest.
    const [op] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.id, head!.sourceOperationId));
    await db.update(workspaceOperations).set({ metadata: sql`${workspaceOperations.metadata} - 'parentSnapshotId'` }).where(eq(workspaceOperations.id, op!.id));
    assert.equal((await native())?.workspacePreserved, false);
    await db.update(workspaceOperations).set({ metadata: op!.metadata }).where(eq(workspaceOperations.id, op!.id));
  }
  await fs.rm(path.join(root, providerLeaseId), { recursive: true });
  const other = { ...t.box, providerLeaseId: randomUUID() };
  await fs.mkdir(path.join(root, other.providerLeaseId, "task"), { recursive: true });
  const next = await startTurn(db, root, other);
  assert.notEqual(next.workspaceRoot, t.workspaceRoot);
  assert.equal(await fs.readFile(path.join(next.workspaceRoot, file), "utf8"), "result\n");
  await next.finish();
  // This was a prepared Retry record, not a request for a real executor.
  await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, retryId));
  return { evidence, preserved: readiness?.mode === "resume_preserved_workspace" && readiness.preservationReceiptId === receipt!.id };
}
