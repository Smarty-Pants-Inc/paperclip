// Fork: read the previous server's durable state after it archived a Pi session and the replacement Runner failed to sign in.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issueComments, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace } from "../../__tests__/helpers/native-restart.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";
import { nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

describeEmbeddedPostgres("Pi bootstrap after an earlier controller moved the saved session", () => {
  const fixture = nativeRestartFixture();
  it.each(["ok", "failed", "other run"])("names only a completed archive on this run: %s", async archive => {
    const { db, runId, issueId, native, preparedProfile } = await fixture.seedRun(randomUUID());
    const { runtimeRoot, companyId, agentId, successor } = fixture.current;
    const previous = randomUUID(), thread = randomUUID(), sessionId = native.normalizedSessionId;
    const scope = { companyId, agentId, nativeIssueId: issueId, nativeSessionId: sessionId,
      runnerInstanceId: native.runnerInstanceId, driverKind: "pi_rpc", runtimeMode: "native" };
    const identity = { companyId, agentId, issueId, sessionId, runId };
    await db.insert(heartbeatRuns).values({ ...scope, id: previous, status: "succeeded", contextSnapshot: { issueId },
      createdAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000),
      runnerProfileJson: { sessionCheckpoint: { providerSessionId: thread } } });
    await db.update(heartbeatRuns).set({ ...scope, sessionIdBefore: thread,
      runnerProfileJson: { ...preparedProfile, nativeWorkspaceSync: remotePreparedWorkspace(),
        sessionCheckpoint: { identity, driverKind: "pi_rpc", backendKind: "runner", sessionId: thread, providerSessionId: thread,
          activeTurnId: null, cursor: null, terminal: null, semanticResult: null, pendingRuntimeRequests: [], terminalTurns: [] } },
    }).where(eq(heartbeatRuns.id, runId));
    const bootId = randomUUID(), leaseOwner = `${bootId}:1:${randomUUID()}`;
    await db.update(nativeRunFinalizations).set({ attempt: 1, controllerGeneration: 1, controllerBootId: bootId,
      controllerHostHash: (await currentControllerProcess()).hostHash, controllerPid: 2_000_000_001,
      controllerProcessStartedAt: new Date(Date.now() - 60_000), leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000),
    }).where(eq(nativeRunFinalizations.runId, runId));
    const core = new DurablePrpControlPlane({ stateDirectory: join(runtimeRoot, runId, "control-plane"),
      identity: { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: runId, runId,
        normalizedSessionId: sessionId, turnId: `turn-${runId}`, itemId: `item-${runId}` },
      expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    try {
      const template = { provider: { provider: "pi_rpc", command: "fixture" }, authorizedTools: {} };
      core.persistRunAttachTemplate(template);
      core.queueCommand("run.prepare", template);
      core.queueCommand("session.open", { reuse: "same_session" });
      core.issueBootstrapTicket();
      core.setCheckpointPersistence(nativeRunnerCheckpointWriter(db, { companyId, issueId, runId, authorityRunId: runId,
        bootId, leaseOwner, generation: 1 }));
      await core.flushCheckpoint();
    } finally { await core.stop(); }
    await db.insert(heartbeatRunEvents).values({ companyId, runId: archive === "other run" ? previous : runId, agentId,
      seq: 901, stream: "system", level: "info", eventType: "run.performance.span",
      payload: { schema: "paperclip.run-performance-span.v1", span: "provider.session.archive_before_replacement",
        outcome: archive === "failed" ? "failed" : "ok" } });
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", leaseOwner: null, leaseExpiresAt: null,
      failureCode: "native_session_interrupted", nextAttemptAt: new Date(Date.now() - 1),
      failureDetail: { recoveryMode: "exact_checkpoint_resume", originalFailureCode: "runner_ingress_startup_failed",
        checkpointExists: true, providerEventsExist: false, providerSessionEstablished: true, recoverable: true },
    }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_session_interrupted", finishedAt: new Date(),
      nativePhase: "retryable_failure" }).where(eq(heartbeatRuns.id, runId));
    const [claim] = await claimNativeRestartRecoveries({ db, controller: successor, restartKind: "hard", runIds: [runId] });
    expect(claim).toMatchObject({ kind: "bootstrap_incomplete", runId });
    const [claimed] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const reason = "The previous run attempt archived the saved conversation before the Runner could sign in.";
    expect.soft(claimed!.recoveryHistory.at(-1)?.conversationResetReason).toBe(archive === "ok" ? reason : undefined);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).toHaveLength(0);
    const port = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: native.runnerInstanceId,
      completionContractId: run!.completionContractId!, completionContractSha256: run!.completionContractSha256!,
      controlPlaneSourceInstanceId: `control-${runId}` });
    await port.openRun({ identity, backendKind: "runner", sourceInstanceId: native.runnerInstanceId });
    await port.appendEvent({ schema: "paperclip.prp.event.v1", sourceEventId: randomUUID(), sourceInstanceId: native.runnerInstanceId,
      sourceSeq: 1, sourceKind: "runner", runId, normalizedSessionId: sessionId, schemaVersion: 1,
      eventType: "session.started", priority: 0, emittedAt: new Date().toISOString(), payload: { providerSessionId: randomUUID() } });
    const markers = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    if (archive === "ok") expect(markers).toMatchObject([{ metadata: { sourceRunId: runId,
      sections: [{ rows: [expect.objectContaining({ value: reason }), expect.anything()] }] } }]);
    else expect(JSON.stringify(markers)).not.toContain(reason);
  });
});
