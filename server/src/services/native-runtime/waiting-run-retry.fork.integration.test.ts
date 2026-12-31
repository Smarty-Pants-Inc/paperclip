// Fork: a refused follow-up keeps its own remote retry when its predecessor was made later.
import { randomUUID } from "node:crypto";
import { resolve } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace } from "../../__tests__/helpers/native-restart.js";
import { DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { registerNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";

describeEmbeddedPostgres("a waiting run's exact remote retry", () => {
  const environment = nativeRestartFixture();
  it.each(["before", "after"] as const)("keeps the retry when its run was made %s its finished predecessor", async made => {
    const waiting = await environment.seedRun(`waiting-${made}`);
    const { db, issueId, runId } = waiting;
    const { companyId, agentId, runtimeRoot, successor } = environment.current;
    const sessionId = waiting.native.normalizedSessionId, providerSessionId = "inherited-thread";
    const now = new Date(), ago = (seconds: number) => new Date(now.getTime() - seconds * 1_000);
    const snapshot = (id: string) => ({ identity: { companyId, agentId, issueId, runId: id, sessionId }, providerSessionId });
    const prior = randomUUID();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, id: prior, nativeIssueId: issueId, nativeSessionId: sessionId,
      runtimeMode: "native", status: "succeeded", createdAt: ago(7), startedAt: ago(6), finishedAt: ago(5),
      sessionIdAfter: providerSessionId, runnerProfileJson: { sessionCheckpoint: snapshot(prior) } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: prior, phase: "committed", createdAt: ago(6) });
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ status: "failed", createdAt: ago(made === "before" ? 8 : 4), startedAt: ago(3),
      finishedAt: ago(1), processPid: 43210, processStartedAt: ago(2), sessionIdBefore: providerSessionId, nativePhase: "retryable_failure",
      runnerProfileJson: { ...waiting.preparedProfile, nativeWorkspaceSync: remotePreparedWorkspace(), sessionCheckpoint: snapshot(runId) },
    }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ createdAt: ago(3), controllerBootId: successor.bootId,
      leaseOwner: "waiting-controller", leaseExpiresAt: new Date(now.getTime() + 60_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const authority = new DurablePrpControlPlane({ stateDirectory: resolve(runtimeRoot, runId),
      identity: environment.transportOptions(waiting, runtimeRoot).prpIdentity,
      expectedRunnerVersion: "waiting-fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    // The controller tried to attach before the process exited. An empty journal instead proves an untouched bootstrap.
    authority.queueCommand("run.attach", {});
    try {
      await registerNativeRunnerCheckpoint({ db, binding: { companyId, issueId, runId }, bootId: successor.bootId, authority });
    } finally { await authority.stop(); }
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", attempt: 1, leaseOwner: null, leaseExpiresAt: null,
      nextAttemptAt: new Date(0), failureCode: "native_runner_process_exited", failureDetail: { recoveryMode: "exact_checkpoint_resume",
        checkpointExists: true, providerSessionEstablished: true, providerEventsExist: false } }).where(eq(nativeRunFinalizations.runId, runId));
    const [claim] = await claimNativeRestartRecoveries({ db, controller: successor, restartKind: "hard", runIds: [runId], now });
    expect(claim, claim?.kind === "blocked" ? claim.reason : claim?.kind).toMatchObject({ kind: "reattach_remote_runner", runId, providerAttempt: 2 });
  });

  // The conversation, the process numbers and the Runner behind them are its predecessor's: its own Runner was never asked for.
  it.each(["before", "after"] as const)("begins when the server ended before the first claim, also when its run was made %s its finished predecessor", async made => {
    const waiting = await environment.seedRun(`unclaimed-${made}`);
    const { db, issueId, runId } = waiting;
    const { companyId, agentId, successor } = environment.current;
    const sessionId = waiting.native.normalizedSessionId, providerSessionId = "inherited-thread";
    const now = new Date(), ago = (seconds: number) => new Date(now.getTime() - seconds * 1_000);
    const snapshot = (id: string) => ({ identity: { companyId, agentId, issueId, runId: id, sessionId }, providerSessionId });
    const runner = { processPid: 43210, processGroupId: 43210, processStartedAt: ago(6) };
    const prior = randomUUID();
    await db.insert(heartbeatRuns).values({ ...runner, companyId, agentId, issueId, id: prior, nativeIssueId: issueId, nativeSessionId: sessionId,
      runtimeMode: "native", status: "succeeded", createdAt: ago(7), startedAt: ago(6), finishedAt: ago(5),
      sessionIdAfter: providerSessionId, runnerProfileJson: { sessionCheckpoint: snapshot(prior) } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: prior, phase: "committed", createdAt: ago(6) });
    // As its preparation leaves it: nothing has claimed it, and nothing has asked for a Runner.
    await db.update(heartbeatRuns).set({ ...runner, createdAt: ago(made === "before" ? 8 : 4), startedAt: ago(3), sessionIdBefore: providerSessionId,
      runnerProfileJson: { ...waiting.preparedProfile, nativeWorkspaceSync: remotePreparedWorkspace(), sessionCheckpoint: snapshot(runId) },
    }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ createdAt: ago(3) }).where(eq(nativeRunFinalizations.runId, runId));
    const [claim] = await claimNativeRestartRecoveries({ db, controller: successor, restartKind: "hard", runIds: [runId], now });
    expect(claim, claim?.kind === "blocked" ? claim.reason : claim?.kind).toMatchObject({ kind: "bootstrap_incomplete", runId, providerAttempt: 0 });
  });
});
